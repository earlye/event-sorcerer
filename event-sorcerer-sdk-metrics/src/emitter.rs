//! The emitter: a task, one per node, that samples the node and hands each sample to a
//! [`MetricsForwarder`].
//!
//! It samples on a periodic timer, and also right away when openraft's metrics watch channel
//! shows a discrete transition: a change of role, of leader, or of effective membership. The watch
//! channel changes for many other reasons (every applied entry, every heartbeat ack); those do
//! not cause a sample.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::LogId;
use openraft::RaftMetrics;
use openraft::ServerState;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use crate::bootstrap::wait_until_bootstrapped;
use crate::forwarder::deliver;
use crate::sample::LeaderView;
use crate::sample::MemberReplication;
use crate::sample::Sample;
use crate::sample::Trigger;
use crate::sample::DEFAULT_SAMPLE_TTL;
use crate::MetricsForwarder;

/// The shortest timer period the emitter uses; `tokio::time::interval` panics on zero.
pub const MIN_INTERVAL: Duration = Duration::from_millis(100);

/// How the emitter samples.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmitterConfig {
    /// The period of the timer. A period shorter than [`MIN_INTERVAL`] is raised to it.
    pub interval: Duration,
    /// How long a member may stay behind the leader's log without its matched index advancing
    /// before the leader reports it down (see [`LeaderView`]).
    pub down_after: Duration,
    /// How long each sample is kept, stamped on it as `es-ttl` ([`crate::sample`]). `None`
    /// stamps `es-ttl: null`, so samples live as long as the group's governing TTL allows.
    pub sample_ttl: Option<Duration>,
}

impl EmitterConfig {
    /// Samples every `interval`, reports a stalled member down after three intervals, and keeps
    /// each sample for [`DEFAULT_SAMPLE_TTL`]. An interval shorter than [`MIN_INTERVAL`] is
    /// raised to it first.
    pub fn every(interval: Duration) -> Self {
        let interval = interval.max(MIN_INTERVAL);
        Self {
            interval,
            down_after: interval * 3,
            sample_ttl: Some(DEFAULT_SAMPLE_TTL),
        }
    }
}

/// The running emitter. Dropping it, or calling [`Self::stop`], stops the task.
pub struct EmitterHandle {
    task: JoinHandle<()>,
}

impl EmitterHandle {
    pub fn stop(self) {}
}

impl Drop for EmitterHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts sampling `node` and delivering each sample through `forwarder`. Opt-in: nothing in the
/// SDK calls this. Run it on every node of the group, so that every node reports.
///
/// It samples nothing until `node` has applied its group's bootstrap fact
/// ([`crate::bootstrap`]), so a group that nothing has written to reports no metrics.
///
/// The task ends by itself when the node's raft stops.
pub fn spawn_emitter(
    node: Arc<EventSorcererNode>,
    forwarder: Arc<dyn MetricsForwarder>,
    config: EmitterConfig,
) -> EmitterHandle {
    EmitterHandle {
        task: tokio::spawn(run(node, forwarder, config)),
    }
}

async fn run(
    node: Arc<EventSorcererNode>,
    forwarder: Arc<dyn MetricsForwarder>,
    config: EmitterConfig,
) {
    let mut watch = node.raft.metrics();
    if !wait_until_bootstrapped(&node, &mut watch, "metrics emitter").await {
        return;
    }
    let mut last = TransitionKey::of(&watch.borrow_and_update());
    let mut tracker = ReplicationTracker::new(config.down_after);
    let mut ticker = tokio::time::interval(config.interval.max(MIN_INTERVAL));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let trigger = tokio::select! {
            _ = ticker.tick() => Trigger::Interval,
            changed = watch.changed() => {
                if changed.is_err() {
                    tracing::info!(group = %node.group_id, "metrics emitter stopping: raft stopped");
                    return;
                }
                let metrics = watch.borrow_and_update().clone();
                tracker.observe(Instant::now(), &metrics);
                let key = TransitionKey::of(&metrics);
                if key == last {
                    continue;
                }
                last = key;
                Trigger::Transition
            }
        };
        let metrics = watch.borrow().clone();
        if let Err(e) = &metrics.running_state {
            tracing::info!(group = %node.group_id, error = %e, "metrics emitter stopping: raft stopped");
            return;
        }
        tracker.observe(Instant::now(), &metrics);
        let leader_view = tracker.leader_view(Instant::now(), &metrics);
        let sample =
            Sample::from_metrics(node.group_id, &metrics, now_millis(), trigger, leader_view);
        deliver(
            forwarder.as_ref(),
            sample.to_bundle(config.sample_ttl),
            "metrics sample",
        )
        .await;
    }
}

/// The parts of raft's metrics whose change is a transition worth sampling at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TransitionKey {
    state: ServerState,
    current_leader: Option<NodeId>,
    membership: Option<LogId<NodeId>>,
}

impl TransitionKey {
    pub(crate) fn of(metrics: &RaftMetrics<NodeId, Node>) -> Self {
        Self {
            state: metrics.state,
            current_leader: metrics.current_leader,
            membership: *metrics.membership_config.log_id(),
        }
    }
}

/// On the leader, when each member's matched index last changed, so that a member that stops
/// can be told apart from one that is merely behind for a moment.
pub(crate) struct ReplicationTracker {
    down_after: Duration,
    /// Each member's matched index, and when it was first seen at that index.
    progress: BTreeMap<NodeId, (Option<u64>, Instant)>,
}

impl ReplicationTracker {
    pub(crate) fn new(down_after: Duration) -> Self {
        Self {
            down_after,
            progress: BTreeMap::new(),
        }
    }

    /// Records the leader's replication metrics as of `now`. On a node that is not the leader it
    /// forgets everything, so that a node that becomes leader again starts afresh rather than
    /// reporting members down from progress that it saw in an earlier term.
    pub(crate) fn observe(&mut self, now: Instant, metrics: &RaftMetrics<NodeId, Node>) {
        let Some(replication) = metrics
            .replication
            .as_ref()
            .filter(|_| metrics.state.is_leader())
        else {
            self.progress.clear();
            return;
        };
        self.progress
            .retain(|member, _| replication.contains_key(member));
        for (member, matched) in replication {
            let matched = matched.map(|log_id| log_id.index);
            match self.progress.get(member) {
                Some((seen, _)) if *seen == matched => {}
                _ => {
                    self.progress.insert(*member, (matched, now));
                }
            }
        }
    }

    /// The leader's view as of `now`, or `None` unless `metrics` is a leader's.
    pub(crate) fn leader_view(
        &self,
        now: Instant,
        metrics: &RaftMetrics<NodeId, Node>,
    ) -> Option<LeaderView> {
        if !metrics.state.is_leader() {
            return None;
        }
        let mut view = LeaderView::default();
        view.members_up.insert(metrics.id);
        let last_log_index = metrics.last_log_index;
        for (member, (matched, since)) in &self.progress {
            if *member == metrics.id {
                continue;
            }
            let lag = match (last_log_index, matched) {
                (Some(last), Some(matched)) => Some(last.saturating_sub(*matched)),
                _ => None,
            };
            let behind = match (last_log_index, matched) {
                (Some(last), Some(matched)) => last > *matched,
                (Some(_), None) => true,
                (None, _) => false,
            };
            let up = !behind || now.saturating_duration_since(*since) < self.down_after;
            if up {
                view.members_up.insert(*member);
            } else {
                view.members_down.insert(*member);
            }
            view.replication.push(MemberReplication {
                node_id: *member,
                matched_index: *matched,
                lag,
            });
        }
        Some(view)
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use openraft::StoredMembership;

    use super::*;
    use crate::sample::tests::id;
    use crate::sample::tests::leader_metrics;
    use crate::sample::tests::log_id;

    #[test]
    fn every_keeps_samples_for_fourteen_days_by_default() {
        let config = EmitterConfig::every(Duration::from_secs(10));
        assert_eq!(
            config.sample_ttl,
            Some(Duration::from_secs(14 * 24 * 60 * 60))
        );
    }

    #[test]
    fn only_role_leader_and_membership_changes_are_transitions() {
        let base = leader_metrics(&[1, 2]);
        let key = TransitionKey::of(&base);

        let mut applied = base.clone();
        applied.last_applied = Some(log_id(11));
        applied.last_log_index = Some(11);
        applied.millis_since_quorum_ack = Some(5);
        assert_eq!(
            TransitionKey::of(&applied),
            key,
            "an applied entry is no transition"
        );

        let mut role = base.clone();
        role.state = ServerState::Follower;
        assert_ne!(TransitionKey::of(&role), key);

        let mut leader = base.clone();
        leader.current_leader = Some(id(2));
        assert_ne!(TransitionKey::of(&leader), key);

        let mut membership = base.clone();
        membership.membership_config = Arc::new(StoredMembership::new(
            Some(log_id(7)),
            base.membership_config.membership().clone(),
        ));
        assert_ne!(TransitionKey::of(&membership), key);
    }

    fn with_replication(
        mut metrics: RaftMetrics<NodeId, Node>,
        matched: &[(u128, Option<u64>)],
    ) -> RaftMetrics<NodeId, Node> {
        metrics.replication = Some(
            matched
                .iter()
                .map(|(member, index)| (id(*member), index.map(log_id)))
                .collect(),
        );
        metrics
    }

    #[test]
    fn a_member_that_stays_behind_past_down_after_is_down() {
        let down_after = Duration::from_secs(30);
        let mut tracker = ReplicationTracker::new(down_after);
        let start = Instant::now();
        // The leader is at index 10. Member 2 is caught up, 3 is behind, 4 never replicated.
        let metrics = with_replication(
            leader_metrics(&[1, 2, 3, 4]),
            &[(1, Some(10)), (2, Some(10)), (3, Some(6)), (4, None)],
        );
        tracker.observe(start, &metrics);

        let soon = tracker.leader_view(start, &metrics).expect("a leader view");
        assert_eq!(
            soon.members_up,
            BTreeSet::from([id(1), id(2), id(3), id(4)])
        );
        assert!(soon.members_down.is_empty());
        let three = soon
            .replication
            .iter()
            .find(|r| r.node_id == id(3))
            .unwrap();
        assert_eq!((three.matched_index, three.lag), (Some(6), Some(4)));
        assert!(
            !soon.replication.iter().any(|r| r.node_id == id(1)),
            "the leader does not report replication to itself"
        );

        let later = start + down_after;
        tracker.observe(later, &metrics);
        let view = tracker.leader_view(later, &metrics).expect("a leader view");
        assert_eq!(view.members_up, BTreeSet::from([id(1), id(2)]));
        assert_eq!(view.members_down, BTreeSet::from([id(3), id(4)]));

        // Member 3 advances, so it is up again until it stalls for another `down_after`.
        let advanced = with_replication(
            leader_metrics(&[1, 2, 3, 4]),
            &[(1, Some(10)), (2, Some(10)), (3, Some(8)), (4, None)],
        );
        tracker.observe(later, &advanced);
        let view = tracker
            .leader_view(later, &advanced)
            .expect("a leader view");
        assert!(view.members_up.contains(&id(3)));
    }

    #[test]
    fn a_follower_has_no_leader_view_and_forgets_progress() {
        let mut tracker = ReplicationTracker::new(Duration::from_secs(1));
        let now = Instant::now();
        tracker.observe(
            now,
            &with_replication(leader_metrics(&[1, 2]), &[(2, Some(3))]),
        );
        let mut follower = leader_metrics(&[1, 2]);
        follower.state = ServerState::Follower;
        tracker.observe(now, &follower);
        assert!(tracker.progress.is_empty());
        assert_eq!(tracker.leader_view(now, &follower), None);
    }
}
