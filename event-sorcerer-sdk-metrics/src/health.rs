//! The "current health" projector: reads a group's `metrics` topic and writes one health record
//! per node whenever that node's health changes.
//!
//! # Where the records go
//!
//! `CONTEXT.md` defines a projection as a topic registered with `asProjection: true`, written by
//! `projection-entry.upserted` events that replace the entity's row by `es-id`. Nothing in the
//! SDK implements that yet: `apply()` has no projection demux, so a second
//! `projection-entry.upserted` with the same `es-id` would be dropped as a duplicate rather than
//! replace the first. Until a projection write path exists, the projector writes ordinary events
//! instead:
//!
//! - `es-topic: health`, `es-event-kind: health.updated`, a fresh UUIDv7 `es-id`, and
//!   `content-type: application/json`;
//! - a [`HealthRecord`] body, whose `node_id` is the entity.
//!
//! A node's current health is the latest `health.updated` event for its `node_id`, read with
//! the ordinary topic reads (`GET /topics/v1/{group}/health` in `api`). A record is written only
//! when a node's [`NodeHealth`] changes, not on every sample.
//!
//! # Running it
//!
//! The projector is External tier: it turns the metrics events it has observed into state as of
//! that moment, so it can run anywhere that can read the group. Where it runs is the embedder's
//! choice. [`spawn_health_projector`] takes an [`ActivePredicate`]; `api` runs it on every node
//! with [`while_leader`], so that normally only the leader writes.
//!
//! Each time it becomes active it rebuilds from the topics' history: it reads the `health` topic
//! to learn what was last written for each node, then folds the whole `metrics` topic. On every
//! later change it reads both topics past its cursors, so that a record from an earlier leader
//! that this node applies late still counts as written. Its cursors are kept in memory only.
//!
//! The SDK has no subscription API yet, so the projector learns about new events the way
//! `api`'s WebSocket does: it waits for `last_applied` to change on `node.raft.metrics()`, then
//! pages with `read_after`. Replace this loop once the SDK has an in-process subscription API.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::event_store::Position;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::RaftMetrics;
use serde::Deserialize;
use serde::Serialize;
use tokio::task::JoinHandle;

use crate::bootstrap::wait_until_bootstrapped;
use crate::forwarder::deliver;
use crate::sample::Role;
use crate::sample::Sample;
use crate::sample::METRICS_SAMPLED;
use crate::sample::METRICS_TOPIC;
use crate::MetricsForwarder;

/// The topic that health records are written to, in each group.
pub const HEALTH_TOPIC: &str = "health";

/// The event kind of one health record.
pub const HEALTH_UPDATED: &str = "health.updated";

/// The default for [`HealthConfig::lagging_after`].
pub const DEFAULT_LAGGING_ENTRIES: u64 = 1_000;

/// How many events one `read_after` call returns.
const PAGE: u64 = 256;

/// A node's health, as the projector derives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Up,
    /// Up, but more than [`HealthConfig::lagging_after`] entries behind the leader.
    Lagging,
    Down,
    /// No longer in the membership that the leader reports.
    Removed,
}

/// The part of a health record whose change causes a new record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHealth {
    pub node_id: NodeId,
    pub status: Status,
    /// From the node's own latest sample; `None` when it has never reported.
    pub role: Option<Role>,
    pub term: Option<u64>,
    pub current_leader: Option<NodeId>,
}

/// One `health.updated` event's body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthRecord {
    #[serde(flatten)]
    pub health: NodeHealth,
    pub group_id: GroupId,
    /// The newest `ingested_at` among the samples folded when this record was written: the
    /// leader's clock, in milliseconds since the Unix epoch.
    pub observed_at: i64,
}

impl HealthRecord {
    pub fn to_part(&self) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, HEALTH_UPDATED);
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, HEALTH_TOPIC);
        headers.push(bundle::CONTENT_TYPE, "application/json");
        let body = serde_json::to_vec(self).expect("a health record is always serializable");
        Part::new(headers, body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(body)
    }
}

/// How samples are judged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthConfig {
    /// A sample older than this, measured against the newest sample folded, no longer counts.
    /// Ages use each event's `ingested_at`, which the leader stamps: not the projector's clock,
    /// so that a rebuild from history reaches the same verdicts, and not the reporting nodes'
    /// own clocks, so that one node whose clock runs ahead cannot make the others look stale.
    pub stale_after: Duration,
    /// A member more than this many log entries behind the leader is [`Status::Lagging`].
    pub lagging_after: u64,
}

impl HealthConfig {
    /// For an emitter that samples every `interval`: a sample is stale after three intervals.
    /// An interval shorter than [`crate::emitter::MIN_INTERVAL`] counts as that minimum, as it
    /// does in the emitter.
    pub fn for_interval(interval: Duration) -> Self {
        let interval = interval.max(crate::emitter::MIN_INTERVAL);
        Self {
            stale_after: interval * 3,
            lagging_after: DEFAULT_LAGGING_ENTRIES,
        }
    }
}

/// One folded sample and the `ingested_at` of the event that carried it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Folded {
    pub sample: Sample,
    pub ingested_at: i64,
}

/// The samples folded so far: each node's latest, and the latest leader view.
pub struct HealthFold {
    group_id: GroupId,
    config: HealthConfig,
    latest: BTreeMap<NodeId, Folded>,
    leader: Option<Folded>,
    newest_at: Option<i64>,
}

impl HealthFold {
    pub fn new(group_id: GroupId, config: HealthConfig) -> Self {
        Self {
            group_id,
            config,
            latest: BTreeMap::new(),
            leader: None,
            newest_at: None,
        }
    }

    /// Folds one sample, in log order, with the `ingested_at` of its event. A sample for another
    /// group is ignored. A leader view counts only in a sample whose role is leader, and one
    /// from an older term than the one held is ignored: a deposed leader's last sample can still
    /// reach the new leader.
    pub fn fold(&mut self, sample: Sample, ingested_at: i64) {
        if sample.group_id != self.group_id {
            return;
        }
        self.newest_at = Some(self.newest_at.map_or(ingested_at, |at| at.max(ingested_at)));
        let folded = Folded {
            sample,
            ingested_at,
        };
        if folded.sample.leader_view.is_some()
            && folded.sample.role == Role::Leader
            && self
                .leader
                .as_ref()
                .is_none_or(|leader| folded.sample.term >= leader.sample.term)
        {
            self.leader = Some(folded.clone());
        }
        self.latest.insert(folded.sample.node_id, folded);
    }

    /// Each node's latest own sample.
    pub fn latest(&self) -> &BTreeMap<NodeId, Folded> {
        &self.latest
    }

    /// The newest `ingested_at` folded, or `None` before the first sample.
    pub fn newest_at(&self) -> Option<i64> {
        self.newest_at
    }

    fn fresh(&self, folded: &Folded) -> bool {
        let age = self
            .newest_at
            .unwrap_or(folded.ingested_at)
            .saturating_sub(folded.ingested_at);
        age <= self.config.stale_after.as_millis() as i64
    }

    /// The health of every node that has reported, or that the latest leader view names.
    ///
    /// With a fresh leader view, the leader's word decides: a node outside its membership is
    /// removed, the leader itself is up, a node it reports down is down, a node too far behind is
    /// lagging, and a node it reports up is up. A node that the view does not cover, and every
    /// node when there is no fresh leader view, is up if its own latest sample is fresh and down
    /// otherwise.
    pub fn health(&self) -> BTreeMap<NodeId, NodeHealth> {
        let leader = self
            .leader
            .as_ref()
            .filter(|leader| self.fresh(leader))
            .and_then(|leader| {
                let leader = &leader.sample;
                Some((leader, leader.leader_view.as_ref()?))
            });
        let mut nodes: BTreeSet<NodeId> = self.latest.keys().copied().collect();
        if let Some((leader, _)) = leader {
            nodes.extend(leader.membership.voters.iter().copied());
            nodes.extend(leader.membership.learners.iter().copied());
        }
        nodes
            .into_iter()
            .map(|node_id| {
                let own = self.latest.get(&node_id);
                let fresh = own.is_some_and(|folded| self.fresh(folded));
                let own = own.map(|folded| &folded.sample);
                let own_verdict = if fresh { Status::Up } else { Status::Down };
                let status = match leader {
                    None => own_verdict,
                    Some((leader, _)) if !leader.membership.contains(&node_id) => Status::Removed,
                    Some((leader, _)) if leader.node_id == node_id => Status::Up,
                    Some((_, view)) if view.members_down.contains(&node_id) => Status::Down,
                    Some((_, view)) => {
                        let lag = view
                            .replication
                            .iter()
                            .find(|member| member.node_id == node_id)
                            .and_then(|member| member.lag);
                        if lag.is_some_and(|lag| lag > self.config.lagging_after) {
                            Status::Lagging
                        } else if view.members_up.contains(&node_id) {
                            Status::Up
                        } else {
                            own_verdict
                        }
                    }
                };
                let health = NodeHealth {
                    node_id,
                    status,
                    role: own.map(|sample| sample.role),
                    term: own.map(|sample| sample.term),
                    current_leader: own.and_then(|sample| sample.current_leader),
                };
                (node_id, health)
            })
            .collect()
    }
}

/// Whether the projector should run, given its node's raft metrics. Checked on every change of
/// the metrics watch channel.
pub type ActivePredicate = Arc<dyn Fn(&RaftMetrics<NodeId, Node>) -> bool + Send + Sync>;

/// Active only while the node is its group's leader.
pub fn while_leader() -> ActivePredicate {
    Arc::new(|metrics| metrics.state.is_leader())
}

/// Always active.
pub fn always() -> ActivePredicate {
    Arc::new(|_| true)
}

/// The running projector. Dropping it, or calling [`Self::stop`], stops the task.
pub struct HealthProjectorHandle {
    task: JoinHandle<()>,
}

impl HealthProjectorHandle {
    pub fn stop(self) {}
}

impl Drop for HealthProjectorHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts the health projector for `node`'s group. It reads through `node` and writes health
/// records through `forwarder`, while `active` holds. Opt-in: nothing in the SDK calls this.
///
/// It reads and writes nothing until `node` has applied its group's bootstrap fact
/// ([`crate::bootstrap`]).
///
/// The task ends by itself when the node's raft stops.
pub fn spawn_health_projector(
    node: Arc<EventSorcererNode>,
    forwarder: Arc<dyn MetricsForwarder>,
    config: HealthConfig,
    active: ActivePredicate,
) -> HealthProjectorHandle {
    HealthProjectorHandle {
        task: tokio::spawn(run(node, forwarder, config, active)),
    }
}

async fn run(
    node: Arc<EventSorcererNode>,
    forwarder: Arc<dyn MetricsForwarder>,
    config: HealthConfig,
    active: ActivePredicate,
) {
    let mut watch = node.raft.metrics();
    if !wait_until_bootstrapped(&node, &mut watch, "health projector").await {
        return;
    }
    let mut follow: Option<Follow> = None;
    loop {
        let (is_active, applied, stopped) = {
            let metrics = watch.borrow_and_update();
            (
                active(&metrics),
                metrics.last_applied.map(|log_id| log_id.index),
                metrics.running_state.is_err(),
            )
        };
        if stopped {
            tracing::info!(group = %node.group_id, "health projector stopping: raft stopped");
            return;
        }
        if !is_active {
            follow = None;
        } else {
            let current = follow.get_or_insert_with(|| Follow::new(node.group_id, config));
            if current.applied != Some(applied) {
                current.applied = Some(applied);
                if let Err(e) = current.catch_up(&node, forwarder.as_ref()).await {
                    tracing::warn!(group = %node.group_id, error = format!("{e:#}"), "health projector failed to read; it will rebuild");
                    follow = None;
                }
            }
        }
        if watch.changed().await.is_err() {
            tracing::info!(group = %node.group_id, "health projector stopping: raft stopped");
            return;
        }
    }
}

/// The projector's state while it is active. It starts empty and reads both topics from the
/// beginning on its first catch-up.
struct Follow {
    fold: HealthFold,
    /// The position of the last `metrics` event read.
    metrics_cursor: Option<Position>,
    /// The position of the last `health` event read.
    health_cursor: Option<Position>,
    /// The newest record in the `health` topic for each node, or what this projector has just
    /// written there, so that only changes are written.
    written: BTreeMap<NodeId, NodeHealth>,
    /// `last_applied` when the topics were last read; `Some(None)` for an empty log, `None`
    /// before the first read.
    applied: Option<Option<u64>>,
}

impl Follow {
    fn new(group_id: GroupId, config: HealthConfig) -> Self {
        Self {
            fold: HealthFold::new(group_id, config),
            metrics_cursor: None,
            health_cursor: None,
            written: BTreeMap::new(),
            applied: None,
        }
    }

    /// Reads the `health` topic past its cursor, so that `written` holds the newest record for
    /// each node, including one from an earlier leader that this node applied only after it
    /// became active. Then folds every `metrics` event past its cursor and writes the records
    /// that changed.
    async fn catch_up(
        &mut self,
        node: &EventSorcererNode,
        forwarder: &dyn MetricsForwarder,
    ) -> anyhow::Result<()> {
        let written = &mut self.written;
        self.health_cursor = read_all(node, HEALTH_TOPIC, self.health_cursor, |event| {
            if event.event_kind != HEALTH_UPDATED {
                return;
            }
            match HealthRecord::decode(&event.body) {
                Ok(record) if record.group_id == node.group_id => {
                    written.insert(record.health.node_id, record.health);
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(group = %node.group_id, id = event.id, error = %e, "skipping an undecodable health record"),
            }
        })
        .await?;

        let fold = &mut self.fold;
        self.metrics_cursor = read_all(node, METRICS_TOPIC, self.metrics_cursor, |event| {
            if event.event_kind != METRICS_SAMPLED {
                return;
            }
            match Sample::decode(&event.body) {
                Ok(sample) => fold.fold(sample, event.ingested_at),
                Err(e) => tracing::warn!(group = %node.group_id, id = event.id, error = %e, "skipping an undecodable metrics sample; its node's health may read as down"),
            }
        })
        .await?;

        let changed = changes(&self.written, self.fold.health());
        let Some(observed_at) = self.fold.newest_at() else {
            return Ok(());
        };
        if changed.is_empty() {
            return Ok(());
        }
        let parts = changed
            .iter()
            .map(|health| {
                HealthRecord {
                    health: health.clone(),
                    group_id: node.group_id,
                    observed_at,
                }
                .to_part()
            })
            .collect();
        if deliver(
            forwarder,
            Bundle::new(Headers::new(), parts),
            "health records",
        )
        .await
        {
            for health in changed {
                self.written.insert(health.node_id, health);
            }
        }
        Ok(())
    }
}

/// The entries of `current` that differ from `written`.
fn changes(
    written: &BTreeMap<NodeId, NodeHealth>,
    current: BTreeMap<NodeId, NodeHealth>,
) -> Vec<NodeHealth> {
    current
        .into_values()
        .filter(|health| written.get(&health.node_id) != Some(health))
        .collect()
}

/// Pages through `topic` past `after`, handing each event to `each`. Returns the position of the
/// last event read, or `after` when there was none.
async fn read_all(
    node: &EventSorcererNode,
    topic: &str,
    mut after: Option<Position>,
    mut each: impl FnMut(StoredEvent),
) -> anyhow::Result<Option<Position>> {
    loop {
        let page = node.read_after(Some(topic), after, PAGE).await?;
        let full = page.len() as u64 == PAGE;
        for event in page {
            after = Some((event.log_index, event.part));
            each(event);
        }
        if !full {
            return Ok(after);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sample::tests::id;
    use crate::sample::LeaderView;
    use crate::sample::MemberReplication;
    use crate::sample::Membership;
    use crate::sample::Trigger;

    const GROUP: GroupId = GroupId::from_u128(9);

    fn config() -> HealthConfig {
        HealthConfig {
            stale_after: Duration::from_secs(30),
            lagging_after: 100,
        }
    }

    fn sample(node: u128, at: i64, role: Role) -> Sample {
        Sample {
            node_id: id(node),
            group_id: GROUP,
            sampled_at: at,
            trigger: Trigger::Interval,
            role,
            term: 2,
            current_leader: Some(id(1)),
            last_applied: Some(10),
            last_log_index: Some(10),
            membership: Membership {
                voters: [1, 2, 3].map(id).into(),
                learners: BTreeSet::new(),
            },
            leader_view: None,
        }
    }

    fn leader_sample(at: i64, down: &[u128], lags: &[(u128, u64)]) -> Sample {
        let mut leader = sample(1, at, Role::Leader);
        let down: BTreeSet<NodeId> = down.iter().map(|n| id(*n)).collect();
        leader.leader_view = Some(LeaderView {
            replication: lags
                .iter()
                .map(|(n, lag)| MemberReplication {
                    node_id: id(*n),
                    matched_index: Some(10 - lag.min(&10)),
                    lag: Some(*lag),
                })
                .collect(),
            members_up: [1, 2, 3]
                .map(id)
                .into_iter()
                .filter(|n| !down.contains(n))
                .collect(),
            members_down: down,
        });
        leader
    }

    fn statuses(fold: &HealthFold) -> Vec<(NodeId, Status)> {
        fold.health()
            .into_values()
            .map(|health| (health.node_id, health.status))
            .collect()
    }

    /// Folds `sample` as if the leader ingested it at the reporting node's own `sampled_at`.
    fn feed(fold: &mut HealthFold, sample: Sample) {
        let at = sample.sampled_at;
        fold.fold(sample, at);
    }

    #[test]
    fn a_node_whose_clock_runs_ahead_does_not_make_the_others_stale() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        // Node 3's clock is ten minutes ahead, but the leader ingested its sample at 1.1 s.
        fold.fold(sample(3, 601_000, Role::Follower), 1_100);

        assert_eq!(
            statuses(&fold),
            vec![
                (id(1), Status::Up),
                (id(2), Status::Up),
                (id(3), Status::Up)
            ]
        );
        assert_eq!(fold.newest_at(), Some(1_100));
    }

    #[test]
    fn a_later_leader_view_in_the_same_or_a_newer_term_replaces_the_held_one() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        feed(&mut fold, leader_sample(2_000, &[3], &[(2, 0)]));
        assert_eq!(fold.health()[&id(3)].status, Status::Down);

        let mut successor = leader_sample(3_000, &[], &[(1, 0), (3, 0)]);
        successor.node_id = id(2);
        successor.term = 3;
        feed(&mut fold, successor);
        assert_eq!(fold.health()[&id(3)].status, Status::Up);
    }

    #[test]
    fn a_sample_exactly_stale_after_old_is_fresh_and_a_lag_of_exactly_lagging_after_is_up() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        feed(&mut fold, sample(3, 31_000, Role::Follower));
        assert_eq!(fold.health()[&id(2)].status, Status::Up);

        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 100), (3, 101)]));
        assert_eq!(fold.health()[&id(2)].status, Status::Up);
        assert_eq!(fold.health()[&id(3)].status, Status::Lagging);
    }

    #[test]
    fn a_leader_view_in_a_sample_whose_role_is_not_leader_is_ignored() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        let mut impostor = leader_sample(1_500, &[2, 3], &[]);
        impostor.node_id = id(2);
        impostor.role = Role::Follower;
        feed(&mut fold, impostor);
        assert_eq!(fold.health()[&id(3)].status, Status::Up);
    }

    #[test]
    fn a_node_that_a_fresh_leader_view_reports_up_is_up_even_with_a_stale_own_sample() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        feed(&mut fold, leader_sample(60_000, &[], &[(2, 0), (3, 0)]));
        assert_eq!(fold.health()[&id(2)].status, Status::Up);
    }

    #[test]
    fn the_leader_view_decides_up_down_and_lagging() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        feed(&mut fold, sample(3, 1_000, Role::Follower));
        feed(&mut fold, leader_sample(1_000, &[3], &[(2, 500), (3, 0)]));

        assert_eq!(
            statuses(&fold),
            vec![
                (id(1), Status::Up),
                (id(2), Status::Lagging),
                (id(3), Status::Down),
            ]
        );
        let health = fold.health();
        assert_eq!(health[&id(1)].role, Some(Role::Leader));
        assert_eq!(health[&id(2)].role, Some(Role::Follower));
    }

    #[test]
    fn without_a_fresh_leader_view_a_stale_sample_means_down() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        feed(&mut fold, sample(3, 60_000, Role::Candidate));

        // The leader's view and node 2's sample are now more than 30 s older than node 3's.
        assert_eq!(
            statuses(&fold),
            vec![
                (id(1), Status::Down),
                (id(2), Status::Down),
                (id(3), Status::Up),
            ]
        );
    }

    #[test]
    fn a_node_outside_the_leaders_membership_is_removed() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        feed(&mut fold, leader_sample(1_000, &[], &[]));
        assert_eq!(fold.health()[&id(4)].status, Status::Removed);
        // A member that the leader names but that has never reported still gets a record.
        assert_eq!(fold.health()[&id(3)].role, None);
    }

    #[test]
    fn an_older_terms_leader_view_and_another_groups_samples_are_ignored() {
        let mut fold = HealthFold::new(GROUP, config());
        let mut current = leader_sample(1_000, &[], &[(2, 0), (3, 0)]);
        current.term = 5;
        feed(&mut fold, current);
        let mut deposed = leader_sample(1_500, &[2, 3], &[]);
        deposed.node_id = id(2);
        deposed.term = 4;
        feed(&mut fold, deposed);
        let mut elsewhere = sample(3, 1_500, Role::Follower);
        elsewhere.group_id = GroupId::from_u128(10);
        feed(&mut fold, elsewhere);

        assert_eq!(fold.health()[&id(3)].status, Status::Up);
        assert!(fold.latest().get(&id(3)).is_none());
    }

    #[test]
    fn only_changed_records_are_written() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        let written = fold.health();
        feed(&mut fold, sample(2, 2_000, Role::Follower));
        assert!(changes(&written, fold.health()).is_empty());

        feed(&mut fold, sample(2, 3_000, Role::Candidate));
        let changed = changes(&written, fold.health());
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].role, Some(Role::Candidate));
    }

    #[test]
    fn a_health_record_is_one_health_updated_event() {
        let record = HealthRecord {
            health: NodeHealth {
                node_id: id(2),
                status: Status::Lagging,
                role: Some(Role::Follower),
                term: Some(2),
                current_leader: Some(id(1)),
            },
            group_id: GROUP,
            observed_at: 5,
        };
        let part = record.to_part();
        assert_eq!(part.headers.get(bundle::ES_TOPIC), Some(HEALTH_TOPIC));
        assert_eq!(
            part.headers.get(bundle::ES_EVENT_KIND),
            Some(HEALTH_UPDATED)
        );
        let body: serde_json::Value = serde_json::from_slice(&part.body).expect("json");
        assert_eq!(body["status"], "lagging");
        assert_eq!(body["node_id"], id(2).to_string());
        assert_eq!(HealthRecord::decode(&part.body).expect("decodes"), record);
    }
}
