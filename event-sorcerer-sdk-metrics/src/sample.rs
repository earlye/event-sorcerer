//! The `metrics.sampled` event: what one node reports about itself in one group.
//!
//! Each sample is one event in `es-topic: metrics` of the group that it describes, with
//! `es-event-kind: metrics.sampled`, a fresh UUIDv7 `es-id`, `content-type: application/json`,
//! and, unless the emitter's [`crate::EmitterConfig::sample_ttl`] is `None`, an `es-ttl`: the
//! sample's retention in integer milliseconds from its ingestion. The emitter's default is
//! [`DEFAULT_SAMPLE_TTL`], 14 days, so that the topic does not grow forever in a group with no
//! governing TTL; a group whose governing TTL is shorter still evicts sooner, because the stored
//! retention is the shorter of the two. Its body is a [`Sample`], serialized with serde, for
//! example:
//!
//! ```json
//! {
//!   "node_id": "019f…", "group_id": "019f…", "sampled_at": 1764720000000,
//!   "trigger": "interval", "role": "leader", "term": 3,
//!   "current_leader": "019f…", "last_applied": 812, "last_log_index": 812,
//!   "membership": { "voters": ["019f…", "019f…"], "learners": [] },
//!   "leader_view": {
//!     "replication": [ { "node_id": "019f…", "matched_index": 810, "lag": 2 } ],
//!     "members_up": ["019f…", "019f…"], "members_down": []
//!   }
//! }
//! ```
//!
//! `leader_view` is `null` except in a sample from the node that was the leader when it sampled,
//! because only the leader knows how far each member has replicated. Every other field is the
//! reporting node's own view, which may be stale on a follower.
//!
//! Nothing creates the topic first: a topic is created by its first write (`CONTEXT.md`,
//! Topic), and each group has its own store, so the topic is per group automatically.

use std::collections::BTreeSet;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::validate::MAX_TTL_MILLIS;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use openraft::RaftMetrics;
use openraft::ServerState;
use serde::Deserialize;
use serde::Serialize;

/// The topic that metrics samples are written to, in each group.
pub const METRICS_TOPIC: &str = "metrics.samples";

/// The event kind of one sample.
pub use event_sorcerer_sdk::bundle::kinds::METRICS_SAMPLED;

/// How long the emitter asks each sample to be kept by default: 14 days.
pub const DEFAULT_SAMPLE_TTL: Duration = Duration::from_secs(14 * 24 * 60 * 60);

/// The reporting node's raft role when it sampled. openraft's `ServerState`, spelled in lower
/// case on the wire so that the event does not depend on openraft's `Debug` output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Learner,
    Follower,
    Candidate,
    Leader,
    Shutdown,
}

impl From<ServerState> for Role {
    fn from(state: ServerState) -> Self {
        match state {
            ServerState::Learner => Role::Learner,
            ServerState::Follower => Role::Follower,
            ServerState::Candidate => Role::Candidate,
            ServerState::Leader => Role::Leader,
            ServerState::Shutdown => Role::Shutdown,
        }
    }
}

/// Why the sample was taken: the periodic timer, or a role, leader or membership change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Trigger {
    Interval,
    Transition,
}

/// The group's effective membership as the reporting node sees it: the latest membership in its
/// log, which may not be committed yet.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Membership {
    pub voters: BTreeSet<NodeId>,
    pub learners: BTreeSet<NodeId>,
}

impl Membership {
    pub fn contains(&self, id: &NodeId) -> bool {
        self.voters.contains(id) || self.learners.contains(id)
    }
}

/// How far one member has replicated, as the leader sees it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberReplication {
    pub node_id: NodeId,
    /// The highest log index that the leader knows this member holds. `None` until the leader has
    /// replicated to it once.
    pub matched_index: Option<u64>,
    /// The leader's last log index minus `matched_index`. `None` when either is unknown.
    pub lag: Option<u64>,
}

/// What only the leader knows: per-member replication and which members are up.
///
/// A member is down when it is behind the leader's log and its matched index has not advanced
/// for the emitter's `down_after` (`crate::EmitterConfig`). A member that is caught up is up,
/// even if it has not been heard from recently, because there is nothing to send it; the
/// periodic samples are themselves log entries, so a member that has stopped falls behind within
/// one interval. The leader is always up in its own view.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderView {
    pub replication: Vec<MemberReplication>,
    pub members_up: BTreeSet<NodeId>,
    pub members_down: BTreeSet<NodeId>,
}

/// One `metrics.sampled` event's body. See the module doc for the event around it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sample {
    /// The reporting node's member id in this group.
    pub node_id: NodeId,
    pub group_id: GroupId,
    /// The reporting node's clock, in milliseconds since the Unix epoch. Informational: the
    /// health projector judges staleness by the leader's `ingested_at`, not by this.
    pub sampled_at: i64,
    pub trigger: Trigger,
    pub role: Role,
    pub term: u64,
    pub current_leader: Option<NodeId>,
    pub last_applied: Option<u64>,
    pub last_log_index: Option<u64>,
    pub membership: Membership,
    /// Present only when the reporting node was the leader.
    pub leader_view: Option<LeaderView>,
}

impl Sample {
    /// A sample of `metrics`, the reporting node's own raft metrics in `group_id`. `leader_view`
    /// is kept only when `metrics` is a leader's.
    pub fn from_metrics(
        group_id: GroupId,
        metrics: &RaftMetrics<NodeId, Node>,
        sampled_at: i64,
        trigger: Trigger,
        leader_view: Option<LeaderView>,
    ) -> Self {
        Self {
            node_id: metrics.id,
            group_id,
            sampled_at,
            trigger,
            role: metrics.state.into(),
            term: metrics.current_term,
            current_leader: metrics.current_leader,
            last_applied: metrics.last_applied.map(|log_id| log_id.index),
            last_log_index: metrics.last_log_index,
            membership: membership_of(metrics),
            leader_view: leader_view.filter(|_| metrics.state.is_leader()),
        }
    }

    /// The sample as one `metrics.sampled` event with a fresh UUIDv7 `es-id`. With a `ttl`, the
    /// event carries it as `es-ttl` in milliseconds, capped at the most that `es-ttl` accepts;
    /// without one it carries no `es-ttl`, and the group's governing TTL applies.
    pub fn to_part(&self, ttl: Option<Duration>) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, METRICS_SAMPLED);
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, METRICS_TOPIC);
        headers.push(bundle::CONTENT_TYPE, "application/json");
        if let Some(ttl) = ttl {
            let millis = ttl.as_millis().min(MAX_TTL_MILLIS as u128);
            headers.push(bundle::ES_TTL, millis.to_string());
        }
        let body = serde_json::to_vec(self).expect("a sample is always serializable");
        Part::new(headers, body)
    }

    /// The sample as a bundle of one event, ready for a [`crate::MetricsForwarder`]. `ttl` is
    /// as for [`Self::to_part`].
    pub fn to_bundle(&self, ttl: Option<Duration>) -> Bundle<'static> {
        Bundle::single(self.to_part(ttl))
    }

    pub fn decode(body: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(body)
    }
}

/// The voters and learners in `metrics`' effective membership (see [`Membership`]).
pub fn membership_of(metrics: &RaftMetrics<NodeId, Node>) -> Membership {
    let membership = metrics.membership_config.membership();
    Membership {
        voters: membership.voter_ids().collect(),
        learners: membership.learner_ids().collect(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use openraft::CommittedLeaderId;
    use openraft::LogId;
    use openraft::StoredMembership;

    use super::*;

    pub(crate) fn id(n: u128) -> NodeId {
        NodeId::from_u128(n)
    }

    pub(crate) fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(1, id(1)), index)
    }

    /// Raft metrics for node 1, the leader of a group whose voters are `voters`.
    pub(crate) fn leader_metrics(voters: &[u128]) -> RaftMetrics<NodeId, Node> {
        let mut metrics = RaftMetrics::new_initial(id(1));
        metrics.state = ServerState::Leader;
        metrics.current_term = 3;
        metrics.current_leader = Some(id(1));
        metrics.last_log_index = Some(10);
        metrics.last_applied = Some(log_id(10));
        let voters: BTreeSet<NodeId> = voters.iter().map(|n| id(*n)).collect();
        let nodes: BTreeMap<NodeId, Node> = voters.iter().map(|v| (*v, Node::default())).collect();
        metrics.membership_config = Arc::new(StoredMembership::new(
            Some(log_id(1)),
            openraft::Membership::new(vec![voters], nodes),
        ));
        metrics
    }

    #[test]
    fn a_sample_is_one_metrics_sampled_event_in_the_metrics_topic() {
        let group = GroupId::from_u128(9);
        let sample = Sample::from_metrics(
            group,
            &leader_metrics(&[1, 2]),
            1_000,
            Trigger::Interval,
            None,
        );
        let part = sample.to_part(None);

        assert_eq!(part.headers.get(bundle::ES_TOPIC), Some(METRICS_TOPIC));
        assert_eq!(part.headers.get(bundle::ES_TTL), None);
        assert_eq!(
            part.headers.get(bundle::ES_EVENT_KIND),
            Some(METRICS_SAMPLED)
        );
        let es_id = part.headers.get(bundle::ES_ID).expect("an es-id");
        assert_eq!(
            uuid::Uuid::parse_str(es_id)
                .expect("a uuid")
                .get_version_num(),
            7
        );
        assert_eq!(Sample::decode(&part.body).expect("decodes"), sample);

        let body: serde_json::Value = serde_json::from_slice(&part.body).expect("json");
        assert_eq!(body["role"], "leader");
        assert_eq!(body["trigger"], "interval");
        assert_eq!(body["term"], 3);
        assert_eq!(body["last_applied"], 10);
        assert_eq!(body["group_id"], group.to_string());
        assert_eq!(
            body["membership"]["voters"].as_array().map(Vec::len),
            Some(2)
        );
        assert!(body["leader_view"].is_null());
    }

    #[test]
    fn a_leader_view_is_kept_only_in_a_leaders_sample() {
        let group = GroupId::from_u128(9);
        let mut metrics = leader_metrics(&[1, 2]);
        let view = || Some(LeaderView::default());
        let leader = Sample::from_metrics(group, &metrics, 1_000, Trigger::Interval, view());
        assert!(leader.leader_view.is_some());

        metrics.state = ServerState::Follower;
        let follower = Sample::from_metrics(group, &metrics, 1_000, Trigger::Interval, view());
        assert!(follower.leader_view.is_none());
    }

    #[test]
    fn every_sample_gets_its_own_id() {
        let sample = Sample::from_metrics(
            GroupId::from_u128(9),
            &leader_metrics(&[1]),
            1_000,
            Trigger::Interval,
            None,
        );
        assert_ne!(
            sample
                .to_part(None)
                .headers
                .get(bundle::ES_ID)
                .map(str::to_string),
            sample
                .to_part(None)
                .headers
                .get(bundle::ES_ID)
                .map(str::to_string)
        );
    }

    #[test]
    fn a_sample_ttl_is_stamped_as_es_ttl_in_milliseconds() {
        let sample = Sample::from_metrics(
            GroupId::from_u128(9),
            &leader_metrics(&[1]),
            1_000,
            Trigger::Interval,
            None,
        );
        assert_eq!(
            sample
                .to_part(Some(DEFAULT_SAMPLE_TTL))
                .headers
                .get(bundle::ES_TTL),
            Some("1209600000")
        );
        assert_eq!(
            sample
                .to_part(Some(Duration::from_millis(1_500)))
                .headers
                .get(bundle::ES_TTL),
            Some("1500")
        );
        assert_eq!(
            sample
                .to_part(Some(Duration::MAX))
                .headers
                .get(bundle::ES_TTL),
            Some(MAX_TTL_MILLIS.to_string().as_str()),
            "a retention past what es-ttl accepts is capped, not rejected at Gate 1"
        );
    }
}
