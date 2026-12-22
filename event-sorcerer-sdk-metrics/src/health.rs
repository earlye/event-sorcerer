//! The "current health" projector: reads a group's `metrics.samples` topic and keeps one row per
//! node in the group's `metrics.health` projection.
//!
//! # Where the rows go
//!
//! `metrics.health` is a projection type (`CONTEXT.md`, Projection). Each time the projector
//! becomes active it looks `metrics.health` up in the topic registry:
//!
//! - when the registry has no row for it, the projector submits
//!   `topic.created { name: "metrics.health", asProjection: true }` on the group-topic, with
//!   `ttl` and `tombstoneTtl` both `null` (never), so that rows and tombstones are
//!   never evicted, and looks again;
//! - when the group has no registry, or `metrics.health` is a plain topic, it logs one warning and
//!   writes nothing until it next becomes active. Only a group's first application entry can
//!   declare the registry, so a group bootstrapped without one never has a `metrics.health`
//!   projection.
//!
//! A `topic.created` that matches the registry row exactly is Applied as a no-op, so two
//! projectors that both see no row yet do no harm.
//!
//! Each node has one row, whose `es-id` is the node id:
//!
//! - a `projection-entry.upserted` with a [`HealthRecord`] JSON body holds the node's health;
//! - a `projection-entry.deleted` leaves a tombstone over a live row whose node the held leader
//!   view does not count as a member, whether or not that view is fresh. Its `es-deleted-by` is
//!   the `es-id` of the leader sample held when the fold first saw the node outside the
//!   membership. A node with no sample of its own is never seen that way, so its tombstone uses
//!   the `es-id` of the held leader sample.
//!
//! Every write's `es-source-index` is the projector's `last_applied` raft index at the time of
//! the write. Each write is itself a later log entry, so the index grows across writes, rebuilds
//! and leader changes, and the SDK's ordering guard does not drop a newer verdict. A projector
//! that has not yet applied another member's last write may have its writes refused. It then
//! reads the rows again and rewrites them once it catches up. A node's own sample index would not
//! work: an `Up` and a later `Down` can come from the same sample, and the guard would drop the
//! `Down`. Nothing looks up the log entry at that index, so it does not matter if that entry has
//! since expired.
//!
//! # Why several members can run it
//!
//! Projectors on several members write the same rows without fighting over them, because the
//! rows that a projector writes depend only on the log up to the index that it stamps on them:
//!
//! - each catch-up folds only the `metrics.samples` events at or below that index; events applied
//!   after `last_applied` was read wait for the next catch-up;
//! - the fold drops a sample once its `delete_after` is below the newest `ingested_at` folded,
//!   the same `<` that storage's TTL chunks use against their own cutoff. A projector that has
//!   run since before a sample expired therefore holds the same samples as one that rebuilt
//!   after the sample was evicted, and does not keep writing `role`, `term` and
//!   `current_leader` from a sample that the other can no longer read.
//!
//! The SDK's ordering guard then keeps the row with the highest `es-source-index`, and a
//! projector that reads a row written at a higher index than its own finds it equal to its own
//! verdict once it has caught up, so it writes nothing.
//!
//! Two gaps remain, and both are short-lived. A TTL chunk's cutoff is the `ingested_at` of the
//! chunk's own entry, which can be later than the newest sample, so storage can evict a sample up
//! to one sampling interval before the fold drops it. A projector that rebuilds inside that
//! window holds one sample fewer than the others until the next sample arrives, and until then
//! the two may rewrite each other's row for that node. And the `es-deleted-by` of a tombstone
//! names the leader sample held when the fold first saw the node outside the membership; if that
//! sample has expired, a rebuilt projector names a later one. A tombstone is written only over a
//! live row, so that difference causes at most one extra write.
//!
//! The projector reads the rows back with `read_projection_page` and writes a row only when a
//! node's [`NodeHealth`] differs from it or the row is not a valid health row for this group,
//! and a tombstone only over a live row whose id is a node id. It reads the rows again only
//! after it has folded a new sample or after its last comparison wrote something, because
//! nothing else changes the health it derives.
//! Read the rows with the ordinary projection reads (`GET /topics/v1/{group}/health` in `api`).
//!
//! # Running it
//!
//! The projector is External tier: it turns the metrics events it has observed into state as of
//! that moment, so it can run anywhere that can read the group. Where it runs is the embedder's
//! choice. [`spawn_health_projector`] takes an [`ActivePredicate`]. `api` chooses it per node
//! with `--health-projector`: by default [`while_leader`], or [`always`], in which case a
//! follower's writes are forwarded to the leader (see "Why several members can run it" above).
//! Several nodes, or a follower and the leader, may run it at once.
//!
//! # Where the verdicts go, and the timer
//!
//! The projector delivers its verdicts to [`HealthSink`]s ([`crate::sink`]). [`ProjectionSink`]
//! writes the `metrics.health` projection described above. Other sinks (a broadcast, the console
//! or a file) receive only the nodes whose verdict changed, with a baseline per sink.
//!
//! A sample's `ingested_at` cannot make a node time out when no sample arrives at all, for example
//! when the projector outlives the leader of the group it reads. So the fold also records, on a
//! monotonic clock, when it folded each node's sample, and a timer re-judges on an interval: a
//! node that the projector has not heard from within `stale_after` is `Down`. The verdicts are
//! therefore not a pure function of the log. A rebuild after a failed catch-up keeps the receipt
//! times of the samples that the old fold held. A rebuild after the projector becomes active again
//! drops the fold and those times, and treats every sample as received now. The timer drives only
//! sinks that do not order by `last_applied`, because the SDK's `source_index` guard would drop a
//! write made at an unchanged `last_applied`. The in-group [`ProjectionSink`] is written when a
//! sample arrives, or when a later raft apply makes it compare the fold with the rows again after
//! a write; the timer never writes it.
//!
//! Each time it becomes active it rebuilds: it folds the whole `metrics.samples` topic, then
//! compares the result with the rows. On every later change it folds the `metrics.samples` events
//! past its cursor and compares again. Its cursor is kept in memory only.
//!
//! The SDK has no subscription API yet, so the projector learns about new events the way
//! `api`'s WebSocket does: it waits for `last_applied` to change on `node.raft.metrics()`, then
//! pages with `read_after`. Replace this loop once the SDK has an in-process subscription API.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::event_store::Position;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::topic;
use event_sorcerer_sdk::topic::ProjectionType;
use event_sorcerer_sdk::topic::TopicCreatedBody;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use futures::future::BoxFuture;
use openraft::RaftMetrics;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::bootstrap::wait_until_bootstrapped;
use crate::forwarder::deliver;
use crate::sample::Role;
use crate::sample::Sample;
use crate::sample::METRICS_SAMPLED;
use crate::sample::METRICS_TOPIC;
use crate::sink::push_changes;
use crate::sink::Baselines;
use crate::sink::HealthChange;
use crate::sink::HealthSink;
use crate::sink::SyncContext;
use crate::MetricsForwarder;

/// The projection type that holds one health row per node, in each group.
pub const HEALTH_TOPIC: &str = "metrics.health";

/// The default for [`HealthConfig::lagging_after`].
pub const DEFAULT_LAGGING_ENTRIES: u64 = 1_000;

/// How many events or rows one read returns.
const PAGE: u64 = 256;

/// A node's health, as the projector derives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Up,
    /// Up, but more than [`HealthConfig::lagging_after`] entries behind the leader.
    Lagging,
    Down,
}

impl std::fmt::Display for Status {
    /// The same lowercase name that the status has in a health row.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Status::Up => "up",
            Status::Lagging => "lagging",
            Status::Down => "down",
        })
    }
}

/// The part of a health row whose change causes a new write.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHealth {
    pub node_id: NodeId,
    pub status: Status,
    /// From the node's own latest sample; `None` when it has never reported.
    pub role: Option<Role>,
    pub term: Option<u64>,
    pub current_leader: Option<NodeId>,
}

/// The body of one node's row in the `metrics.health` projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthRecord {
    #[serde(flatten)]
    pub health: NodeHealth,
    pub group_id: GroupId,
    /// The newest `ingested_at` among the samples folded when this row was written: the
    /// leader's clock, in milliseconds since the Unix epoch.
    pub observed_at: i64,
}

impl HealthRecord {
    /// The `projection-entry.upserted` that writes this record as its node's row, with
    /// `source_index` as its `es-source-index`.
    pub fn to_upsert(&self, source_index: u64) -> Part<'static> {
        let mut headers = row_headers(
            topic::PROJECTION_ENTRY_UPSERTED,
            self.health.node_id,
            source_index,
        );
        headers.push(bundle::CONTENT_TYPE, "application/json");
        let body = serde_json::to_vec(self).expect("a health record is always serializable");
        Part::new(headers, body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(body)
    }
}

/// The `projection-entry.deleted` that leaves a tombstone for `node_id`'s row, with
/// `deleted_by` as its `es-deleted-by` and `source_index` as its `es-source-index`.
pub fn tombstone(node_id: NodeId, deleted_by: Uuid, source_index: u64) -> Part<'static> {
    let mut headers = row_headers(topic::PROJECTION_ENTRY_DELETED, node_id, source_index);
    headers.push(bundle::ES_DELETED_BY, deleted_by.to_string());
    Part::new(headers, Vec::new())
}

/// The `topic.created` that declares `metrics.health` as a projection type in `group_id`, whose
/// rows and tombstones are never evicted.
fn health_declaration(group_id: GroupId) -> Part<'static> {
    let body = TopicCreatedBody {
        name: HEALTH_TOPIC.to_string(),
        as_projection: true,
        ttl: None,
        tombstone_ttl: None,
        consensus: topic::Consensus::Required,
    };
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, topic::TOPIC_CREATED);
    headers.push(bundle::ES_TTL, bundle::duration::NEVER);
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, group_id.to_string());
    headers.push(bundle::CONTENT_TYPE, "application/json");
    Part::new(headers, body.encode())
}

fn row_headers(kind: &'static str, node_id: NodeId, source_index: u64) -> Headers<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, kind);
    headers.push(bundle::ES_ID, node_id.to_string());
    headers.push(bundle::ES_TOPIC, HEALTH_TOPIC);
    headers.push(bundle::ES_SOURCE_INDEX, source_index.to_string());
    headers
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

/// A monotonic clock. The fold reads it when it folds a sample and when it judges; tests supply
/// their own so that they need not sleep.
pub trait Clock: Send + Sync {
    fn now(&self) -> Instant;
}

/// The real monotonic clock.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// One folded sample, with the `es-id`, `ingested_at` and `delete_after` of the event that
/// carried it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Folded {
    pub sample: Sample,
    pub id: Uuid,
    pub ingested_at: i64,
    /// When storage may evict the event, in milliseconds since the Unix epoch on the leader's
    /// clock; `None` when it is never evicted.
    pub delete_after: Option<i64>,
    /// When this projector folded the sample, on its own monotonic clock.
    pub received: Instant,
}

impl Folded {
    /// Whether storage may already have evicted this sample's event, measured against `now`, an
    /// `ingested_at`. Storage evicts a row whose `delete_after` is below the cutoff, never one
    /// at it.
    fn expired(&self, now: i64) -> bool {
        self.delete_after.is_some_and(|at| at < now)
    }
}

/// The samples folded so far: each node's latest, the latest leader view, and the nodes that it
/// leaves out.
pub struct HealthFold {
    group_id: GroupId,
    config: HealthConfig,
    latest: BTreeMap<NodeId, Folded>,
    leader: Option<Folded>,
    /// Each node that has reported but that the held leader view does not count as a member,
    /// with the `es-id` of the leader sample held when the fold first saw the node outside the
    /// membership.
    removed: BTreeMap<NodeId, Uuid>,
    newest_at: Option<i64>,
    clock: Arc<dyn Clock>,
    /// Receipt times that an earlier fold recorded, by `es-id`. A sample folded again keeps its
    /// earlier receipt time.
    carried: HashMap<Uuid, Instant>,
}

impl HealthFold {
    pub fn new(group_id: GroupId, config: HealthConfig) -> Self {
        Self::with_clock(group_id, config, Arc::new(SystemClock))
    }

    /// Like [`Self::new`], with `clock` supplying each sample's receipt time and the time that
    /// [`Self::health`] judges against.
    pub fn with_clock(group_id: GroupId, config: HealthConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            group_id,
            config,
            clock,
            latest: BTreeMap::new(),
            leader: None,
            removed: BTreeMap::new(),
            newest_at: None,
            carried: HashMap::new(),
        }
    }

    /// The receipt time of every sample this fold holds, and of every sample that an earlier fold
    /// carried and this one has not folded yet, by `es-id`, for [`Self::carry_receipts`] on a fold
    /// that replaces this one. A sample in both keeps the older time.
    fn receipts(&self) -> HashMap<Uuid, Instant> {
        let mut receipts = self.carried.clone();
        let held = self.latest.values().chain(self.leader.as_ref());
        for folded in held {
            receipts
                .entry(folded.id)
                .and_modify(|time| *time = (*time).min(folded.received))
                .or_insert(folded.received);
        }
        receipts
    }

    /// Makes a sample folded from now on with an `es-id` in `receipts` keep that receipt time. A
    /// sample with another `es-id` is received now.
    fn carry_receipts(&mut self, receipts: HashMap<Uuid, Instant>) {
        self.carried = receipts;
    }

    /// Folds one sample, in log order, with the `es-id`, `ingested_at` and `delete_after` of its
    /// event. A sample for another group is ignored. A leader view counts only in a sample whose
    /// role is leader, and one from an older term than the one held is ignored: a deposed
    /// leader's last sample can still reach the new leader.
    ///
    /// Then drops every held sample whose `delete_after` is below the newest `ingested_at`
    /// folded, so that the fold holds what a rebuild from storage would read (see the module
    /// doc, "Why several members can run it"). A node with no sample left is dropped from
    /// [`Self::latest`] and [`Self::removed`]. An expired leader view is no longer held, and
    /// [`Self::removed`] is emptied with it.
    pub fn fold(&mut self, sample: Sample, id: Uuid, ingested_at: i64, delete_after: Option<i64>) {
        if sample.group_id != self.group_id {
            return;
        }
        self.newest_at = Some(self.newest_at.map_or(ingested_at, |at| at.max(ingested_at)));
        let now = self.clock.now();
        let folded = Folded {
            sample,
            id,
            ingested_at,
            delete_after,
            received: self.carried.get(&id).copied().unwrap_or(now),
        };
        let node_id = folded.sample.node_id;
        if folded.sample.leader_view.is_some()
            && folded.sample.role == Role::Leader
            && self
                .leader
                .as_ref()
                .is_none_or(|leader| folded.sample.term >= leader.sample.term)
        {
            let membership = &folded.sample.membership;
            self.removed.retain(|node, _| !membership.contains(node));
            for node in self.latest.keys() {
                if !membership.contains(node) {
                    self.removed.entry(*node).or_insert(folded.id);
                }
            }
            self.leader = Some(folded.clone());
        }
        if let Some(leader) = &self.leader {
            if !leader.sample.membership.contains(&node_id) {
                self.removed.entry(node_id).or_insert(leader.id);
            }
        }
        self.latest.insert(node_id, folded);
        self.expire();
    }

    /// Drops every held sample that storage may already have evicted, measured against the
    /// newest `ingested_at` folded.
    fn expire(&mut self) {
        let Some(now) = self.newest_at else {
            return;
        };
        self.latest.retain(|_, folded| !folded.expired(now));
        // When samples share one TTL, every earlier leader sample has expired too, so a rebuild
        // would hold no leader view and would leave no node out of the membership.
        if self
            .leader
            .as_ref()
            .is_some_and(|leader| leader.expired(now))
        {
            self.leader = None;
            self.removed.clear();
        }
        let latest = &self.latest;
        self.removed.retain(|node, _| latest.contains_key(node));
    }

    /// Each node's latest own sample.
    pub fn latest(&self) -> &BTreeMap<NodeId, Folded> {
        &self.latest
    }

    /// The newest `ingested_at` folded, or `None` before the first sample.
    pub fn newest_at(&self) -> Option<i64> {
        self.newest_at
    }

    /// Each node that has reported but that the held leader view does not count as a member,
    /// with the `es-id` of the leader sample held when the fold first saw the node outside the
    /// membership. Membership does not go stale, so the view counts here even when it is no
    /// longer fresh.
    pub fn removed(&self) -> &BTreeMap<NodeId, Uuid> {
        &self.removed
    }

    /// A sample is fresh when it is not older than `stale_after` measured against the newest
    /// sample folded, and this fold received it no more than `stale_after` ago on its own clock.
    fn fresh(&self, folded: &Folded) -> bool {
        let age = self
            .newest_at
            .unwrap_or(folded.ingested_at)
            .saturating_sub(folded.ingested_at);
        age <= self.config.stale_after.as_millis() as i64
            && self.clock.now().saturating_duration_since(folded.received)
                <= self.config.stale_after
    }

    /// The health of every node that has reported, or that a fresh leader view names, except the
    /// nodes in [`Self::removed`]. A sample that this fold received more than `stale_after` ago
    /// on its own monotonic clock is not fresh either.
    ///
    /// With a fresh leader view, the leader's word decides: the leader itself is up, a node it
    /// reports down is down, a node too far behind is lagging, and a node it reports up is up. A
    /// node that the view does not cover, and every node when there is no fresh leader view, is
    /// up if its own latest sample is fresh and down otherwise.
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
            .filter(|node_id| !self.removed.contains_key(node_id))
            .map(|node_id| {
                let own = self.latest.get(&node_id);
                let fresh = own.is_some_and(|folded| self.fresh(folded));
                let own = own.map(|folded| &folded.sample);
                let own_verdict = if fresh { Status::Up } else { Status::Down };
                let status = match leader {
                    None => own_verdict,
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

    /// The writes that bring `rows`, the live rows of the `metrics.health` projection, up to date:
    /// an upsert for each node whose health differs from its row, and a tombstone over each live
    /// row, valid or not, whose node the held leader view does not count as a member. The view
    /// counts whether or not it is fresh, because membership does not go stale. A tombstone's
    /// `es-deleted-by` is the node's `es-id` in [`Self::removed`], or the held leader sample's
    /// `es-id` for a node that is not there because it has no sample of its own. Every write
    /// carries `source_index`. Empty before the first sample.
    pub fn writes(&self, rows: &HealthRows, source_index: u64) -> Vec<Part<'static>> {
        let Some(observed_at) = self.newest_at else {
            return Vec::new();
        };
        let upserts = self
            .health()
            .into_values()
            .filter(|health| rows.health.get(&health.node_id) != Some(health))
            .map(|health| {
                HealthRecord {
                    health,
                    group_id: self.group_id,
                    observed_at,
                }
                .to_upsert(source_index)
            });
        let tombstones = self.leader.iter().flat_map(|leader| {
            rows.live
                .iter()
                .filter(|node_id| !leader.sample.membership.contains(node_id))
                .map(|node_id| {
                    let deleted_by = self.removed.get(node_id).copied().unwrap_or(leader.id);
                    tombstone(*node_id, deleted_by, source_index)
                })
        });
        upserts.chain(tombstones).collect()
    }
}

/// The live rows of the `metrics.health` projection.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HealthRows {
    /// The health in each row that holds its own node's health in this group.
    pub health: BTreeMap<NodeId, NodeHealth>,
    /// Every live row whose id is a node id, including the rows left out of [`Self::health`].
    pub live: BTreeSet<NodeId>,
}

impl HealthRows {
    /// Adds one row of the `metrics.health` projection, read back with `id` and `body`. A row whose
    /// id is not a node id is skipped with a warning. Every other row goes into `live`, and into
    /// [`Self::health`] too when it holds its own node's health in `group_id`.
    pub fn add(&mut self, group_id: GroupId, id: &str, body: &[u8]) {
        let node_id = match id.parse::<NodeId>() {
            Ok(node_id) => node_id,
            Err(e) => {
                tracing::warn!(group = %group_id, id, error = %e, "skipping a health row whose id is not a node id");
                return;
            }
        };
        self.live.insert(node_id);
        if let Some(health) = row_health(group_id, node_id, body) {
            self.health.insert(node_id, health);
        }
    }
}

impl From<BTreeMap<NodeId, NodeHealth>> for HealthRows {
    /// Rows that all hold their own node's health in this group.
    fn from(health: BTreeMap<NodeId, NodeHealth>) -> Self {
        let live = health.keys().copied().collect();
        Self { health, live }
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

/// Starts the health projector for `node`'s group, delivering to the `metrics.health` projection
/// through `forwarder` (a [`ProjectionSink`]), while `active` holds. Opt-in: nothing in the SDK
/// calls this.
///
/// It reads the `metrics.samples` topic whether or not the group's bootstrap declared health.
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
    spawn_health_projector_with_sinks(
        node,
        config,
        active,
        vec![Arc::new(ProjectionSink::new(forwarder))],
    )
}

/// Like [`spawn_health_projector`], delivering to `sinks` (see [`crate::sink`]). A sink that
/// does not order by `last_applied` is also driven by the re-judge timer, so a node that goes
/// silent is reported `Down` even when no sample arrives.
pub fn spawn_health_projector_with_sinks(
    node: Arc<EventSorcererNode>,
    config: HealthConfig,
    active: ActivePredicate,
    sinks: Vec<Arc<dyn HealthSink>>,
) -> HealthProjectorHandle {
    HealthProjectorHandle {
        task: tokio::spawn(run(node, sinks, config, active)),
    }
}

/// How often the timer re-judges: a third of `stale_after`, so that a silent node is reported
/// within about a third of `stale_after` after it times out.
fn rejudge_interval(config: HealthConfig) -> Duration {
    (config.stale_after / 3).max(Duration::from_millis(100))
}

/// Milliseconds since the Unix epoch, for a sink's `at`. If the system clock reads before the
/// epoch, logs a warning and returns 0.
fn now_millis() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(since) => since.as_millis() as i64,
        Err(e) => {
            tracing::warn!(error = %e, "the system clock is before the Unix epoch; sinks are told that now is 0");
            0
        }
    }
}

async fn run(
    node: Arc<EventSorcererNode>,
    sinks: Vec<Arc<dyn HealthSink>>,
    config: HealthConfig,
    active: ActivePredicate,
) {
    let mut watch = node.raft.metrics();
    if !wait_until_bootstrapped(&node, &mut watch, "health projector").await {
        return;
    }
    let timer_driven = sinks.iter().any(|sink| !sink.orders_by_last_applied());
    let mut tick = tokio::time::interval(rejudge_interval(config));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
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
            if follow.take().is_some() {
                for sink in &sinks {
                    sink.deactivated().await;
                }
            }
        } else {
            let current = follow.get_or_insert_with(|| {
                Follow::new(node.group_id, config, sinks.len(), clock.clone())
            });
            if current.applied != Some(applied) {
                current.applied = Some(applied);
                let source_index = applied.unwrap_or_default();
                if let Err(e) = current.catch_up(&node, &sinks, source_index).await {
                    tracing::warn!(group = %node.group_id, error = format!("{e:#}"), "health projector failed; it will rebuild");
                    current.restart(node.group_id, config, clock.clone());
                    for sink in sinks.iter().filter(|sink| sink.orders_by_last_applied()) {
                        sink.deactivated().await;
                    }
                }
            }
            if let Some(current) = follow.as_mut() {
                current.push(node.group_id, &sinks).await;
            }
        }
        tokio::select! {
            changed = watch.changed() => {
                if changed.is_err() {
                    tracing::info!(group = %node.group_id, "health projector stopping: raft stopped");
                    return;
                }
            }
            _ = tick.tick(), if timer_driven => {}
        }
    }
}

/// The projector's state while it is active. It starts empty and reads the `metrics.samples` topic
/// from the beginning on its first catch-up.
struct Follow {
    fold: HealthFold,
    /// The position of the last `metrics.samples` event read.
    metrics_cursor: Option<Position>,
    /// `last_applied` when the topics were last read; `Some(None)` for an empty log, `None`
    /// before the first read.
    applied: Option<Option<u64>>,
    /// What each sink has accepted.
    baselines: Baselines,
}

impl Follow {
    fn new(group_id: GroupId, config: HealthConfig, sinks: usize, clock: Arc<dyn Clock>) -> Self {
        Self {
            fold: HealthFold::with_clock(group_id, config, clock),
            metrics_cursor: None,
            applied: None,
            baselines: Baselines::new(sinks),
        }
    }

    /// Starts the fold and the cursor over after a failed catch-up, and keeps the baselines, so
    /// that a sink does not report every node as new. The rebuilt fold gives a sample that the
    /// old fold held the receipt time it had there, so a node already judged `Down` stays down
    /// when its sample is folded again. A sample that the old fold had not seen is received now.
    fn restart(&mut self, group_id: GroupId, config: HealthConfig, clock: Arc<dyn Clock>) {
        let receipts = self.fold.receipts();
        self.fold = HealthFold::with_clock(group_id, config, clock);
        self.fold.carry_receipts(receipts);
        self.metrics_cursor = None;
        self.applied = None;
    }

    /// Folds every `metrics.samples` event past the cursor up to log index `source_index`, then
    /// lets each sink that orders by `last_applied` bring its own state up to date, each write
    /// with `source_index`. Events past `source_index` are left for the next catch-up, so that
    /// the rows written match the index stamped on them.
    async fn catch_up(
        &mut self,
        node: &EventSorcererNode,
        sinks: &[Arc<dyn HealthSink>],
        source_index: u64,
    ) -> anyhow::Result<()> {
        let fold = &mut self.fold;
        let mut folded = false;
        let each = |event: StoredEvent| folded |= fold_event(fold, &event);
        let read_page = |after| node.read_after(Some(METRICS_TOPIC), after, PAGE);
        self.metrics_cursor = read_all(read_page, self.metrics_cursor, source_index, each).await?;
        let ctx = SyncContext {
            node,
            fold: &self.fold,
            source_index,
            folded,
        };
        for sink in sinks.iter().filter(|sink| sink.orders_by_last_applied()) {
            sink.sync(&ctx).await?;
        }
        Ok(())
    }

    /// Sends each sink that does not order by `last_applied` its changes since its baseline.
    async fn push(&mut self, group_id: GroupId, sinks: &[Arc<dyn HealthSink>]) {
        if self.fold.newest_at().is_none() {
            return;
        }
        push_changes(
            group_id,
            sinks,
            &mut self.baselines,
            &self.fold.health(),
            now_millis(),
        )
        .await;
    }
}

/// Whether the `metrics.health` projection type is ready to write, as far as this activation knows.
enum Declared {
    /// Not checked yet, or the declaration has not landed yet.
    Pending,
    Ready(ProjectionType),
    /// The group has no registry, or `metrics.health` is a plain topic. A warning has been logged.
    Idle,
}

struct ProjectionState {
    declared: Declared,
    /// Whether the next sync compares the fold with the rows even when it folded no new sample:
    /// true before the first comparison and after a comparison that wrote something, so that a
    /// write that was refused or lost is checked again.
    recheck: bool,
}

impl ProjectionState {
    fn new() -> Self {
        Self {
            declared: Declared::Pending,
            recheck: true,
        }
    }
}

/// The in-group sink: it writes the group's `metrics.health` projection through a
/// [`MetricsForwarder`].
///
/// It reads the stored rows back as its own state, writes only rows that differ, and orders its
/// writes by `last_applied` ([`HealthFold::writes`]). So the re-judge timer never writes it, and
/// it ignores [`HealthSink::apply`]. It is written when a sample arrives, or when a later raft
/// apply makes it compare the fold with the rows again after a write (the recheck). A stored
/// verdict also depends on this projector's local receipt times, not only on the log.
pub struct ProjectionSink {
    forwarder: Arc<dyn MetricsForwarder>,
    state: Mutex<ProjectionState>,
}

impl ProjectionSink {
    pub fn new(forwarder: Arc<dyn MetricsForwarder>) -> Self {
        Self {
            forwarder,
            state: Mutex::new(ProjectionState::new()),
        }
    }
}

impl HealthSink for ProjectionSink {
    fn orders_by_last_applied(&self) -> bool {
        true
    }

    fn apply<'a>(
        &'a self,
        _changes: &'a [HealthChange],
        _at: i64,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Makes sure that `health` is a projection type, then writes the rows that differ from the
    /// stored ones.
    fn sync<'a>(&'a self, ctx: &'a SyncContext<'a>) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            if let Declared::Pending = state.declared {
                state.declared = declare(ctx.node, self.forwarder.as_ref()).await?;
            }
            let Declared::Ready(projection_type) = &state.declared else {
                return Ok(());
            };
            if !(ctx.folded || state.recheck) || ctx.fold.newest_at().is_none() {
                return Ok(());
            }

            let rows = read_rows(ctx.node, projection_type).await?;
            let parts = ctx.fold.writes(&rows, ctx.source_index);
            state.recheck = !parts.is_empty();
            if !parts.is_empty() {
                deliver(
                    self.forwarder.as_ref(),
                    Bundle::new(Headers::new(), parts),
                    "health rows",
                )
                .await;
            }
            Ok(())
        })
    }

    fn deactivated(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            *self.state.lock().await = ProjectionState::new();
        })
    }
}

/// Looks `metrics.health` up in the registry, and declares it as a projection type when the
/// registry has no row for it.
async fn declare(
    node: &EventSorcererNode,
    forwarder: &dyn MetricsForwarder,
) -> anyhow::Result<Declared> {
    if node.lookup_topic(topic::REGISTRY_TYPE).await?.is_none() {
        tracing::warn!(
            group = %node.group_id,
            "health projector idle: this group has no topic registry ({}), so {HEALTH_TOPIC:?} \
             cannot be a projection type and this group will have no health rows. Only a \
             group's first entry, normally its bootstrap bundle, can declare the registry",
            topic::REGISTRY_TYPE
        );
        return Ok(Declared::Idle);
    }
    let mut entry = node.lookup_topic(HEALTH_TOPIC).await?;
    if entry.is_none() {
        deliver(
            forwarder,
            Bundle::single(health_declaration(node.group_id)),
            "the health projection type's declaration",
        )
        .await;
        entry = node.lookup_topic(HEALTH_TOPIC).await?;
    }
    Ok(match entry {
        Some(entry) => match entry.projection_type {
            Some(projection_type) => Declared::Ready(projection_type),
            None => {
                tracing::warn!(
                    group = %node.group_id,
                    "health projector idle: {HEALTH_TOPIC:?} is registered as a plain topic, \
                     for example because an earlier version of the projector wrote \
                     health.updated events to it. A plain topic cannot become a projection type, so this group \
                     will have no health rows. The group needs {HEALTH_TOPIC:?} declared as a \
                     projection type, for example in a fresh bootstrap"
                );
                Declared::Idle
            }
        },
        None => Declared::Pending,
    })
}

/// The live rows of the `metrics.health` projection: the id of every row whose id is a node id, and
/// the health of every such row whose body decodes to that node's health in `node`'s group.
async fn read_rows(
    node: &EventSorcererNode,
    projection_type: &ProjectionType,
) -> anyhow::Result<HealthRows> {
    let mut rows = HealthRows::default();
    let mut after: Option<String> = None;
    loop {
        let page = node
            .read_projection_page(projection_type, after.as_deref(), PAGE)
            .await?;
        let full = page.len() as u64 == PAGE;
        for row in page {
            rows.add(node.group_id, &row.id, &row.body);
            after = Some(row.id);
        }
        if !full {
            return Ok(rows);
        }
    }
}

/// The health that `node_id`'s row of the `metrics.health` projection holds, or `None`, with a
/// warning, when the row is not a health row for `group_id`. A row that is left out counts as
/// missing, so the projector rewrites it if the node still has health to report. If the node is
/// outside the held leader view's membership, the projector still tombstones the row.
fn row_health(group_id: GroupId, node_id: NodeId, body: &[u8]) -> Option<NodeHealth> {
    let record = match HealthRecord::decode(body) {
        Ok(record) => record,
        Err(e) => {
            tracing::warn!(group = %group_id, id = %node_id, error = %e, "skipping a health row whose body does not decode");
            return None;
        }
    };
    if record.health.node_id != node_id {
        tracing::warn!(group = %group_id, id = %node_id, body_node_id = %record.health.node_id, "skipping a health row whose body names another node");
        return None;
    }
    if record.group_id != group_id {
        tracing::warn!(group = %group_id, id = %node_id, row_group = %record.group_id, "skipping a health row whose body names another group");
        return None;
    }
    Some(record.health)
}

/// Folds `event`, read from the `metrics.samples` topic, into `fold` with its `es-id`, `ingested_at` and
/// `delete_after`. Returns whether it folded a sample: an event of another kind is skipped, and
/// one whose `es-id` is not a UUID or whose body does not decode is skipped with a warning.
fn fold_event(fold: &mut HealthFold, event: &StoredEvent) -> bool {
    if event.event_kind != METRICS_SAMPLED {
        return false;
    }
    let id = match event.id.parse::<Uuid>() {
        Ok(id) => id,
        Err(e) => {
            tracing::warn!(group = %fold.group_id, id = event.id, error = %e, "skipping a metrics sample whose es-id is not a UUID");
            return false;
        }
    };
    match Sample::decode(&event.body) {
        Ok(sample) => {
            fold.fold(sample, id, event.ingested_at, event.delete_after);
            true
        }
        Err(e) => {
            tracing::warn!(group = %fold.group_id, id = event.id, error = %e, "skipping an undecodable metrics sample; its node's health may read as down");
            false
        }
    }
}

/// Pages past `after` with `read_page`, which returns at most [`PAGE`] events past a position,
/// and hands each event up to and including log index `up_to` to `each`. Returns the position of
/// the last event handed over, or `after` when there was none.
async fn read_all<F, Page>(
    mut read_page: F,
    mut after: Option<Position>,
    up_to: u64,
    mut each: impl FnMut(StoredEvent),
) -> anyhow::Result<Option<Position>>
where
    F: FnMut(Option<Position>) -> Page,
    Page: std::future::Future<Output = anyhow::Result<Vec<StoredEvent>>>,
{
    loop {
        let page = read_page(after).await?;
        let full = page.len() as u64 == PAGE;
        for event in page {
            if event.log_index > up_to {
                return Ok(after);
            }
            after = Some((event.log_index, event.part));
            each(event);
        }
        if !full {
            return Ok(after);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::sample::tests::id;
    use crate::sample::LeaderView;
    use crate::sample::MemberReplication;
    use crate::sample::Membership;
    use crate::sample::Trigger;
    use event_sorcerer_sdk::bundle::validate::gate_one;
    use event_sorcerer_sdk::bundle::validate::SubmissionLimits;

    const GROUP: GroupId = GroupId::from_u128(9);

    fn config() -> HealthConfig {
        HealthConfig {
            stale_after: Duration::from_secs(30),
            lagging_after: 100,
        }
    }

    /// A clock that only moves when a test says so.
    pub(crate) struct ManualClock {
        base: Instant,
        offset: std::sync::Mutex<Duration>,
    }

    impl ManualClock {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                base: Instant::now(),
                offset: std::sync::Mutex::new(Duration::ZERO),
            })
        }

        pub(crate) fn advance(&self, by: Duration) {
            *self.offset.lock().unwrap() += by;
        }
    }

    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.base + *self.offset.lock().unwrap()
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

    /// The `es-id` that [`feed`] gives a sample's event: its `sampled_at` as a UUID.
    fn event_id(sample: &Sample) -> Uuid {
        Uuid::from_u128(sample.sampled_at as u128)
    }

    /// Folds `sample` as if the leader ingested it at the reporting node's own `sampled_at`.
    fn feed(fold: &mut HealthFold, sample: Sample) {
        let at = sample.sampled_at;
        let event = event_id(&sample);
        fold.fold(sample, event, at, None);
    }

    fn header<'a>(part: &'a Part<'_>, name: &str) -> Option<&'a str> {
        part.headers.get(name)
    }

    #[test]
    fn a_node_whose_clock_runs_ahead_does_not_make_the_others_stale() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        // Node 3's clock is ten minutes ahead, but the leader ingested its sample at 1.1 s.
        fold.fold(
            sample(3, 601_000, Role::Follower),
            Uuid::from_u128(3),
            1_100,
            None,
        );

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
    fn a_fresh_sample_keeps_a_node_up_as_the_clock_moves() {
        let clock = ManualClock::new();
        let mut fold = HealthFold::with_clock(GROUP, config(), clock.clone());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        clock.advance(Duration::from_secs(25));
        feed(&mut fold, sample(2, 26_000, Role::Follower));
        clock.advance(Duration::from_secs(25));
        assert_eq!(fold.health()[&id(2)].status, Status::Up);
    }

    #[test]
    fn a_leader_view_ages_out_by_receipt_time_even_though_its_ingested_at_is_the_newest() {
        let clock = ManualClock::new();
        let mut fold = HealthFold::with_clock(GROUP, config(), clock.clone());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        feed(&mut fold, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        assert_eq!(
            statuses(&fold),
            vec![
                (id(1), Status::Up),
                (id(2), Status::Up),
                (id(3), Status::Up)
            ]
        );

        // Nothing more is folded. The leader view is the newest sample by `ingested_at`, so it is
        // never stale by that measure; only the local clock can age it.
        clock.advance(Duration::from_secs(30));
        assert_eq!(
            fold.health()[&id(3)].status,
            Status::Up,
            "exactly stale_after is fresh"
        );
        clock.advance(Duration::from_secs(1));
        // Node 3 has no sample of its own, and only a fresh leader view names it, so it drops out.
        assert_eq!(
            statuses(&fold),
            vec![(id(1), Status::Down), (id(2), Status::Down)]
        );
    }

    #[test]
    fn the_rejudge_interval_is_a_third_of_stale_after_with_a_floor_of_100_ms() {
        let for_stale_after = |stale_after| {
            rejudge_interval(HealthConfig {
                stale_after,
                lagging_after: 100,
            })
        };
        assert_eq!(
            for_stale_after(Duration::from_secs(30)),
            Duration::from_secs(10)
        );
        assert_eq!(
            for_stale_after(Duration::from_millis(300)),
            Duration::from_millis(100)
        );
        assert_eq!(
            for_stale_after(Duration::from_millis(150)),
            Duration::from_millis(100)
        );
        assert_eq!(for_stale_after(Duration::ZERO), Duration::from_millis(100));
    }

    #[tokio::test]
    async fn follow_push_reports_a_silent_node_down_once_the_clock_passes_stale_after() {
        let clock = ManualClock::new();
        let mut follow = Follow::new(GROUP, config(), 1, clock.clone());
        let recorder = crate::sink::tests::Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![recorder.clone()];

        follow.push(GROUP, &sinks).await;
        assert!(recorder.calls().is_empty(), "nothing has been folded");

        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        follow.push(GROUP, &sinks).await;
        clock.advance(Duration::from_secs(31));
        follow.push(GROUP, &sinks).await;
        follow.push(GROUP, &sinks).await;

        let calls = recorder.calls();
        assert_eq!(
            calls.len(),
            2,
            "the second push after the change has nothing new"
        );
        assert_eq!(calls[0][0].new.as_ref().map(|h| h.status), Some(Status::Up));
        assert_eq!(calls[1][0].old.as_ref().map(|h| h.status), Some(Status::Up));
        assert_eq!(
            calls[1][0].new.as_ref().map(|h| h.status),
            Some(Status::Down)
        );
    }

    #[tokio::test]
    async fn follow_restart_keeps_the_baselines_so_nothing_is_reported_twice() {
        let clock = ManualClock::new();
        let mut follow = Follow::new(GROUP, config(), 1, clock.clone());
        let recorder = crate::sink::tests::Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![recorder.clone()];

        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        follow.push(GROUP, &sinks).await;
        assert_eq!(recorder.calls().len(), 1);

        follow.restart(GROUP, config(), clock.clone());
        assert!(follow.fold.newest_at().is_none());
        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        follow.push(GROUP, &sinks).await;
        assert_eq!(
            recorder.calls().len(),
            1,
            "the rebuilt verdict is unchanged"
        );
    }

    #[tokio::test]
    async fn follow_restart_keeps_receipt_times_so_a_down_node_does_not_come_back_up() {
        let clock = ManualClock::new();
        let mut follow = Follow::new(GROUP, config(), 1, clock.clone());
        let recorder = crate::sink::tests::Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![recorder.clone()];

        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        clock.advance(Duration::from_secs(31));
        follow.push(GROUP, &sinks).await;
        let delivered = recorder.calls().len();

        follow.restart(GROUP, config(), clock.clone());
        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        follow.push(GROUP, &sinks).await;

        let calls = recorder.calls();
        let came_up = calls.iter().flatten().any(|change| {
            change.old.as_ref().map(|h| h.status) == Some(Status::Down)
                && change.new.as_ref().map(|h| h.status) == Some(Status::Up)
        });
        assert!(!came_up, "no down -> up change is delivered");
        assert_eq!(calls.len(), delivered, "the verdict is unchanged");
    }

    #[tokio::test]
    async fn a_second_restart_keeps_receipt_times_of_samples_not_yet_folded() {
        let clock = ManualClock::new();
        let mut follow = Follow::new(GROUP, config(), 1, clock.clone());
        let recorder = crate::sink::tests::Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![recorder.clone()];

        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        clock.advance(Duration::from_secs(31));
        follow.push(GROUP, &sinks).await;
        let delivered = recorder.calls().len();

        follow.restart(GROUP, config(), clock.clone());
        follow.restart(GROUP, config(), clock.clone());
        feed(&mut follow.fold, sample(2, 1_000, Role::Follower));
        follow.push(GROUP, &sinks).await;

        let calls = recorder.calls();
        let came_up = calls.iter().flatten().any(|change| {
            change.old.as_ref().map(|h| h.status) == Some(Status::Down)
                && change.new.as_ref().map(|h| h.status) == Some(Status::Up)
        });
        assert!(!came_up, "no down -> up change is delivered");
        assert_eq!(calls.len(), delivered, "the verdict is unchanged");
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
    fn a_node_outside_the_leaders_membership_is_removed_by_the_first_sample_that_left_it_out() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        let first = leader_sample(1_000, &[], &[]);
        let first_id = event_id(&first);
        feed(&mut fold, first);
        feed(&mut fold, leader_sample(2_000, &[], &[]));
        assert!(!fold.health().contains_key(&id(4)));
        assert_eq!(fold.removed(), &BTreeMap::from([(id(4), first_id)]));
        // A member that the leader names but that has never reported still gets a record.
        assert_eq!(fold.health()[&id(3)].role, None);

        // A sample from the removed node does not bring it back, and keeps the first `es-id`.
        feed(&mut fold, sample(4, 3_000, Role::Learner));
        assert_eq!(fold.removed().get(&id(4)), Some(&first_id));

        // A leader view that counts it as a member again does.
        let mut rejoined = leader_sample(4_000, &[], &[]);
        rejoined.membership.learners.insert(id(4));
        feed(&mut fold, rejoined);
        assert!(fold.removed().is_empty());
        assert_eq!(fold.health()[&id(4)].status, Status::Up);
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
        // Leaves out node 1, which has reported, and node 3.
        deposed.membership.voters = [id(2)].into();
        feed(&mut fold, deposed);
        let mut elsewhere = sample(3, 1_500, Role::Follower);
        elsewhere.group_id = GroupId::from_u128(10);
        feed(&mut fold, elsewhere);

        assert_eq!(fold.health()[&id(3)].status, Status::Up);
        assert!(fold.latest().get(&id(3)).is_none());
        assert!(fold.removed().is_empty(), "{:?}", fold.removed());
    }

    #[test]
    fn a_node_whose_first_sample_follows_a_leader_view_that_leaves_it_out_is_removed() {
        let mut fold = HealthFold::new(GROUP, config());
        let leader = leader_sample(1_000, &[], &[]);
        let leader_id = event_id(&leader);
        feed(&mut fold, leader);
        feed(&mut fold, sample(4, 1_500, Role::Learner));

        assert_eq!(fold.removed(), &BTreeMap::from([(id(4), leader_id)]));
        assert!(!fold.health().contains_key(&id(4)));
    }

    const TTL: i64 = 60_000;

    /// Like [`feed`], with a `delete_after` of [`TTL`] past the sample's `ingested_at`.
    fn feed_expiring(fold: &mut HealthFold, sample: Sample) {
        let at = sample.sampled_at;
        let event = event_id(&sample);
        fold.fold(sample, event, at, Some(at + TTL));
    }

    #[test]
    fn a_sample_is_dropped_once_its_delete_after_is_below_the_newest_ingested_at() {
        let mut running = HealthFold::new(GROUP, config());
        feed_expiring(&mut running, leader_sample(1_000, &[], &[(2, 0), (3, 0)]));
        feed_expiring(&mut running, sample(3, 1_000, Role::Follower));
        // At its `delete_after`, storage keeps the sample, and so does the fold.
        feed_expiring(&mut running, leader_sample(61_000, &[], &[(2, 0), (3, 0)]));
        assert_eq!(running.health()[&id(3)].role, Some(Role::Follower));

        let last = leader_sample(61_001, &[], &[(2, 0), (3, 0)]);
        feed_expiring(&mut running, last.clone());
        assert!(!running.latest().contains_key(&id(3)));
        // The leader still names node 3, so it keeps a row, with no role of its own.
        assert_eq!(running.health()[&id(3)].role, None);

        // A projector that rebuilt after storage evicted the old samples reads only the last one.
        let mut rebuilt = HealthFold::new(GROUP, config());
        feed_expiring(&mut rebuilt, last);
        assert_eq!(running.health(), rebuilt.health());
        assert_eq!(running.removed(), rebuilt.removed());
        assert_eq!(running.newest_at(), rebuilt.newest_at());
    }

    #[test]
    fn an_expired_leader_view_is_dropped_with_the_nodes_it_left_out() {
        let mut running = HealthFold::new(GROUP, config());
        feed_expiring(&mut running, leader_sample(1_000, &[], &[]));
        // Node 4 is outside the membership, and its samples never expire.
        feed(&mut running, sample(4, 1_500, Role::Learner));
        assert!(running.removed().contains_key(&id(4)));

        let last = sample(2, 61_001, Role::Follower);
        feed_expiring(&mut running, last.clone());
        assert!(running.removed().is_empty());
        let rows = HealthRows {
            live: [id(4)].into(),
            ..HealthRows::default()
        };
        assert!(
            running
                .writes(&rows, 9)
                .iter()
                .all(|part| part.headers.get(bundle::ES_EVENT_KIND)
                    != Some(topic::PROJECTION_ENTRY_DELETED)),
            "no leader view is held, so nothing is tombstoned"
        );

        let mut rebuilt = HealthFold::new(GROUP, config());
        feed(&mut rebuilt, sample(4, 1_500, Role::Learner));
        feed_expiring(&mut rebuilt, last);
        assert_eq!(running.health(), rebuilt.health());
        assert_eq!(running.removed(), rebuilt.removed());
    }

    /// A stored `metrics.sampled` event at `log_index`, with an empty body.
    fn stored(log_index: u64) -> StoredEvent {
        StoredEvent {
            id: log_index.to_string(),
            log_index,
            part: 0,
            topic: METRICS_TOPIC.to_string(),
            event_kind: METRICS_SAMPLED.to_string(),
            headers: Vec::new(),
            span: bundle::PartSpan::new(0, 0, 0).unwrap(),
            body: Vec::new(),
            ingested_at: 0,
            delete_after: None,
        }
    }

    /// `sample` as a stored `metrics.sampled` event, ingested at its `sampled_at` and evicted
    /// [`TTL`] later.
    fn stored_sample(log_index: u64, sample: &Sample) -> StoredEvent {
        StoredEvent {
            id: event_id(sample).to_string(),
            body: serde_json::to_vec(sample).unwrap(),
            ingested_at: sample.sampled_at,
            delete_after: Some(sample.sampled_at + TTL),
            ..stored(log_index)
        }
    }

    #[test]
    fn fold_event_folds_a_stored_sample_with_its_delete_after() {
        let mut fold = HealthFold::new(GROUP, config());
        assert!(fold_event(
            &mut fold,
            &stored_sample(1, &sample(3, 1_000, Role::Follower))
        ));
        assert!(fold.latest().contains_key(&id(3)));

        // Past node 3's `delete_after`, so its sample expires.
        assert!(fold_event(
            &mut fold,
            &stored_sample(2, &leader_sample(61_001, &[], &[(2, 0), (3, 0)]))
        ));
        assert!(!fold.latest().contains_key(&id(3)));
    }

    /// Reads `events` past `after` from `read_all`, with `read_page` paging through them as
    /// `read_after` does, and returns the cursor and the log index of each event handed over.
    async fn read_up_to(
        events: &[StoredEvent],
        after: Option<Position>,
        up_to: u64,
    ) -> (Option<Position>, Vec<u64>) {
        let read_page = |after: Option<Position>| {
            let page: Vec<StoredEvent> = events
                .iter()
                .filter(|event| after.is_none_or(|after| (event.log_index, event.part) > after))
                .take(PAGE as usize)
                .cloned()
                .collect();
            async move { Ok(page) }
        };
        let mut seen = Vec::new();
        let cursor = read_all(read_page, after, up_to, |event| seen.push(event.log_index))
            .await
            .unwrap();
        (cursor, seen)
    }

    #[tokio::test]
    async fn read_all_stops_at_up_to_and_resumes_from_its_cursor() {
        // More than a page, so that the bound falls on the second page.
        let events: Vec<StoredEvent> = (1..=PAGE + 10).map(stored).collect();

        let (cursor, seen) = read_up_to(&events, None, PAGE + 5).await;
        assert_eq!(seen, (1..=PAGE + 5).collect::<Vec<_>>());
        assert_eq!(cursor, Some((PAGE + 5, 0)));

        let (cursor, seen) = read_up_to(&events, cursor, PAGE + 10).await;
        assert_eq!(seen, (PAGE + 6..=PAGE + 10).collect::<Vec<_>>());
        assert_eq!(cursor, Some((PAGE + 10, 0)));

        // A bound below the next event hands nothing over and keeps the cursor.
        let (cursor, seen) = read_up_to(&events[3..], Some((2, 0)), 3).await;
        assert!(seen.is_empty());
        assert_eq!(cursor, Some((2, 0)));
    }

    #[test]
    fn the_health_declaration_is_a_projection_type_that_keeps_everything() {
        let part = health_declaration(GROUP);
        assert_eq!(
            header(&part, bundle::ES_EVENT_KIND),
            Some(topic::TOPIC_CREATED)
        );
        assert_eq!(
            header(&part, bundle::ES_TOPIC),
            Some(GROUP.to_string().as_str())
        );
        let body = TopicCreatedBody::decode(&part.body).expect("a valid topic.created body");
        assert_eq!(body.name, HEALTH_TOPIC);
        assert!(body.projection_type.is_some());
        assert_eq!(body.ttl, None);
        assert_eq!(body.tombstone_ttl, None);
        assert_eq!(header(&part, bundle::ES_TTL), Some("null"));
    }

    #[test]
    fn a_row_is_read_back_only_when_it_holds_its_own_nodes_health_in_this_group() {
        let record = HealthRecord {
            health: NodeHealth {
                node_id: id(2),
                status: Status::Up,
                role: Some(Role::Follower),
                term: Some(2),
                current_leader: Some(id(1)),
            },
            group_id: GROUP,
            observed_at: 5,
        };
        let body = |record: &HealthRecord| serde_json::to_vec(record).expect("json");

        assert_eq!(
            row_health(GROUP, id(2), &body(&record)),
            Some(record.health.clone())
        );
        assert_eq!(row_health(GROUP, id(2), b"{}"), None);
        assert_eq!(row_health(GROUP, id(3), &body(&record)), None);
        let elsewhere = HealthRecord {
            group_id: GroupId::from_u128(10),
            ..record.clone()
        };
        assert_eq!(row_health(GROUP, id(2), &body(&elsewhere)), None);
    }

    #[test]
    fn every_row_whose_id_is_a_node_id_is_live_and_only_valid_rows_have_health() {
        let valid = HealthRecord {
            health: NodeHealth {
                node_id: id(2),
                status: Status::Up,
                role: Some(Role::Follower),
                term: Some(2),
                current_leader: Some(id(1)),
            },
            group_id: GROUP,
            observed_at: 5,
        };
        let mut elsewhere = valid.clone();
        elsewhere.health.node_id = id(3);
        elsewhere.group_id = GroupId::from_u128(10);
        let body = |record: &HealthRecord| serde_json::to_vec(record).expect("json");

        let mut rows = HealthRows::default();
        rows.add(GROUP, &id(2).to_string(), &body(&valid));
        rows.add(GROUP, &id(3).to_string(), &body(&elsewhere));
        rows.add(GROUP, "not-a-node", &body(&valid));

        assert_eq!(rows.live, BTreeSet::from([id(2), id(3)]));
        assert_eq!(rows.health, BTreeMap::from([(id(2), valid.health)]));
    }

    #[test]
    fn only_changed_rows_are_written() {
        let mut fold = HealthFold::new(GROUP, config());
        assert!(fold.writes(&HealthRows::default(), 7).is_empty());
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        let rows = HealthRows::from(fold.health());
        feed(&mut fold, sample(2, 2_000, Role::Follower));
        assert!(fold.writes(&rows, 7).is_empty());

        feed(&mut fold, sample(2, 3_000, Role::Candidate));
        let writes = fold.writes(&rows, 7);
        assert_eq!(writes.len(), 1);
        let record = HealthRecord::decode(&writes[0].body).expect("decodes");
        assert_eq!(record.health.role, Some(Role::Candidate));
        assert_eq!(record.observed_at, 3_000);
    }

    #[test]
    fn a_removed_node_is_tombstoned_only_while_it_has_a_row() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        let leader = leader_sample(1_000, &[], &[]);
        let deleted_by = event_id(&leader);
        feed(&mut fold, leader);
        let mut health = fold.health();
        let mut gone = health[&id(3)].clone();
        gone.node_id = id(4);
        health.insert(id(4), gone);
        let mut rows = HealthRows::from(health);

        let writes = fold.writes(&rows, 12);
        assert_eq!(writes.len(), 1);
        let part = &writes[0];
        assert_eq!(
            header(part, bundle::ES_EVENT_KIND),
            Some(topic::PROJECTION_ENTRY_DELETED)
        );
        assert_eq!(
            header(part, bundle::ES_ID),
            Some(id(4).to_string().as_str())
        );
        assert_eq!(
            header(part, bundle::ES_DELETED_BY),
            Some(deleted_by.to_string().as_str())
        );
        assert_eq!(header(part, bundle::ES_SOURCE_INDEX), Some("12"));

        rows.health.remove(&id(4));
        rows.live.remove(&id(4));
        assert!(fold.writes(&rows, 13).is_empty());
    }

    #[test]
    fn a_removed_node_is_tombstoned_when_the_held_leader_view_is_stale() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        let leader = leader_sample(1_000, &[], &[]);
        let deleted_by = event_id(&leader);
        feed(&mut fold, leader);
        let mut health = fold.health();
        let mut gone = health[&id(3)].clone();
        gone.node_id = id(4);
        health.insert(id(4), gone);
        let rows = HealthRows::from(health);
        // A later sample from node 2 makes the leader sample at 1_000 older than `stale_after`.
        feed(&mut fold, sample(2, 60_000, Role::Follower));

        let writes = fold.writes(&rows, 12);
        let tombstones: Vec<_> = writes
            .iter()
            .filter(|part| {
                header(part, bundle::ES_EVENT_KIND) == Some(topic::PROJECTION_ENTRY_DELETED)
            })
            .collect();
        assert_eq!(tombstones.len(), 1);
        let part = tombstones[0];
        assert_eq!(
            header(part, bundle::ES_ID),
            Some(id(4).to_string().as_str())
        );
        assert_eq!(
            header(part, bundle::ES_DELETED_BY),
            Some(deleted_by.to_string().as_str())
        );
    }

    #[test]
    fn a_member_with_no_samples_that_leaves_the_membership_is_tombstoned() {
        let mut fold = HealthFold::new(GROUP, config());
        let mut with_learner = leader_sample(1_000, &[], &[]);
        with_learner.membership.learners.insert(id(5));
        feed(&mut fold, with_learner);
        // Node 5 never samples, but the fresh leader view names it, so it gets a row.
        let rows = HealthRows::from(fold.health());
        assert!(rows.live.contains(&id(5)));

        let without = leader_sample(2_000, &[], &[]);
        let deleted_by = event_id(&without);
        feed(&mut fold, without);
        assert!(fold.removed().is_empty());

        let writes = fold.writes(&rows, 12);
        assert_eq!(writes.len(), 1);
        let part = &writes[0];
        assert_eq!(
            header(part, bundle::ES_EVENT_KIND),
            Some(topic::PROJECTION_ENTRY_DELETED)
        );
        assert_eq!(
            header(part, bundle::ES_ID),
            Some(id(5).to_string().as_str())
        );
        assert_eq!(
            header(part, bundle::ES_DELETED_BY),
            Some(deleted_by.to_string().as_str())
        );
    }

    #[test]
    fn a_removed_node_whose_row_is_not_valid_is_still_tombstoned() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        let leader = leader_sample(1_000, &[], &[]);
        let deleted_by = event_id(&leader);
        feed(&mut fold, leader);
        // Node 4's row names another group, so `read_rows` leaves it out of `rows.health`.
        let mut rows = HealthRows::from(fold.health());
        rows.live.insert(id(4));

        let writes = fold.writes(&rows, 12);
        assert_eq!(writes.len(), 1);
        let part = &writes[0];
        assert_eq!(
            header(part, bundle::ES_EVENT_KIND),
            Some(topic::PROJECTION_ENTRY_DELETED)
        );
        assert_eq!(
            header(part, bundle::ES_ID),
            Some(id(4).to_string().as_str())
        );
        assert_eq!(
            header(part, bundle::ES_DELETED_BY),
            Some(deleted_by.to_string().as_str())
        );
    }

    #[test]
    fn the_health_writes_and_the_declaration_pass_gate_one() {
        let mut fold = HealthFold::new(GROUP, config());
        feed(&mut fold, sample(4, 1_000, Role::Learner));
        feed(&mut fold, sample(2, 1_000, Role::Follower));
        let mut health = fold.health();
        feed(&mut fold, leader_sample(1_000, &[], &[]));
        feed(&mut fold, sample(2, 2_000, Role::Candidate));
        // Node 4 is removed and has a row; node 2 has changed.
        health.insert(id(4), health[&id(2)].clone());
        health.get_mut(&id(4)).expect("node 4").node_id = id(4);
        let writes = fold.writes(&HealthRows::from(health), 12);
        let kinds: BTreeSet<&str> = writes
            .iter()
            .filter_map(|part| header(part, bundle::ES_EVENT_KIND))
            .collect();
        assert_eq!(
            kinds,
            BTreeSet::from([
                topic::PROJECTION_ENTRY_UPSERTED,
                topic::PROJECTION_ENTRY_DELETED
            ])
        );

        let limits = SubmissionLimits::default();
        if let Err(report) = gate_one(&Bundle::new(Headers::new(), writes), &limits, &[]) {
            panic!("Gate 1 refused the health writes: {report:?}");
        }
        if let Err(report) = gate_one(&Bundle::single(health_declaration(GROUP)), &limits, &[]) {
            panic!("Gate 1 refused the health declaration: {report:?}");
        }
    }

    #[test]
    fn a_health_record_is_one_upsert_of_its_nodes_row() {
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
        let part = record.to_upsert(42);
        assert_eq!(header(&part, bundle::ES_TOPIC), Some(HEALTH_TOPIC));
        assert_eq!(
            header(&part, bundle::ES_EVENT_KIND),
            Some(topic::PROJECTION_ENTRY_UPSERTED)
        );
        assert_eq!(
            header(&part, bundle::ES_ID),
            Some(id(2).to_string().as_str())
        );
        assert_eq!(header(&part, bundle::ES_SOURCE_INDEX), Some("42"));
        let body: serde_json::Value = serde_json::from_slice(&part.body).expect("json");
        assert_eq!(body["status"], "lagging");
        assert_eq!(body["node_id"], id(2).to_string());
        assert_eq!(HealthRecord::decode(&part.body).expect("decodes"), record);
    }

    #[test]
    fn a_tombstone_names_its_node_and_the_sample_that_removed_it() {
        let deleted_by = Uuid::from_u128(77);
        let part = tombstone(id(4), deleted_by, 9);
        assert_eq!(header(&part, bundle::ES_TOPIC), Some(HEALTH_TOPIC));
        assert_eq!(
            header(&part, bundle::ES_EVENT_KIND),
            Some(topic::PROJECTION_ENTRY_DELETED)
        );
        assert_eq!(
            header(&part, bundle::ES_ID),
            Some(id(4).to_string().as_str())
        );
        assert_eq!(
            header(&part, bundle::ES_DELETED_BY),
            Some(deleted_by.to_string().as_str())
        );
        assert_eq!(header(&part, bundle::ES_SOURCE_INDEX), Some("9"));
        assert!(part.body.is_empty());
    }
}
