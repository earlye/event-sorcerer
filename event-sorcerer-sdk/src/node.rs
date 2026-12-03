//! The async facade a binary (or an in-process test) embeds: constructs the openraft `Raft`
//! instance wired to turso_core-backed storage and the HTTP network layer, and exposes
//! higher-level, CLI-shaped operations (`submit`, `bootstrap`, `add_learner`, ...) on top of
//! it. `raft` itself is public rather than hidden behind pass-through wrappers: the peer-RPC
//! routes (`crate::routes::raft_router`) call `append_entries`/`vote` on it directly, matching
//! openraft's own reference network layer. A checkpoint is the exception, because it has to be
//! staged before openraft sees it ([`EventSorcererNode::receive_checkpoint`]). The router checks that each
//! request is addressed to this member before it delegates; the calls themselves add nothing,
//! so wrapping them here would only add indirection.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use bytes::Bytes;
use futures::Stream;
use openraft::error::ClientWriteError;
use openraft::error::Fatal;
use openraft::error::ForwardToLeader;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use openraft::raft::SnapshotResponse;
use openraft::ChangeMembers;
use openraft::Config;
use openraft::LogId;
use openraft::Raft;
use openraft::RaftMetrics;
use openraft::Snapshot;
use openraft::SnapshotPolicy;
use openraft::Vote;

use crate::bundle;
use crate::bundle::validate::check_encoded_size;
use crate::bundle::validate::gate_one;
use crate::bundle::validate::BundleValidator;
use crate::bundle::validate::Rejection;
use crate::bundle::validate::RejectionReport;
use crate::bundle::validate::SubmissionLimits;
use crate::bundle::Bundle;
use crate::group_config;
use crate::network::NetworkFactory;
use crate::storage;
use crate::storage::checkpoint::CheckpointData;
use crate::storage::checkpoint::ReceiveError;
use crate::storage::checkpoint::Staged;
use crate::storage::event_store::EventRange;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::Position;
use crate::storage::event_store::Probe;
use crate::storage::Link;
use crate::storage::StateMachineStore;
use crate::storage::Storage;
use crate::storage::StoredEvent;
use crate::types::AppRequest;
use crate::types::AppResponse;
use crate::types::GroupId;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// What [`EventSorcererNode::new`] takes: one instance's membership in one group. An instance in
/// several groups runs one node per group.
///
/// The group's peers are not here. Which group a node joins, and who else is in it, is the
/// host's deployment concern; the SDK learns members only through `bootstrap` and the
/// membership calls.
pub struct NodeConfig {
    /// The group this node is a member of. Supplied by the host: operator-configured, or
    /// generated for a group that only this host will ever run.
    pub group_id: GroupId,
    /// This member's identity in the group, openraft's NodeId. Supplied by the host, never
    /// minted here; checked against the identity `storage` records (see [`storage::open`]).
    pub instance_id: NodeId,
    /// The RAFT base URL this member advertises to its peers.
    pub base_url: Node,
    pub storage: Storage,
    pub raft_timeouts: RaftTimeouts,
    pub checkpoints: CheckpointPolicy,
}

/// The openraft timeouts that this member runs with, in milliseconds.
///
/// They are per member, and nothing makes the members of a group agree on them. Startup checks
/// only this member's own values, so a leader whose heartbeat is much longer than a follower's
/// election timeouts makes that follower call elections. Give every member the same values.
///
/// openraft also uses `heartbeat_interval_millis` as the time limit for each `append_entries`
/// call, so it sets the largest entry that can replicate. The leader's heartbeat is the one that
/// matters for that.
///
/// [`EventSorcererNode::new`] refuses a zero `heartbeat_interval_millis`, which would leave no
/// time for any `append_entries` call. openraft's `Config::validate` also makes it refuse values
/// where `election_timeout_min_millis` is not above `heartbeat_interval_millis`, or is not below
/// `election_timeout_max_millis`.
///
/// Nothing here sets an upper bound. openraft does arithmetic on these values without checking
/// for overflow, so values far beyond any sensible timeout can make it panic; `api`'s CLI
/// refuses anything above one hour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftTimeouts {
    pub heartbeat_interval_millis: u64,
    pub election_timeout_min_millis: u64,
    pub election_timeout_max_millis: u64,
}

impl RaftTimeouts {
    /// Twice openraft's defaults (50 / 150 / 300 ms), to leave headroom on a loaded machine.
    /// `api`'s default bundle limit was measured at a 100 ms heartbeat.
    pub const DEFAULT: Self = Self {
        heartbeat_interval_millis: 100,
        election_timeout_min_millis: 300,
        election_timeout_max_millis: 600,
    };
}

impl Default for RaftTimeouts {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// When this member takes a checkpoint, and how many applied log entries it keeps behind one.
///
/// A follower that needs an entry the leader no longer keeps is sent a checkpoint instead, so
/// these decide how far behind a follower can fall and still catch up from the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointPolicy {
    /// Take a checkpoint once this many entries have been applied since the last one.
    pub every_entries: u64,
    /// Keep this many applied entries in the log behind the last checkpoint.
    pub keep_entries: u64,
}

impl CheckpointPolicy {
    /// openraft's defaults.
    pub const DEFAULT: Self = Self {
        every_entries: 5000,
        keep_entries: 1000,
    };
}

impl Default for CheckpointPolicy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

pub struct EventSorcererNode {
    pub group_id: GroupId,
    pub id: NodeId,
    pub base_url: Node,
    pub raft: Raft<TypeConfig>,
    state_machine: StateMachineStore,
    /// Gate 1 admission control. Leader-local by design — see [`SubmissionLimits`].
    limits: SubmissionLimits,
    /// Speculative pre-checks run on the leader before anything is proposed. Never
    /// authoritative; Gate 2 re-decides inside `apply()`.
    validators: Vec<Arc<dyn BundleValidator>>,
}

/// What [`EventSorcererNode::bootstrap`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bootstrapped {
    /// `initialize()` ran: this call created the group.
    Initialized,
    /// This node already holds state for the group, so nothing was done.
    AlreadyInitialized,
}

impl EventSorcererNode {
    /// Opens on the group db `storage` names. See [`Storage`] for what the host owns.
    ///
    /// Takes a [`Storage`] rather than a path because the SDK should never know whether its
    /// filesystem is real: it makes no directories and names no files. Building the IO and
    /// naming the db are the host's job.
    pub async fn new(config: NodeConfig) -> anyhow::Result<Self> {
        let NodeConfig {
            group_id,
            instance_id: id,
            base_url,
            storage,
            raft_timeouts,
            checkpoints,
        } = config;

        // openraft's `validate` accepts a zero heartbeat, so that one is checked here.
        // `validate` refuses timeouts that are out of order, and its error stops startup.
        anyhow::ensure!(
            raft_timeouts.heartbeat_interval_millis > 0,
            "the RAFT heartbeat interval must be above zero"
        );
        let config = Config {
            heartbeat_interval: raft_timeouts.heartbeat_interval_millis,
            election_timeout_min: raft_timeouts.election_timeout_min_millis,
            election_timeout_max: raft_timeouts.election_timeout_max_millis,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(checkpoints.every_entries),
            max_in_snapshot_log_to_keep: checkpoints.keep_entries,
            ..Default::default()
        };
        let config = Arc::new(
            config
                .validate()
                .context("the RAFT timeouts are out of order")?,
        );

        // Refuses a db that records a different id, or no id at all, so this member reads back
        // its vote, log and membership under the id it was given.
        let (log_store, state_machine, freshness) = storage::open(&storage, group_id, id)?;
        tracing::info!(name = %storage.name, ?freshness, "opened group storage");
        let network = NetworkFactory::new();

        let raft = Raft::new(id, config, network, log_store, state_machine.clone()).await?;

        Ok(Self {
            group_id,
            id,
            base_url,
            raft,
            state_machine,
            limits: SubmissionLimits::default(),
            validators: Vec::new(),
        })
    }

    /// Sets Gate 1 admission limits. event-sorcerer ships none of its own: a bundle is bounded
    /// by what one RAFT entry and one `apply()` pass can carry, which is a deployment property.
    pub fn with_limits(mut self, limits: SubmissionLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Registers a speculative Gate 1 validator. See [`BundleValidator`] for why this is an
    /// availability mechanism rather than a correctness one, and why implementations must be
    /// side-effect-free.
    pub fn with_validator(mut self, validator: Arc<dyn BundleValidator>) -> Self {
        self.validators.push(validator);
        self
    }

    /// Publishes a bundle supplied as an encoded MIME message — the raw `POST` body, or a
    /// WebSocket frame's payload. Decodes it with [`Self::decode_submission`] and delegates to
    /// [`Self::submit_bundle`].
    ///
    /// Failures are real [`RejectionReport`]s, not look-alike strings, so a transport can
    /// classify them by downcast and answer 400 rather than 500.
    ///
    /// Like [`Self::submit_bundle`], this does not refuse cluster-internal event kinds; its docs
    /// list them.
    pub async fn submit(&self, message: Vec<u8>) -> anyhow::Result<AppResponse> {
        let bundle = self.decode_submission(&message)?;
        self.submit_bundle(bundle).await
    }

    /// Applies this node's byte and part limits to an encoded MIME message, then decodes it.
    ///
    /// This is the first half of [`Self::submit`], for a caller that needs to inspect the
    /// decoded bundle before handing it to [`Self::submit_bundle`] without decoding twice.
    pub fn decode_submission<'a>(&self, message: &'a [u8]) -> Result<Bundle<'a>, RejectionReport> {
        // Both limits are checked before `decode` allocates anything, because both bound work
        // `decode` would otherwise already have done.
        //
        // The byte cap additionally has to see the bytes *as received*: `decode` discards a
        // multipart preamble and epilogue, so a cap applied afterwards would let an arbitrarily
        // large epilogue through behind a tiny bundle. The part cap matters for the same reason
        // in the other dimension — a body of repeated bare delimiters is cheap to send and
        // expensive to materialize, so checking it only after `decode` would let a 100-part
        // limit be reached by way of millions of already-allocated parts.
        if let Some(rejection) = check_encoded_size(message.len(), &self.limits) {
            return Err(RejectionReport::single(rejection));
        }
        if let Some(max) = self.limits.max_parts {
            let parts = bundle::count_parts(message).map_err(|e| {
                RejectionReport::single(Rejection::submission(format!("malformed bundle: {e}")))
            })?;
            if parts > max {
                return Err(RejectionReport::single(Rejection::submission(format!(
                    "bundle has {parts} parts, over the {max}-part limit"
                ))));
            }
        }

        bundle::decode(message).map_err(|e| {
            RejectionReport::single(Rejection::submission(format!("malformed bundle: {e}")))
        })
    }

    /// Runs Gate 1, stamps the bundle, and proposes it as one RAFT log entry.
    ///
    /// Ordering matters and is not incidental:
    ///
    /// 1. **Gate 1 first**, against exactly what the caller sent — so a caller-supplied
    ///    `es-ingested-at` is reported rather than silently overwritten.
    /// 2. **Then stamp.** `es-ingested-at` is one leader clock reading carried inside the
    ///    entry, never `now()` re-read in `apply()`; replicas reading their own clocks would
    ///    compute different `delete_after` values and diverge.
    /// 3. **Then encode, once**, and check the byte limit against that — the entry actually
    ///    replicated, which is the thing worth bounding. An earlier version encoded a second
    ///    time purely to measure the pre-stamp form, doubling transient allocation on the publish
    ///    path to avoid counting a ~40-byte header.
    ///
    /// The stamped `Bundle` is therefore a faithful parse of the replicated message, so a
    /// leader may reuse it for its own apply instead of re-parsing. The invariant that makes
    /// that sound is `decode(encode(b)).parts == b.parts`, with outer headers preserved except
    /// for `Content-Type`, which [`bundle::encode`] owns — see its docs, and the codec's
    /// round-trip tests.
    ///
    /// Neither this nor [`Self::submit`] refuses cluster-internal event kinds:
    /// `events.ttl_chunk`, `projection-entry.ttl_chunk`, `events.evict_chunk`,
    /// `events.evict_progress` and `events.evict_completed`. Only the cluster itself should
    /// produce these. A bundle carrying one from a client has the same effect as one the cluster
    /// proposed, so it can evict data early or fake a purge's record. A caller that passes
    /// untrusted input must filter them out first, for example with the `api` crate's
    /// event-kind allow-list layer. See `docs/adr/0009-publish-checks-are-optional-middleware.md`.
    /// `events.evict_immediately` is not on this list: clients may publish it, and the SDK does
    /// not check roles.
    pub async fn submit_bundle(&self, mut bundle: Bundle<'_>) -> anyhow::Result<AppResponse> {
        let validators: Vec<&dyn BundleValidator> =
            self.validators.iter().map(AsRef::as_ref).collect();
        gate_one(&bundle, &self.limits, &validators)?;

        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, now_millis().to_string());
        if let Some(governing_ttl) = self.governing_ttl().await? {
            bundle
                .headers
                .set(bundle::ES_GOVERNING_TTL, governing_ttl.to_string());
        }
        // An unset ceiling stamps nothing rather than stamping a sentinel: absence already means
        // unlimited at Gate 2, and a sentinel would be a second spelling of the same fact.
        let message = bundle::encode(&bundle);

        if let Some(rejection) = check_encoded_size(message.len(), &self.limits) {
            return Err(RejectionReport::single(rejection).into());
        }

        let resp = self
            .raft
            .client_write(AppRequest {
                message: message.into(),
            })
            .await?;
        Ok(resp.data)
    }

    /// The group's governing TTL ceiling in milliseconds, `None` meaning unlimited, read from the
    /// group configuration this member has applied (`group_config::GOVERNING_TTL_KEY`).
    ///
    /// Stamped into every bundle this node proposes rather than consulted at apply time, so that
    /// `apply()` clamps against one value on every member. The read may be stale, which is
    /// harmless: whatever the leader stamps is authoritative for that entry.
    ///
    /// `u64` because it is a duration, not an instant: a negative ceiling would give every event
    /// in the group a `delete_after` before its own ingestion, and there is no reason to let that
    /// be expressible.
    pub async fn governing_ttl(&self) -> anyhow::Result<Option<u64>> {
        let value = self
            .state_machine
            .config_value(group_config::GOVERNING_TTL_KEY)
            .await?;
        Ok(group_config::governing_ttl(value.as_deref()))
    }

    /// The group configuration this member has applied: every key set by a `group.configured`
    /// event. A local read, so a lagging follower may not have the latest value.
    pub async fn group_config(&self) -> anyhow::Result<BTreeMap<String, String>> {
        self.state_machine.read_config().await
    }

    /// Every event this member has stored, in position order.
    pub async fn read_events(&self) -> anyhow::Result<Vec<StoredEvent>> {
        self.state_machine.read_events().await
    }

    /// The event with this id in `topic`, if this member has it stored. A local read: a lagging
    /// follower may not have it yet.
    pub async fn read_event(&self, topic: &str, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        self.state_machine.read_event(topic, id).await
    }

    /// The event with this id, in whatever topic it is stored, if this member has it stored.
    /// Dedup is by id alone, so this finds the copy that a resubmitted id was deduplicated
    /// against even when the resubmission named another topic. A local read, like
    /// [`Self::read_event`].
    pub async fn read_event_by_id(&self, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        self.state_machine.read_event_by_id(id).await
    }

    /// The events that link to the event `target_id` in `topic`, each with the link key it
    /// matched under, in position order. `link_key` narrows the result to one key. `None` when
    /// `topic` holds no event `target_id`, as [`Self::read_event`] would report it. A local read,
    /// like [`Self::read_event`].
    ///
    /// A link whose target was not stored when its source was applied has no edge, so its source
    /// never appears here.
    pub async fn links_to(
        &self,
        topic: &str,
        target_id: &str,
        link_key: Option<&str>,
    ) -> anyhow::Result<Option<Vec<Link>>> {
        self.state_machine
            .links_to(topic, target_id, link_key)
            .await
    }

    /// The events this member has stored in `topic` within `range`, in position order. A local
    /// read, like [`Self::read_event`].
    pub async fn read_range(
        &self,
        topic: &str,
        range: &EventRange,
    ) -> anyhow::Result<Vec<StoredEvent>> {
        self.state_machine.read_range(topic, range).await
    }

    /// At most `limit` events past the position `after`, in `topic` or in every topic when it is
    /// `None`, in position order. A local read, like [`Self::read_event`]. Paging with this, from
    /// the last position returned, never holds a whole range in memory.
    pub async fn read_after(
        &self,
        topic: Option<&str>,
        after: Option<Position>,
        limit: u64,
    ) -> anyhow::Result<Vec<StoredEvent>> {
        self.state_machine.read_after(topic, after, limit).await
    }

    /// How many events this member has stored past the position `after`, in `topic` or in every
    /// topic, counting no further than `cap`.
    pub async fn count_after(
        &self,
        topic: Option<&str>,
        after: Option<Position>,
        cap: u64,
    ) -> anyhow::Result<u64> {
        self.state_machine.count_after(topic, after, cap).await
    }

    /// `ttl-manager`'s probe: does this member hold anything a chunk with this cutoff would
    /// remove? Advisory — it decides only whether to propose a chunk.
    pub async fn probe(&self, table: &str, cutoff: i64) -> anyhow::Result<Probe> {
        self.state_machine.probe(table, cutoff).await
    }

    /// Every ongoing chain purge this member has recorded, in request order.
    pub async fn ongoing_purges(&self) -> anyhow::Result<Vec<OngoingPurge>> {
        self.state_machine.read_purges().await
    }

    /// The purge loop's read: the oldest ongoing purge, if any. Advisory, like [`Self::probe`].
    pub async fn first_purge(&self) -> anyhow::Result<Option<OngoingPurge>> {
        self.state_machine.first_purge().await
    }

    /// Initializes a pristine cluster with the given member set (which may be just this node,
    /// for single-member mode). Per openraft's own docs, `initialize()` "will work for
    /// single-node or multi-node cluster formation" and "should be called with all discovered
    /// nodes" directly, so initial bootstrap does not need separate add_learner and
    /// promote_learners calls. Those remain useful later for growing an already-running cluster.
    ///
    /// `InitializeError::NotAllowed` is reported as [`Bootstrapped::AlreadyInitialized`] rather
    /// than as an error: that's the sole case openraft's own docs say is safe to ignore. It is
    /// decided from this node's own persisted vote and log alone, so it says nothing about the
    /// group's other members; a caller that creates groups must ask them separately. A caller
    /// that does something only when the group is new, such as submitting its bootstrap bundle,
    /// does it only on [`Bootstrapped::Initialized`]. `NotInMembers` (the given member set
    /// doesn't include this node's own id) is a real configuration bug and is propagated.
    pub async fn bootstrap(&self, members: BTreeMap<NodeId, Node>) -> anyhow::Result<Bootstrapped> {
        match self.raft.initialize(members).await {
            Ok(()) => Ok(Bootstrapped::Initialized),
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {
                tracing::info!(group = %self.group_id, "group already initialized, skipping");
                Ok(Bootstrapped::AlreadyInitialized)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Does this node hold any state for its group: a log entry, or a vote it has cast? The same
    /// test that makes `initialize()` refuse with `NotAllowed`.
    pub async fn is_initialized(&self) -> anyhow::Result<bool> {
        Ok(self.raft.is_initialized().await?)
    }

    pub fn self_as_member(&self) -> (NodeId, Node) {
        (self.id, self.base_url.clone())
    }

    /// Refuses with openraft's own `ForwardToLeader`, the same error a membership change gets,
    /// unless this node is the group's leader. A caller can then learn where to send the change
    /// before it does any work of its own. openraft makes the same check when the change is
    /// proposed; this only answers earlier.
    pub fn require_leader(&self) -> anyhow::Result<()> {
        let metrics = self.metrics();
        if metrics.state.is_leader() {
            return Ok(());
        }
        Err(forward_to_leader(&metrics).into())
    }

    /// Adds `id` at `base_url` as a learner, then waits up to [`MEMBERSHIP_WAIT`] for the leader
    /// to replicate to it at least once ([`ReplicationNotStarted`] otherwise). That shows that
    /// RAFT requests reach the learner; it does not mean that the learner has caught up. When the
    /// leader no longer keeps the early entries, the first replication is a checkpoint transfer,
    /// which has to finish within the wait.
    ///
    /// The learner stays recorded when the wait runs out. Adding an id that is already a member
    /// leaves openraft's membership as it is, including the `base_url` recorded first, so a retry
    /// resumes the wait.
    ///
    /// openraft's own blocking wait is not used: in 0.9.24 it has no effective time limit, and
    /// `add_learner` returns `Ok` whatever the wait found.
    pub async fn add_learner(&self, id: NodeId, base_url: url::Url) -> anyhow::Result<()> {
        let peer = Node::new(base_url).map_err(|e| anyhow::anyhow!(e))?;
        let requested = peer.base_url().clone();
        self.raft.add_learner(id, peer, false).await?;
        let waited = self
            .wait_as_leader(|replication| matched_index(replication, &id).is_some())
            .await?;
        if let Waited::Done = waited {
            return Ok(());
        }
        // A retry with another base_url does not replace the one recorded first, so name the
        // URL that the leader actually uses.
        let recorded = self
            .metrics()
            .membership_config
            .membership()
            .get_node(&id)
            .map(|node| node.base_url().clone())
            .unwrap_or_else(|| requested.clone());
        Err(ReplicationNotStarted {
            learner: id,
            requested: (recorded != requested).then_some(requested),
            base_url: recorded,
            waited: MEMBERSHIP_WAIT,
        }
        .into())
    }

    /// Removes `ids` from the voters. A removed voter does not stay on as a learner. An id that
    /// is not a voter is skipped, so a retry after a lost reply succeeds again. Returns the voter
    /// set after the change, so a voter whose id the caller mistyped is still listed.
    ///
    /// openraft refuses a request (including a retry) that arrives while an earlier membership
    /// change is still being committed; retry until it succeeds. If an earlier change was
    /// interrupted, the metrics show two configs, and a retry completes the change. Send every
    /// retry to the current leader, as the metrics of any member name it. A former leader that
    /// removed its own id is no longer the leader and may not know the new one.
    ///
    /// openraft refuses to remove every voter. Removing the leader is allowed: it commits the
    /// change and steps down.
    pub async fn remove_voters(&self, ids: BTreeSet<NodeId>) -> anyhow::Result<BTreeSet<NodeId>> {
        self.change_voters(ChangeMembers::RemoveVoters(ids)).await
    }

    /// Promotes the learners `ids` to voters. An id that is already a voter is skipped, so a
    /// retry after a lost reply succeeds again. An id that is neither a learner nor a voter is
    /// refused by openraft. Returns the voter set after the change.
    ///
    /// On the leader, each learner in `ids` must first reach the leader's last log index as of
    /// this call, within [`MEMBERSHIP_WAIT`]. If any does not, nothing is promoted and the error
    /// is [`LearnersBehind`]. A learner can still fall behind between that check and the commit.
    /// The check is skipped when `ids` names an id that is neither a learner nor a voter, which
    /// openraft refuses anyway, and on a node that is not the leader, which openraft refuses or
    /// redirects. A node that becomes the leader after this check, but before openraft's own,
    /// promotes without waiting.
    ///
    /// openraft refuses a request (including a retry) that arrives while an earlier membership
    /// change is still being committed; retry until it succeeds. If an earlier change was
    /// interrupted, the metrics show two configs, and a retry completes the change. Send every
    /// retry to the current leader, as the metrics of any member name it.
    pub async fn promote_learners(
        &self,
        ids: BTreeSet<NodeId>,
    ) -> anyhow::Result<BTreeSet<NodeId>> {
        let metrics = self.metrics();
        let membership = metrics.membership_config.membership();
        let waiting: BTreeSet<NodeId> = membership
            .learner_ids()
            .filter(|id| ids.contains(id))
            .collect();
        let check = metrics.state.is_leader()
            && !waiting.is_empty()
            && ids.iter().all(|id| membership.get_node(id).is_some());
        let target = if check { metrics.last_log_index } else { None };
        if let Some(target) = target {
            let reached = |matched: Option<u64>| matched.is_some_and(|index| index >= target);
            let caught_up = |replication: &Replication| {
                waiting
                    .iter()
                    .all(|id| reached(matched_index(replication, id)))
            };
            if let Waited::TimedOut(replication) = self.wait_as_leader(caught_up).await? {
                let lagging = waiting
                    .iter()
                    .map(|id| (*id, matched_index(&replication, id)))
                    .filter(|(_, matched)| !reached(*matched))
                    .collect();
                return Err(LearnersBehind {
                    target_index: target,
                    lagging,
                    waited: MEMBERSHIP_WAIT,
                }
                .into());
            }
        }
        self.change_voters(ChangeMembers::AddVoterIds(ids)).await
    }

    /// Waits up to [`MEMBERSHIP_WAIT`] for the leader's replication metrics to satisfy `done`.
    /// Returns openraft's `ForwardToLeader` when this node stops being the leader meanwhile, so
    /// the caller can repeat the request on the new leader.
    async fn wait_as_leader(
        &self,
        mut done: impl FnMut(&Replication) -> bool,
    ) -> anyhow::Result<Waited> {
        let mut rx = self.raft.metrics();
        let mut last = Replication::new();
        let waited = tokio::time::timeout(MEMBERSHIP_WAIT, async {
            loop {
                {
                    let metrics = rx.borrow_and_update();
                    match &metrics.replication {
                        Some(replication) if done(replication) => return Ok(()),
                        Some(replication) => last.clone_from(replication),
                        None => return Err(anyhow::Error::from(forward_to_leader(&metrics))),
                    }
                }
                rx.changed()
                    .await
                    .context("the RAFT core stopped while waiting for replication")?;
            }
        })
        .await;
        match waited {
            Ok(result) => result.map(|()| Waited::Done),
            Err(_elapsed) => Ok(Waited::TimedOut(last)),
        }
    }

    async fn change_voters(
        &self,
        change: ChangeMembers<NodeId, Node>,
    ) -> anyhow::Result<BTreeSet<NodeId>> {
        let res = self.raft.change_membership(change, false).await?;
        let membership = res
            .membership
            .context("openraft returned no membership for a membership change")?;
        Ok(membership.voter_ids().collect())
    }

    /// The checkpoint that this member has staged, which it reports to a leader that is about
    /// to send one (`crate::storage::checkpoint`).
    ///
    /// Waits for any receive or install in progress, so that a leader whose connection has just
    /// dropped sees what that connection delivered, not the staging from before it.
    pub async fn staged_checkpoint(&self) -> Result<Option<Staged>, ReceiveError> {
        let _receiving = self.state_machine.lock_receiving().await;
        self.state_machine.staged_checkpoint().await
    }

    /// Stages a checkpoint stream from the leader whose vote is `vote`, then hands it to
    /// openraft, which installs it or declines it.
    ///
    /// The `Err` is about the stream; the `Ok` carries openraft's answer, for the leader.
    /// openraft answers only after an install has finished, so a checkpoint still staged by then
    /// was declined, and is discarded.
    pub async fn receive_checkpoint<S, E>(
        &self,
        vote: Vote<NodeId>,
        body: S,
    ) -> Result<Result<SnapshotResponse<NodeId>, Fatal<NodeId>>, ReceiveError>
    where
        S: Stream<Item = Result<Bytes, E>>,
        E: std::fmt::Display,
    {
        let _receiving = self.state_machine.lock_receiving().await;
        let received = self.state_machine.receive_checkpoint(body).await?;
        let id = received.id();
        let snapshot = Snapshot {
            meta: received.meta().clone(),
            snapshot: Box::new(CheckpointData::Received(received)),
        };
        let answer = self.raft.install_full_snapshot(vote, snapshot).await;
        // openraft's answer stands either way; the next checkpoint clears stale staging.
        if let Err(e) = self.state_machine.discard_checkpoint(id).await {
            tracing::warn!(checkpoint = %id, error = %e, "discarding a declined checkpoint failed");
        }
        Ok(answer)
    }

    pub fn metrics(&self) -> RaftMetrics<NodeId, Node> {
        self.raft.metrics().borrow().clone()
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.raft.shutdown().await?;
        Ok(())
    }
}

/// How long [`EventSorcererNode::add_learner`] waits for replication to a new learner to start,
/// and [`EventSorcererNode::promote_learners`] waits for learners to catch up. The
/// raft-timeouts-as-group-configuration issue covers making it a group setting.
pub const MEMBERSHIP_WAIT: Duration = Duration::from_secs(10);

/// The leader's replication metrics: each member's highest log id that the leader knows it holds.
type Replication = BTreeMap<NodeId, Option<LogId<NodeId>>>;

/// How [`EventSorcererNode::wait_as_leader`] ended, other than by an error.
enum Waited {
    /// The replication metrics satisfied the caller's test.
    Done,
    /// The wait ran out. This is the replication map that the test last refused, so the caller
    /// reports the same state that decided the outcome.
    TimedOut(Replication),
}

/// [`EventSorcererNode::add_learner`] recorded the learner, but the leader did not replicate to
/// it within the wait. The learner stays recorded.
#[derive(Debug)]
pub struct ReplicationNotStarted {
    pub learner: NodeId,
    /// The base_url that the membership records for the learner, which the leader replicates to.
    pub base_url: url::Url,
    /// The base_url that this request asked for, when it differs from the recorded one: a
    /// repeated request does not replace the base_url recorded first.
    pub requested: Option<url::Url>,
    pub waited: Duration,
}

impl std::fmt::Display for ReplicationNotStarted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "learner {} was added at {}, but after {} s the leader has not replicated anything \
             to it; check that the node at that URL is running and serves its RAFT routes there",
            self.learner,
            self.base_url,
            self.waited.as_secs()
        )?;
        if let Some(requested) = &self.requested {
            write!(f, ". This request asked for {requested}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ReplicationNotStarted {}

/// [`EventSorcererNode::promote_learners`] promoted nothing, because these learners did not reach
/// the leader's last log index within the wait.
#[derive(Debug)]
pub struct LearnersBehind {
    /// The leader's last log index when the request arrived.
    pub target_index: u64,
    /// Each lagging learner, and the highest log index that the leader knows it holds (`None`
    /// when the leader has never replicated to it).
    pub lagging: BTreeMap<NodeId, Option<u64>>,
    pub waited: Duration,
}

impl std::fmt::Display for LearnersBehind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lagging: Vec<String> = self
            .lagging
            .iter()
            .map(|(id, matched)| match matched {
                Some(index) => format!("{id} (matched index {index})"),
                None => format!("{id} (matched index none)"),
            })
            .collect();
        write!(
            f,
            "no learner was promoted: after {} s, these learners had not reached the leader's \
             last log index {} as of the request: {}",
            self.waited.as_secs(),
            self.target_index,
            lagging.join(", ")
        )
    }
}

impl std::error::Error for LearnersBehind {}

/// openraft's own refusal for a membership change on a node that is not the leader, naming the
/// leader that `metrics` knows, if any.
fn forward_to_leader(
    metrics: &RaftMetrics<NodeId, Node>,
) -> RaftError<NodeId, ClientWriteError<NodeId, Node>> {
    let leader_node = metrics.current_leader.and_then(|leader| {
        metrics
            .membership_config
            .membership()
            .get_node(&leader)
            .cloned()
    });
    RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
        leader_id: metrics.current_leader,
        leader_node,
    }))
}

/// The highest log index that the leader knows `id` holds, from its replication metrics.
fn matched_index(replication: &Replication, id: &NodeId) -> Option<u64> {
    replication
        .get(id)
        .copied()
        .flatten()
        .map(|log_id| log_id.index)
}

/// Milliseconds since the Unix epoch.
///
/// A plain integer rather than a formatted timestamp: this value is compared and added to (a
/// TTL) far more often than it is displayed, and an unambiguous integer avoids committing the
/// wire format to a date-library dependency before the event store needs one.
///
/// Every caller is outside `apply()` — the leader stamping an entry, or `ttl-manager` deciding
/// whether to propose a chunk. `apply()` itself never reads a clock; it reads the stamp the
/// entry carries.
pub(crate) fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        // A clock before the epoch is a misconfigured host, not a recoverable condition worth
        // propagating through every publish. `0` is chosen to be obviously wrong *and* harmless
        // in both directions it now travels: as a leader stamp every TTL'd event would be born
        // expired, and as `ttl-manager`'s probe cutoff nothing would ever be found to evict —
        // so a host this broken stops evicting rather than over-evicting.
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::scratch_storage;

    /// Opens a fresh, uninitialized node with `raft_timeouts`.
    async fn open(raft_timeouts: RaftTimeouts) -> anyhow::Result<EventSorcererNode> {
        EventSorcererNode::new(NodeConfig {
            group_id: GroupId::now_v7(),
            instance_id: NodeId::now_v7(),
            base_url: Node::new(url::Url::parse("http://127.0.0.1:1").expect("valid URL"))
                .expect("valid RAFT URL"),
            storage: scratch_storage(),
            raft_timeouts,
            checkpoints: CheckpointPolicy::default(),
        })
        .await
    }

    /// The error from opening a node with `raft_timeouts`, which must fail.
    async fn open_error(raft_timeouts: RaftTimeouts) -> String {
        match open(raft_timeouts).await {
            Ok(_) => panic!("{raft_timeouts:?} should be refused"),
            Err(err) => format!("{err:#}"),
        }
    }

    /// Each field must reach the matching openraft setting; the default values alone would not
    /// show a mix-up, because every other test uses them.
    #[tokio::test]
    async fn the_timeouts_reach_openraft() {
        let node = open(RaftTimeouts {
            heartbeat_interval_millis: 150,
            election_timeout_min_millis: 700,
            election_timeout_max_millis: 900,
        })
        .await
        .expect("open node");

        let config = node.raft.config();
        assert_eq!(config.heartbeat_interval, 150);
        assert_eq!(config.election_timeout_min, 700);
        assert_eq!(config.election_timeout_max, 900);
    }

    /// The flags and `RaftTimeouts` promise that these values stop startup. openraft's
    /// `validate` makes the ordering check, so this test fails if that call goes away.
    #[tokio::test]
    async fn timeouts_that_are_out_of_order_stop_startup() {
        for raft_timeouts in [
            RaftTimeouts {
                heartbeat_interval_millis: 300,
                ..RaftTimeouts::DEFAULT
            },
            RaftTimeouts {
                election_timeout_min_millis: 600,
                ..RaftTimeouts::DEFAULT
            },
        ] {
            let err = open_error(raft_timeouts).await;
            assert!(err.contains("out of order"), "{raft_timeouts:?}: {err}");
        }
    }

    /// openraft accepts a zero heartbeat, and a node with one would start but never replicate.
    #[tokio::test]
    async fn a_zero_heartbeat_stops_startup() {
        let err = open_error(RaftTimeouts {
            heartbeat_interval_millis: 0,
            ..RaftTimeouts::DEFAULT
        })
        .await;
        assert!(err.contains("above zero"), "{err}");
    }
}
