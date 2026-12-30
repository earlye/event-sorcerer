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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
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
use openraft::LogIdOptionExt;
use openraft::Raft;
use openraft::RaftMetrics;
use openraft::Snapshot;
use openraft::SnapshotPolicy;
use openraft::Vote;
use serde::Serialize;
use tokio::sync::broadcast;

use crate::bundle;
use crate::bundle::validate::check_encoded_size;
use crate::bundle::validate::gate_one;
use crate::bundle::validate::BundleValidator;
use crate::bundle::validate::Rejection;
use crate::bundle::validate::RejectionReport;
use crate::bundle::validate::SubmissionLimits;
use crate::bundle::Bundle;
use crate::group_config;
use crate::group_config::RaftTimeoutsWatch;
use crate::network::NetworkFactory;
use crate::read::LeaderCheck;
use crate::storage;
pub use crate::storage::archive::BadPendingScrubCursor;
pub use crate::storage::archive::PendingScrub;
pub use crate::storage::archive::PendingScrubCursor;
pub use crate::storage::archive::PendingScrubRow;
pub use crate::storage::archive::DEFAULT_PENDING_SCRUB_LENGTH;
use crate::storage::checkpoint::CheckpointData;
use crate::storage::checkpoint::ReceiveError;
use crate::storage::checkpoint::Staged;
use crate::storage::event_store::EventRange;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::OngoingRecalc;
use crate::storage::event_store::Position;
use crate::storage::event_store::Probe;
use crate::storage::projection::ProjectionRow;
use crate::storage::projection::ProjectionWrite;
use crate::storage::registry::TopicEntry;
use crate::storage::CompactError;
use crate::storage::CompactReport;
use crate::storage::ExpiredEvent;
use crate::storage::Link;
use crate::storage::StateMachineStore;
use crate::storage::Storage;
use crate::storage::StoredEvent;
use crate::topic::Consensus;
use crate::topic::ConsensusRequest;
use crate::topic::ProjectionType;
use crate::types::AppRequest;
use crate::types::AppResponse;
use crate::types::GroupId;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// A client's MIME message that [`EventSorcererNode::decode_submission`] has checked and decoded,
/// ready for [`EventSorcererNode::submit_decoded`]. It keeps the message, because the message as
/// sent is what the leader proposes.
pub struct Submission<'a> {
    message: &'a [u8],
    /// The decoded message, which borrows from it. Private, so that the bundle that Gate 1 judged
    /// cannot change before the message is proposed.
    bundle: Bundle<'a>,
}

impl<'a> Submission<'a> {
    /// The decoded message.
    pub fn bundle(&self) -> &Bundle<'a> {
        &self.bundle
    }
}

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

/// The openraft timeouts that a member runs with, as durations.
///
/// The ones in [`NodeConfig`] are the host's, and the group's `raft-timeouts` configuration
/// ([`group_config::RAFT_TIMEOUTS_KEY`]) wins over them when the member starts. Without that key
/// they are per member, and nothing makes the members of a group agree on them. Startup checks
/// only this member's own values, so a leader whose heartbeat is much longer than a follower's
/// election timeouts makes that follower call elections. Give every member the same values.
///
/// openraft also uses `heartbeat_interval` as the time limit for each `append_entries`
/// call, so it sets the largest entry that can replicate. The leader's heartbeat is the one that
/// matters for that.
///
/// [`EventSorcererNode::new`] refuses a zero `heartbeat_interval`, which would leave no
/// time for any `append_entries` call. openraft's `Config::validate` also makes it refuse values
/// where `election_timeout_min` is not above `heartbeat_interval`, or is not below
/// `election_timeout_max`. openraft counts whole milliseconds, so a finer part is dropped.
///
/// Nothing here sets an upper bound. openraft does arithmetic on these values without checking
/// for overflow, so values far beyond any sensible timeout can make it panic; `api`'s CLI and
/// the group configuration refuse anything above [`RaftTimeouts::MAX_TIMEOUT`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftTimeouts {
    pub heartbeat_interval: Duration,
    pub election_timeout_min: Duration,
    pub election_timeout_max: Duration,
}

impl RaftTimeouts {
    /// Twice openraft's defaults (50 / 150 / 300 ms), to leave headroom on a loaded machine.
    /// `api`'s default bundle limit was measured at a 100 ms heartbeat.
    pub const DEFAULT: Self = Self {
        heartbeat_interval: Duration::from_millis(100),
        election_timeout_min: Duration::from_millis(300),
        election_timeout_max: Duration::from_millis(600),
    };

    /// The largest timeout that `api`'s flags and the group configuration accept: one hour.
    pub const MAX_TIMEOUT: Duration = Duration::from_secs(60 * 60);

    /// The heartbeat interval, the election minimum and the election maximum in whole
    /// milliseconds, which is what openraft counts.
    pub(crate) fn millis(self) -> [u64; 3] {
        [
            self.heartbeat_interval,
            self.election_timeout_min,
            self.election_timeout_max,
        ]
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// openraft's config for `timeouts` and `checkpoints`. Refuses timeouts that a member cannot run
/// with.
fn raft_config(timeouts: RaftTimeouts, checkpoints: CheckpointPolicy) -> anyhow::Result<Config> {
    let [heartbeat_interval, election_timeout_min, election_timeout_max] = timeouts.millis();
    // openraft's `validate` accepts a zero heartbeat, so that one is checked here.
    anyhow::ensure!(
        heartbeat_interval > 0,
        "the RAFT heartbeat interval must be above zero"
    );
    let config = Config {
        heartbeat_interval,
        election_timeout_min,
        election_timeout_max,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(checkpoints.every_entries),
        max_in_snapshot_log_to_keep: checkpoints.keep_entries,
        ..Default::default()
    };
    config
        .validate()
        .context("the RAFT timeouts are out of order")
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
    /// What `raft` was built with.
    raft_timeouts: RaftTimeouts,
    state_machine: StateMachineStore,
    /// Gate 1 admission control. Leader-local by design — see [`SubmissionLimits`].
    limits: SubmissionLimits,
    /// Speculative pre-checks run on the leader before anything is proposed. Never
    /// authoritative; Gate 2 re-decides inside `apply()`.
    validators: Vec<Arc<dyn BundleValidator>>,
    cleanup_requests: std::sync::Mutex<CleanupRequests>,
    /// How many [`crate::evict::PurgeManager::run`] loops are running on this node. While none
    /// is, nothing takes the cleanup step here.
    cleanup_loops: AtomicUsize,
    /// For the requests to peers that go outside openraft, which owns the RAFT network's client:
    /// the pushes of bypassed writes, and a follower's question for the leader's read position.
    pub(crate) peer_client: reqwest::Client,
    /// The last leader check that an idle check made, locked while one runs
    /// ([`EventSorcererNode::recheck_read`]).
    pub(crate) leader_check: tokio::sync::Mutex<Option<LeaderCheck>>,
    /// One semaphore per member, holding [`MAX_PUSHES_IN_FLIGHT`] permits, so that a member that
    /// hangs cannot make the leader hold an unbounded number of pushes.
    push_slots: std::sync::Mutex<BTreeMap<NodeId, Arc<tokio::sync::Semaphore>>>,
    /// The task that sweeps the bundle files ([`BUNDLE_SWEEP_EVERY`]); it ends with the node.
    _bundle_sweeper: AbortOnDrop,
}

/// How many pushes of bypassed writes may wait on one member at once. A push beyond this is
/// dropped and logged, as a push that fails is.
const MAX_PUSHES_IN_FLIGHT: usize = 64;

/// How often a node writes the purges that `apply()` recorded into the bundle files and removes
/// the files that nothing needs (`StateMachineStore::sweep_bundle_files`). A purge reaches the
/// files within this long, plus the length of a sweep.
const BUNDLE_SWEEP_EVERY: Duration = Duration::from_secs(5);

/// Aborts its task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Counts one running cleanup loop on a node until it is dropped, which happens when the loop's
/// task ends or is aborted.
pub(crate) struct CleanupLoop<'a>(&'a EventSorcererNode);

impl Drop for CleanupLoop<'_> {
    fn drop(&mut self) {
        self.0.cleanup_loops.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What [`EventSorcererNode::clean_up_evicted_copies`] has asked openraft for that may still be
/// pending.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CleanupRequests {
    /// `None` while no checkpoint request is outstanding. Otherwise the checkpoint openraft held
    /// when the step asked; while openraft still holds that one, the build may still be running.
    snapshot: Option<HeldWhenAsked>,
    /// The log index the step last asked openraft to purge through. While this member's `purged`
    /// is below it, that purge may still be waiting, on a leader, for a replication request that
    /// reads those entries.
    purge: Option<u64>,
}

/// The checkpoint openraft held when [`EventSorcererNode::clean_up_evicted_copies`] asked for a
/// new one: `None` if it held none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HeldWhenAsked(Option<LogId<NodeId>>);

/// One member's progress removing the copies of evicted events that survive the `DELETE`
/// (`docs/adr/0008-chain-purge.md`, Residual copies). Every member reports its own state. It
/// does not say whether a given purge's copies are gone: compare `purged_through` with the log
/// index of that purge's `events.evict_completed` entry.
///
/// Only [`EventSorcererNode::eviction_cleanup`] builds one, so `staging_stale` always agrees with
/// `staged_checkpoint`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EvictionCleanup {
    /// The log index of the latest purge completion that this member has applied, or `None` if
    /// it has applied none. A member that lags the leader reports an older value, so this is not
    /// a target to compare other members against.
    compact_through: Option<u64>,
    /// The last log index this member has purged, or `None` if it has purged nothing.
    purged_through: Option<u64>,
    /// The checkpoint this member has staged, if any.
    staged_checkpoint: Option<StagedCheckpoint>,
    /// A checkpoint is staged that openraft would refuse to install: its `last_log_id` is unknown
    /// or at or before what this member has applied. The next cleanup step discards it.
    staging_stale: bool,
    /// A purge loop is running on this member, so it compacts its log for each purge on its own.
    /// When `false`, only the checkpoint policy compacts it.
    cleanup_enabled: bool,
}

/// The staged checkpoint as `eviction-cleanup` reports it: [`Staged`] without `through`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StagedCheckpoint {
    /// The checkpoint being received.
    id: uuid::Uuid,
    /// How far the checkpoint reaches. `None` when the header had none or the staging is from an
    /// older version; either way it counts as stale.
    last_log_id: Option<LogId<NodeId>>,
}

/// What one cleanup step asks openraft for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CleanupStep {
    /// Ask for nothing: a checkpoint or purge that
    /// [`EventSorcererNode::clean_up_evicted_copies`] asked for may still be pending.
    Wait,
    /// Ask openraft for a checkpoint.
    Snapshot,
    /// Ask openraft to purge the log through this index.
    Purge(u64),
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
    ///
    /// The group's applied `raft-timeouts` configuration, if it has one, wins over
    /// `config.raft_timeouts` (ADR 0036); [`Self::raft_timeouts`] says what the node runs with.
    pub async fn new(config: NodeConfig) -> anyhow::Result<Self> {
        let NodeConfig {
            group_id,
            instance_id: id,
            base_url,
            storage,
            raft_timeouts: host_timeouts,
            checkpoints,
        } = config;

        // The host's timeouts are checked even when a configured value wins over them. Otherwise
        // bad ones would go unnoticed until the key was set back to `null`.
        raft_config(host_timeouts, checkpoints)
            .context("the host's RAFT timeouts (the startup flags in `api`) are invalid")?;

        // Refuses a db that records a different id, or no id at all, so this member reads back
        // its vote, log and membership under the id it was given.
        let (log_store, mut state_machine, freshness) = storage::open(&storage, group_id, id)?;
        tracing::info!(name = %storage.name, ?freshness, "opened group storage");

        // Read once, here: a value applied later takes effect at the next start.
        let configured = state_machine
            .config_value(group_config::RAFT_TIMEOUTS_KEY)
            .await
            .with_context(|| {
                format!(
                    "reading {} of group {group_id}",
                    group_config::RAFT_TIMEOUTS_KEY
                )
            })?;
        let (raft_timeouts, source) =
            match group_config::raft_timeouts(group_id, configured.as_deref()) {
                Some(timeouts) => (timeouts, "group configuration"),
                None => (host_timeouts, "host configuration"),
            };
        tracing::info!(
            group = %group_id,
            source,
            heartbeat_interval = ?raft_timeouts.heartbeat_interval,
            election_timeout_min = ?raft_timeouts.election_timeout_min,
            election_timeout_max = ?raft_timeouts.election_timeout_max,
            "RAFT timeouts"
        );

        let config = Arc::new(raft_config(raft_timeouts, checkpoints)?);

        // Set the watch before cloning `state_machine` below. openraft applies entries through
        // that clone, and only clones made after this call report to the watch.
        state_machine.watch_raft_timeouts(RaftTimeoutsWatch::new(
            group_id,
            raft_timeouts,
            host_timeouts,
            configured,
        ));
        let network = NetworkFactory::new();

        let raft = Raft::new(id, config, network, log_store, state_machine.clone()).await?;

        let sweeper = state_machine.clone();
        let bundle_sweeper = AbortOnDrop(tokio::spawn(async move {
            let mut tick = tokio::time::interval(BUNDLE_SWEEP_EVERY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if let Err(e) = sweeper.sweep_bundle_files().await {
                    tracing::warn!(error = %e, "a sweep of the bundle files failed");
                }
            }
        }));

        Ok(Self {
            group_id,
            id,
            base_url,
            raft,
            raft_timeouts,
            state_machine,
            limits: SubmissionLimits::default(),
            validators: Vec::new(),
            cleanup_requests: std::sync::Mutex::default(),
            cleanup_loops: AtomicUsize::new(0),
            peer_client: reqwest::Client::new(),
            leader_check: tokio::sync::Mutex::default(),
            push_slots: std::sync::Mutex::default(),
            _bundle_sweeper: bundle_sweeper,
        })
    }

    /// The openraft timeouts that this node runs with: the group's configured ones if it had any
    /// when the node started, and otherwise the ones in its [`NodeConfig`].
    pub fn raft_timeouts(&self) -> RaftTimeouts {
        self.raft_timeouts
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

    /// Publishes a bundle supplied as a MIME message — the raw `POST` body, or a WebSocket
    /// frame's payload. Checks it with [`Self::decode_submission`] and proposes it with
    /// [`Self::submit_decoded`].
    ///
    /// Failures are real [`RejectionReport`]s, not look-alike strings, so a transport can
    /// classify them by downcast and answer 400 rather than 500.
    ///
    /// Like [`Self::submit_bundle`], this does not refuse cluster-internal event kinds; its docs
    /// list them.
    pub async fn submit(&self, message: Vec<u8>) -> anyhow::Result<AppResponse> {
        let submission = self.decode_submission(&message)?;
        self.submit_decoded(submission).await
    }

    /// Applies this node's byte and part limits to a client's MIME message, decodes it, and runs
    /// the checks that need the bytes as sent ([`bundle::validate::submission_checks`]).
    ///
    /// This is the first half of [`Self::submit`], for a caller that needs to inspect the
    /// decoded bundle before handing it to [`Self::submit_decoded`] without decoding twice.
    pub fn decode_submission<'a>(
        &self,
        message: &'a [u8],
    ) -> Result<Submission<'a>, RejectionReport> {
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

        let (bundle, spans) = bundle::decode_with_spans(message).map_err(|e| {
            RejectionReport::single(Rejection::submission(format!("malformed bundle: {e}")))
        })?;
        let rejections = bundle::validate::submission_checks(message, &spans);
        if !rejections.is_empty() {
            return Err(RejectionReport::new(rejections));
        }
        Ok(Submission { message, bundle })
    }

    /// Runs Gate 1 on a client's checked submission, stamps it, and proposes it as one RAFT log
    /// entry, unless it is a bypassed write (below).
    ///
    /// The message is not re-encoded. The stamp headers are prepended to the bytes that the
    /// client sent ([`bundle::prepend_headers`]), so the log entry holds those bytes exactly, and
    /// `apply()` stores them in `es_bundles`. Decoding the stamped message gives the bundle that
    /// Gate 1 judged, plus the stamps on its outer headers: prepending adds header lines to the
    /// outer block and changes nothing after it. An unwrapped single event has only one header
    /// block, so the stamps join the event's own lines there, and `decode` sorts them back to the
    /// outer headers. [`Self::decode_submission`]'s checks are what make the client's bytes safe
    /// to keep as they are.
    ///
    /// See [`Self::submit_bundle`] for why Gate 1 runs before the stamps are added, and for the
    /// event kinds that neither path refuses.
    ///
    /// A bundle whose parts all bypass consensus is a bypassed write and is not proposed; see
    /// [`Self::submit_bypassed`] and [`Self::check_bypass`]. A part bypasses when its type has
    /// `consensus: bypass`, or when its type has `consensus: optional` and the part carries
    /// `es-consensus: bypass`. A bundle that mixes such parts with any other part is refused with
    /// a [`RejectionReport`] that names each bypass part, whatever its `es-atomic`. Each type's
    /// setting is read from the registry that the leader has applied when the bundle arrives, so
    /// a write to a type that a `topic.created` in the same bundle declares goes through the log,
    /// and is refused if it carries `es-consensus`.
    pub async fn submit_decoded(&self, submission: Submission<'_>) -> anyhow::Result<AppResponse> {
        let Submission { message, bundle } = submission;
        self.gate_one(&bundle)?;
        if self.check_bypass(&bundle).await? {
            return self.submit_bypassed(bundle, message.len()).await;
        }
        let stamps = self.stamps().await?;
        self.propose(bundle::prepend_headers(&stamps, message))
            .await
    }

    /// Returns whether `bundle` is a bypassed write: whether every part is a projection write
    /// that bypasses consensus. A part bypasses when the applied registry lists its type with
    /// `consensus: bypass`, or with `consensus: optional` and the part carries
    /// `es-consensus: bypass` (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`).
    ///
    /// Refused with a [`RejectionReport`]:
    ///
    /// - a part whose `es-consensus` value is neither `bypass` nor `required` (Gate 1 refuses
    ///   this first);
    /// - a part that carries `es-consensus` when its type is not `optional` in the applied
    ///   registry, whatever the header's value. This includes a plain topic, and a type that the
    ///   applied registry does not list, such as one declared in the same bundle;
    /// - a bundle in which only some parts bypass, whatever its `es-atomic`. The report names
    ///   each part that bypasses.
    ///
    /// Only the leader refuses, because a follower's registry may be behind the leader's. A
    /// follower answers openraft's `ForwardToLeader` instead, as it does for any write.
    async fn check_bypass(&self, bundle: &Bundle<'_>) -> anyhow::Result<bool> {
        let mut types: BTreeMap<&str, Option<Consensus>> = BTreeMap::new();
        let mut bypassed = Vec::new();
        let mut refused = Vec::new();
        for (index, part) in bundle.parts.iter().enumerate() {
            if !part
                .headers
                .get(bundle::ES_EVENT_KIND)
                .is_some_and(crate::topic::is_projection_entry)
            {
                continue;
            }
            let topic = part.headers.get(bundle::ES_TOPIC).unwrap_or_default();
            let consensus = match types.get(topic) {
                Some(consensus) => *consensus,
                None => {
                    // A plain topic is listed with consensus `required`, but it is not a
                    // projection type, so it is treated as an unlisted one.
                    let consensus = self
                        .lookup_topic(topic)
                        .await?
                        .filter(|entry| entry.projection_type.is_some())
                        .map(|entry| entry.consensus);
                    types.insert(topic, consensus);
                    consensus
                }
            };
            let requested = match crate::topic::consensus_request(&part.headers) {
                Ok(requested) => requested,
                Err(e) => {
                    refused.push(Rejection::part(index, e));
                    continue;
                }
            };
            let bypass = match (consensus, requested) {
                (Some(Consensus::Optional), _) => requested == Some(ConsensusRequest::Bypass),
                (Some(Consensus::Bypass), None) => true,
                (Some(Consensus::Required), None) | (None, None) => false,
                (Some(Consensus::Required | Consensus::Bypass) | None, Some(_)) => {
                    let why = match consensus {
                        Some(consensus) => format!("has consensus {:?}", consensus.as_str()),
                        None => "is not a projection type in the registry that this member has \
                                 applied; a type declared in the same bundle is not applied yet"
                            .to_string(),
                    };
                    refused.push(Rejection::part(
                        index,
                        format!(
                            "{} is accepted only on a write to a projection type with consensus \
                             \"optional\", and {topic:?} {why}",
                            bundle::ES_CONSENSUS
                        ),
                    ));
                    continue;
                }
            };
            if bypass {
                bypassed.push((index, topic, requested));
            }
        }
        if bypassed.is_empty() && refused.is_empty() {
            return Ok(false);
        }
        if bypassed.len() == bundle.parts.len() {
            return Ok(true);
        }
        // Only the leader refuses, because a follower's registry may be behind the leader's.
        self.require_leader()?;
        if !refused.is_empty() {
            return Err(RejectionReport::new(refused).into());
        }
        let rejections = bypassed
            .into_iter()
            .map(|(index, topic, requested)| {
                // A part of a `bypass` type that carries a request is refused above, so a
                // bypassing part with a request bypasses because it asks.
                let why = if requested.is_some() {
                    format!(
                        "this write asks for {}: {}",
                        bundle::ES_CONSENSUS,
                        bundle::ES_CONSENSUS_BYPASS
                    )
                } else {
                    format!("projection type {topic:?} has consensus \"bypass\"")
                };
                Rejection::part(
                    index,
                    format!(
                        "{why}, so it cannot share a bundle with parts that go through consensus"
                    ),
                )
            })
            .collect();
        Err(RejectionReport::new(rejections).into())
    }

    /// Stores a bypassed write on this member, which must be the leader, outside the log
    /// (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`). Refuses with
    /// openraft's own `ForwardToLeader`, as a proposal on a follower is refused, when this node is
    /// not the leader.
    ///
    /// The bundle is stamped as a proposal is ([`Self::stamps`]) and stored in one local
    /// transaction, following `es-atomic`. Each part's row or tombstone carries
    /// `es-consensus: bypass`, and each write that wins the ordering guard is announced on the
    /// projection feed once the transaction commits. The rows that changed are then pushed to
    /// every other member, on a best-effort basis, without waiting for the pushes.
    ///
    /// The byte limit applies as it does to a proposal: to `message_len`, the length of the
    /// client's message, plus the stamp headers that a proposal would prepend.
    async fn submit_bypassed(
        &self,
        mut bundle: Bundle<'_>,
        message_len: usize,
    ) -> anyhow::Result<AppResponse> {
        self.require_leader()?;
        let stamps = self.stamps().await?;
        let stamped_len = bundle::prepend_headers(&stamps, &[]).len() + message_len;
        if let Some(rejection) = check_encoded_size(stamped_len, &self.limits) {
            return Err(RejectionReport::single(rejection).into());
        }
        for (name, value) in stamps.iter() {
            bundle.headers.set(name.to_string(), value.to_string());
        }
        let (response, rows) = self.state_machine.store_bypassed(bundle).await?;
        if !rows.is_empty() {
            self.push_bypassed(rows);
        }
        Ok(response)
    }

    /// Pushes `rows`, which a bypassed write stored here, to every other member of the current
    /// membership, voters and learners, each on a task of its own. A push that fails, or that
    /// finds [`MAX_PUSHES_IN_FLIGHT`] pushes already waiting on its member, is logged and not
    /// retried. That member then lacks the rows until it next installs a checkpoint, which
    /// happens only when the leader has already discarded log entries that the member still
    /// needs.
    fn push_bypassed(&self, rows: Vec<(ProjectionType, ProjectionRow)>) {
        let row_count = rows.len();
        let types = rows
            .iter()
            .map(|(ty, _)| ty.name())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(",");
        let body = match crate::network::frame::encode_bypassed(rows) {
            Ok(body) => Bytes::from(body),
            Err(e) => {
                tracing::error!(
                    group = %self.group_id,
                    rows = row_count,
                    types,
                    error = %e,
                    "failed to encode a push of a bypassed write"
                );
                return;
            }
        };
        let metrics = self.metrics();
        for (&target, node) in metrics.membership_config.membership().nodes() {
            if target == self.id {
                continue;
            }
            let slots = self
                .push_slots
                .lock()
                .expect("push slots lock")
                .entry(target)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_PUSHES_IN_FLIGHT)))
                .clone();
            let Ok(permit) = slots.try_acquire_owned() else {
                tracing::warn!(
                    group = %self.group_id,
                    member = %target,
                    rows = row_count,
                    types,
                    "a bypassed write was not pushed, because {MAX_PUSHES_IN_FLIGHT} pushes are \
                     already waiting on the member; it lacks the rows until it installs a checkpoint"
                );
                continue;
            };
            let client = self.peer_client.clone();
            let node = node.clone();
            let body = body.clone();
            let group = self.group_id;
            let types = types.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(e) = crate::network::push_bypassed(&client, target, &node, body).await {
                    tracing::warn!(
                        %group,
                        member = %target,
                        rows = row_count,
                        types,
                        error = %e,
                        "a bypassed write did not reach a member; it lacks the rows until it \
                         installs a checkpoint"
                    );
                }
            });
        }
    }

    /// Stores the rows of a bypassed write that the leader pushed; see the `bypassed` peer route
    /// (`crate::routes`). The error is a refusal reason: a row's type has no table here yet.
    pub(crate) async fn store_pushed(
        &self,
        rows: Vec<(ProjectionType, ProjectionRow)>,
    ) -> anyhow::Result<Result<(), String>> {
        self.state_machine.store_pushed(rows).await
    }

    /// Runs Gate 1, stamps the bundle, and proposes it as one RAFT log entry.
    ///
    /// This is the path for bundles that the cluster builds itself (TTL and evict chunks,
    /// bootstrap bundles): they have no client bytes to keep, so the bundle is encoded. A
    /// client's message goes through [`Self::submit_decoded`] instead.
    ///
    /// Ordering matters and is not incidental:
    ///
    /// 1. **Gate 1 first**, against exactly what the caller sent — so a caller-supplied
    ///    `es-ingested-at` is reported rather than silently overwritten.
    /// 2. **Then stamp.** `es-ingested-at` is one leader clock reading carried inside the
    ///    entry, never `now()` re-read in `apply()`; replicas reading their own clocks would
    ///    compute different `delete_after` values and diverge.
    /// 3. **Then encode, once**, and check the byte limit against that — the entry actually
    ///    replicated, which is the thing worth bounding.
    ///
    /// Gate 1 judged the bundle before it was encoded, and every member applies the encoded
    /// form, so the two must hold the same parts. The invariant that makes that sound is
    /// `decode(encode(b)).parts == b.parts`, with outer headers preserved except for
    /// `Content-Type`, which [`bundle::encode`] owns — see its docs, and the codec's round-trip
    /// tests.
    ///
    /// Neither this nor [`Self::submit`] refuses cluster-internal event kinds:
    /// `events.ttl_chunk`, `projection-entry.ttl_chunk`, `events.evict_chunk`,
    /// `events.evict_progress`, `events.evict_completed`, `topic.ttl_recalc_chunk` and
    /// `topic.ttl_recalc_completed`. Only the cluster itself should produce these. A bundle
    /// carrying one from a client has the same effect as one the cluster proposed, so it can evict
    /// data early, advance a recorded TTL recalculation, or fake a purge's or a recalculation's
    /// record. A `topic.ttl_recalc_chunk` names a recalculation and carries no values, so it
    /// cannot set any `delete_after` that the recalculation would not set. A caller that passes
    /// untrusted input must filter them out first, for example with the `api` crate's
    /// event-kind allow-list layer. See `docs/adr/0009-publish-checks-are-optional-middleware.md`.
    /// `events.evict_immediately` is not on this list: clients may publish it, and the SDK does
    /// not check roles.
    ///
    /// This path always proposes, so it never makes a bypassed write. It refuses a projection
    /// write that carries `es-consensus`, whatever the write's type, rather than log the write and
    /// drop the header: on a `required` or `bypass` type the header is refused anyway, and on an
    /// `optional` type a write that asks for `bypass` would not get it.
    pub async fn submit_bundle(&self, mut bundle: Bundle<'_>) -> anyhow::Result<AppResponse> {
        self.gate_one(&bundle)?;
        let refused: Vec<Rejection> = bundle
            .parts
            .iter()
            .enumerate()
            // Gate 1 has refused `es-consensus` everywhere but on a projection write.
            .filter(|(_, part)| part.headers.contains(bundle::ES_CONSENSUS))
            .map(|(index, _)| {
                Rejection::part(
                    index,
                    format!(
                        "{} is not accepted here: this path always proposes, so it cannot make a \
                         bypassed write. Remove the header, or send the write through the \
                         publish route to a type that is already applied with consensus \
                         \"optional\"",
                        bundle::ES_CONSENSUS
                    ),
                )
            })
            .collect();
        if !refused.is_empty() {
            return Err(RejectionReport::new(refused).into());
        }
        for (name, value) in self.stamps().await?.iter() {
            bundle.headers.set(name.to_string(), value.to_string());
        }
        self.propose(bundle::encode(&bundle)).await
    }

    fn gate_one(&self, bundle: &Bundle) -> Result<(), RejectionReport> {
        let validators: Vec<&dyn BundleValidator> =
            self.validators.iter().map(AsRef::as_ref).collect();
        gate_one(bundle, &self.limits, &validators)
    }

    /// The leader's stamp headers: `es-ingested-at` and `es-governing-ttl`. A group with no
    /// ceiling stamps the text `null`, because a missing `es-governing-ttl` is an error at Gate 2.
    async fn stamps(&self) -> anyhow::Result<bundle::Headers<'static>> {
        let mut stamps = bundle::Headers::new();
        stamps.push(bundle::ES_INGESTED_AT, now_millis().to_string());
        stamps.push(
            bundle::ES_GOVERNING_TTL,
            bundle::duration::format_nullable(self.governing_ttl().await?),
        );
        Ok(stamps)
    }

    /// Checks the byte limit against the stamped message, the entry actually replicated, and
    /// proposes it.
    async fn propose(&self, message: Vec<u8>) -> anyhow::Result<AppResponse> {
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

    /// The group's governing TTL ceiling, `None` meaning unlimited, read from the group
    /// configuration this member has applied (`group_config::GOVERNING_TTL_KEY`).
    ///
    /// Stamped into every bundle this node proposes rather than consulted at apply time, so that
    /// `apply()` clamps against one value on every member. The read may be stale, which is
    /// harmless: whatever the leader stamps is authoritative for that entry.
    pub async fn governing_ttl(&self) -> anyhow::Result<Option<std::time::Duration>> {
        let value = self
            .state_machine
            .config_value(group_config::GOVERNING_TTL_KEY)
            .await?;
        Ok(group_config::governing_ttl(value.as_deref()))
    }

    /// The group configuration this member has applied: every key set by a `group.configured`
    /// event, and `group_config::BOOTSTRAPPED_KEY` once the group has applied its first
    /// application entry. A local read, so a lagging follower may not have the latest value.
    pub async fn group_config(&self) -> anyhow::Result<BTreeMap<String, String>> {
        self.state_machine.read_config().await
    }

    /// `topic`'s registry entry: whether it is a projection type, its table, and its TTL. `None`
    /// when the group has no registry or the registry has no row for `topic`. A local read, so a
    /// lagging follower may not have the latest entry.
    pub async fn lookup_topic(&self, topic: &str) -> anyhow::Result<Option<TopicEntry>> {
        self.state_machine.lookup_topic(topic).await
    }

    /// `topic`'s projection type, or `None` when the registry does not list it as one. A local
    /// read, like [`Self::lookup_topic`].
    pub async fn projection_type_of(&self, topic: &str) -> anyhow::Result<Option<ProjectionType>> {
        Ok(self
            .lookup_topic(topic)
            .await?
            .and_then(|entry| entry.projection_type))
    }

    /// Every projection type that the topic registry lists, the registry itself included, and
    /// `es.consumers` once an ack has created its table. A local read.
    pub async fn projection_types(&self) -> anyhow::Result<Vec<ProjectionType>> {
        self.state_machine.projection_types().await
    }

    /// Row `id` of `projection_type`, if this member has it stored and it is not a tombstone. A
    /// local read, like [`Self::read_event`].
    pub async fn read_projection_row(
        &self,
        projection_type: &ProjectionType,
        id: &str,
    ) -> anyhow::Result<Option<ProjectionRow>> {
        self.state_machine
            .read_projection_row(projection_type, id)
            .await
    }

    /// At most `limit` rows of `projection_type` with an id after `after`, in id order, leaving
    /// out tombstones. A local read, like [`Self::read_event`].
    pub async fn read_projection_page(
        &self,
        projection_type: &ProjectionType,
        after: Option<&str>,
        limit: u64,
    ) -> anyhow::Result<Vec<ProjectionRow>> {
        self.state_machine
            .read_projection_page(projection_type, after, limit)
            .await
    }

    /// A receiver of the projection writes that this member applies from now on, each sent once
    /// the entry that made it has committed. A receiver that falls more than
    /// [`crate::storage::PROJECTION_FEED_CAPACITY`] writes behind is told that it lagged.
    pub fn projection_writes(&self) -> broadcast::Receiver<Arc<ProjectionWrite>> {
        self.state_machine.projection_writes()
    }

    /// A receiver of the batches of events that this member expires from now on, each sent once
    /// the TTL chunk that expired them has committed. A member that installs a checkpoint sends
    /// nothing for the chunks that it skips.
    pub fn event_expiries(&self) -> broadcast::Receiver<Arc<[ExpiredEvent]>> {
        self.state_machine.event_expiries()
    }

    /// Pack the surviving bytes of the bundle and pack files `files` into one new pack file,
    /// and remove them ([`crate::storage::pack::compact`]). This changes where this member keeps
    /// its bytes and nothing that is replicated, so it works on any member and reaches no other.
    pub async fn compact(&self, files: &[String]) -> Result<CompactReport, CompactError> {
        self.state_machine.compact(files).await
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

    /// The position of the first event that this member has stored with an `es-ingested-at` at
    /// or after `ingested_at`, in milliseconds since the epoch, in `topic` or in every topic.
    /// It searches at least up to log index `through`, a page at a time, so its cost grows with
    /// the number of events before the one that it finds. When `through` is `None`, it searches
    /// only the first page.
    pub async fn first_ingested_at_or_after(
        &self,
        topic: Option<&str>,
        ingested_at: i64,
        through: Option<u64>,
    ) -> anyhow::Result<Option<Position>> {
        self.state_machine
            .first_ingested_at_or_after(topic, ingested_at, through)
            .await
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

    /// Every ongoing TTL recalculation this member has recorded, in log order.
    pub async fn ongoing_ttl_recalcs(&self) -> anyhow::Result<Vec<OngoingRecalc>> {
        self.state_machine.read_recalcs().await
    }

    /// The TTL loop's read: the oldest ongoing TTL recalculation, if any. Advisory, like
    /// [`Self::probe`].
    pub async fn first_ttl_recalc(&self) -> anyhow::Result<Option<OngoingRecalc>> {
        self.state_machine.first_recalc().await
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

    /// The leader and the voting members that this member currently knows, for a client that
    /// wants to find the leader, or to try another voter when the leader is gone.
    pub fn topology(&self) -> GroupTopology {
        GroupTopology::from_metrics(&self.metrics())
    }

    /// This member's progress removing the copies of evicted events that survive the `DELETE`:
    /// what `GET /cluster/{group}/eviction-cleanup` reports.
    pub async fn eviction_cleanup(&self) -> anyhow::Result<EvictionCleanup> {
        let residue = self.state_machine.residue().await?;
        Ok(EvictionCleanup {
            compact_through: residue.compact_through,
            purged_through: self.metrics().purged.index(),
            staged_checkpoint: residue.staged.map(|staged| StagedCheckpoint {
                id: staged.id,
                last_log_id: staged.last_log_id,
            }),
            staging_stale: residue.staging_is_stale(),
            cleanup_enabled: self.cleanup_loops.load(Ordering::Relaxed) > 0,
        })
    }

    /// The purge scrubs that this member has not yet done, as recorded in `es_pending_scrub`.
    /// `GET /cluster/{group}/pending-scrub` reports the same thing. Totals cover the whole table.
    /// The page holds at most `length` rows (by default [`DEFAULT_PENDING_SCRUB_LENGTH`]) after
    /// `after`, oldest log index first; [`PendingScrub::next`] is the `after` of the following
    /// page. The table is member-local, so each member answers for itself. It does not scrub or
    /// delete anything.
    pub async fn pending_scrub(
        &self,
        after: Option<PendingScrubCursor>,
        length: Option<u64>,
    ) -> anyhow::Result<PendingScrub> {
        self.state_machine.pending_scrub(after, length).await
    }

    /// Marks a cleanup loop as running on this node until the returned guard is dropped.
    pub(crate) fn cleanup_loop(&self) -> CleanupLoop<'_> {
        self.cleanup_loops.fetch_add(1, Ordering::Relaxed);
        CleanupLoop(self)
    }

    /// One step toward removing this member's copies of evicted events: discard stale checkpoint
    /// staging, then compact the log through the entry that completed the latest chain purge.
    /// The purge loop calls this on every member, the followers included, on every tick
    /// (`docs/adr/0008-chain-purge.md`, Residual copies).
    ///
    /// Each call asks openraft for at most one thing, and repeating it is harmless:
    ///
    /// - while no checkpoint covers the target, a checkpoint. openraft drops the request while a
    ///   build is running, so a later call asks again once openraft's checkpoint has changed from
    ///   the one it held when this method last asked;
    /// - once one does, a purge through the target. A later call asks again until `purged`
    ///   reaches the target, because a policy build can lower a purge that is still waiting (see
    ///   the race below).
    ///
    /// A manual purge and a checkpoint build must not overlap. On a leader, a build that finishes
    /// while a manual purge waits for replication can lower the purge's target, which fails a
    /// `debug_assert` in openraft (`openraft@0.9.24:src/engine/handler/log_handler/mod.rs:66`).
    /// So this never asks for a checkpoint while a purge it asked for has not landed, and never
    /// asks for the purge while a build may be running. openraft does not report whether a build
    /// is running, so this infers it:
    ///
    /// - a build that this method asked for may be running until openraft's checkpoint changes
    ///   from the one it held when asked;
    /// - a build that the checkpoint policy started may be running while the policy's own
    ///   condition holds, read from openraft's state: `committed` at least `every_entries` past
    ///   the checkpoint. On a leader that condition stays true for as long as such a build runs.
    ///   When it holds, this asks for a checkpoint instead of the purge. The new checkpoint makes
    ///   the condition false, even on a group where nothing else commits.
    ///
    /// A policy build can still start between that read and the purge; see "A narrow race with
    /// the checkpoint policy" in the ADR.
    pub async fn clean_up_evicted_copies(&self) -> anyhow::Result<()> {
        if let Some(staged) = self
            .state_machine
            .discard_stale_checkpoint()
            .await
            .context("discarding stale checkpoint staging")?
        {
            tracing::info!(
                group = %self.group_id,
                checkpoint = %staged.id,
                last_log_id = ?staged.last_log_id,
                "discarded a stale staged checkpoint"
            );
        }
        let Some(target) = self
            .state_machine
            .residue()
            .await
            .context("reading the compaction target")?
            .compact_through
        else {
            return Ok(());
        };
        let purged = self.metrics().purged.index();
        if purged >= Some(target) {
            return Ok(());
        }

        let (committed, snapshot) = self
            .raft
            .with_raft_state(|state| (state.committed, state.snapshot_meta.last_log_id))
            .await
            .context("reading openraft's state")?;
        let step = {
            let mut requests = self
                .cleanup_requests
                .lock()
                .expect("a cleanup step panicked");
            let (step, next) = next_cleanup_step(
                *requests,
                &self.raft.config().snapshot_policy,
                OpenraftState {
                    committed,
                    snapshot,
                    purged,
                },
                target,
            );
            *requests = next;
            step
        };
        match step {
            CleanupStep::Wait => {}
            CleanupStep::Snapshot => self
                .raft
                .trigger()
                .snapshot()
                .await
                .context("asking openraft for a checkpoint")?,
            CleanupStep::Purge(through) => self
                .raft
                .trigger()
                .purge_log(through)
                .await
                .context("asking openraft to purge the log")?,
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.raft.shutdown().await?;
        Ok(())
    }
}

/// Whether a checkpoint build that `policy` started may be running: the policy's own condition,
/// `committed` at least `every_entries` past the checkpoint openraft holds. Unlike openraft's
/// check, this also requires `committed` past the checkpoint. That changes nothing when
/// `every_entries` is at least 1; when it is 0, openraft's check is always true, and without the
/// clause the step would never purge.
fn policy_build_may_run(
    policy: &SnapshotPolicy,
    committed: Option<LogId<NodeId>>,
    snapshot: Option<LogId<NodeId>>,
) -> bool {
    match policy {
        SnapshotPolicy::LogsSinceLast(every) => {
            committed > snapshot
                && committed.next_index() >= snapshot.next_index().saturating_add(*every)
        }
        SnapshotPolicy::Never => false,
    }
}

/// What a cleanup step reads from openraft.
#[derive(Clone, Copy, Debug)]
struct OpenraftState {
    /// openraft's committed log id.
    committed: Option<LogId<NodeId>>,
    /// The `last_log_id` of the checkpoint openraft holds.
    snapshot: Option<LogId<NodeId>>,
    /// The last log index this member has purged.
    purged: Option<u64>,
}

/// The step [`EventSorcererNode::clean_up_evicted_copies`] takes toward purging through `target`,
/// given what it has asked for before (`requests`) and openraft's state, and the requests to
/// remember afterwards. Never a purge while a checkpoint build may be running, and never a
/// checkpoint while a purge it asked for has not landed.
fn next_cleanup_step(
    requests: CleanupRequests,
    policy: &SnapshotPolicy,
    state: OpenraftState,
    target: u64,
) -> (CleanupStep, CleanupRequests) {
    let held = HeldWhenAsked(state.snapshot);
    if requests.snapshot == Some(held) {
        return (CleanupStep::Wait, requests);
    }
    let build_may_run = policy_build_may_run(policy, state.committed, state.snapshot);
    let can_purge_through = |index: u64| !build_may_run && state.snapshot.index() >= Some(index);
    let purge = |through| {
        let next = CleanupRequests {
            snapshot: None,
            purge: Some(through),
        };
        (CleanupStep::Purge(through), next)
    };
    if can_purge_through(target) {
        return purge(target);
    }
    // A purge this step asked for has not landed, so a checkpoint now could lower it. Ask for that
    // purge again instead: if a policy build already lowered it, this restores it.
    if let Some(pending) = requests.purge.filter(|&index| state.purged < Some(index)) {
        return if can_purge_through(pending) {
            purge(pending)
        } else {
            (CleanupStep::Wait, requests)
        };
    }
    let next = CleanupRequests {
        snapshot: Some(held),
        ..requests
    };
    (CleanupStep::Snapshot, next)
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

/// Who leads a group and who can vote in it, as one member sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupTopology {
    /// The leader, or `None` while there is none (an election) or its address is not known.
    pub leader: Option<Node>,
    /// Every voting member, in id order. During a joint-consensus change this is the union of
    /// the voters of both configs. Learners are left out, and so is a voter whose address is not
    /// known. The leader is in the list when its address is known.
    pub voters: Vec<Node>,
}

impl GroupTopology {
    fn from_metrics(metrics: &RaftMetrics<NodeId, Node>) -> Self {
        let membership = metrics.membership_config.membership();
        Self {
            leader: leader_node(metrics),
            voters: membership
                .voter_ids()
                .filter_map(|id| membership.get_node(&id).cloned())
                .collect(),
        }
    }
}

fn leader_node(metrics: &RaftMetrics<NodeId, Node>) -> Option<Node> {
    metrics.current_leader.and_then(|leader| {
        metrics
            .membership_config
            .membership()
            .get_node(&leader)
            .cloned()
    })
}

/// openraft's own refusal for a membership change on a node that is not the leader, naming the
/// leader that `metrics` knows, if any.
fn forward_to_leader(
    metrics: &RaftMetrics<NodeId, Node>,
) -> RaftError<NodeId, ClientWriteError<NodeId, Node>> {
    let leader_node = leader_node(metrics);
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

    /// The policy's condition holds once `committed` is `every_entries` entries past the
    /// checkpoint, counting from the first entry when there is no checkpoint yet.
    #[test]
    fn a_policy_build_may_run_once_committed_is_every_entries_past_the_checkpoint() {
        let every = SnapshotPolicy::LogsSinceLast(5);

        assert!(policy_build_may_run(&every, log_id(15), log_id(10)));
        assert!(!policy_build_may_run(&every, log_id(14), log_id(10)));
        assert!(policy_build_may_run(&every, log_id(4), None));
        assert!(!policy_build_may_run(&every, log_id(3), None));
        assert!(!policy_build_may_run(&every, None, None));
        assert!(!policy_build_may_run(&every, log_id(10), log_id(10)));
        assert!(
            !policy_build_may_run(&SnapshotPolicy::LogsSinceLast(0), log_id(10), log_id(10)),
            "with every_entries 0, a checkpoint at committed still lets the step purge"
        );
        assert!(!policy_build_may_run(
            &SnapshotPolicy::Never,
            log_id(100),
            None
        ));
    }

    fn log_id(index: u64) -> Option<LogId<NodeId>> {
        Some(LogId::new(
            openraft::CommittedLeaderId::new(1, NodeId::nil()),
            index,
        ))
    }

    /// A cleanup step asks for a checkpoint while none covers the target or a policy build may be
    /// running, waits while the checkpoint or purge it asked for is still pending, and purges
    /// otherwise. The requests it returns are what the next step is given.
    #[test]
    fn a_cleanup_step_never_overlaps_a_purge_and_a_checkpoint_build() {
        let every = SnapshotPolicy::LogsSinceLast(5);
        let step = |requests, committed, snapshot, purged, target| {
            next_cleanup_step(
                requests,
                &every,
                OpenraftState {
                    committed: log_id(committed),
                    snapshot,
                    purged,
                },
                target,
            )
        };
        let none = CleanupRequests::default();

        let (first, asked) = step(none, 12, log_id(8), None, 10);
        assert_eq!(first, CleanupStep::Snapshot);
        assert_eq!(
            step(asked, 12, log_id(8), None, 10),
            (CleanupStep::Wait, asked),
            "the checkpoint asked for has not appeared yet"
        );
        let asked_with_none_held = step(none, 12, None, None, 10).1;
        assert_eq!(
            step(asked_with_none_held, 12, None, None, 10).0,
            CleanupStep::Wait
        );
        assert_eq!(
            step(none, 17, log_id(12), None, 10).0,
            CleanupStep::Snapshot,
            "a policy build may be running"
        );

        let (purge, purging) = step(asked, 16, log_id(12), None, 10);
        assert_eq!(
            purge,
            CleanupStep::Purge(10),
            "the checkpoint asked for has appeared"
        );
        assert_eq!(purging.purge, Some(10));

        // A later purge completes at 20 while the purge through 10 has not landed: it may still
        // wait for replication, or a policy build may have lowered it. A checkpoint now could
        // lower it, so the step asks for that purge again, which restores it if it was lowered.
        assert_eq!(
            step(purging, 21, log_id(18), Some(5), 20),
            (CleanupStep::Purge(10), purging),
        );
        assert_eq!(
            step(purging, 24, log_id(18), Some(5), 20).0,
            CleanupStep::Wait,
            "a policy build may be running"
        );
        assert_eq!(
            step(purging, 21, log_id(18), Some(10), 20).0,
            CleanupStep::Snapshot,
            "the purge through 10 has landed"
        );
    }

    /// Bootstraps `node` as a group of one and waits until it leads.
    async fn lead_alone(node: &EventSorcererNode) {
        node.bootstrap(BTreeMap::from([node.self_as_member()]))
            .await
            .expect("bootstrap");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while node.metrics().current_leader.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("single member did not become leader");
    }

    /// A `topic.created` part for projection type `name`, with `consensus: bypass` when
    /// `bypass`.
    fn declared(group: GroupId, name: &str, bypass: bool) -> bundle::Part<'static> {
        declared_with(group, name, bypass.then_some(Consensus::Bypass))
    }

    /// A `topic.created` part for projection type `name`, with `consensus` when one is given.
    fn declared_with(
        group: GroupId,
        name: &str,
        consensus: Option<Consensus>,
    ) -> bundle::Part<'static> {
        let mut body = serde_json::json!({
            "name": name,
            "asProjection": true,
            "ttl": null,
            "tombstoneTtl": null,
        });
        if let Some(consensus) = consensus {
            body["consensus"] = consensus.as_str().into();
        }
        let mut headers = bundle::Headers::new();
        headers.push(bundle::ES_EVENT_KIND, crate::topic::TOPIC_CREATED);
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, group.to_string());
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::CONTENT_TYPE, "application/json");
        bundle::Part::new(headers, body.to_string().into_bytes())
    }

    /// A `projection-entry.upserted` of entity `id` of `widgets`.
    fn widget(id: &str, body: Vec<u8>) -> bundle::Part<'static> {
        upsert("widgets", id, body)
    }

    /// A `projection-entry.upserted` of entity `id` of projection type `topic`.
    fn upsert(topic: &str, id: &str, body: Vec<u8>) -> bundle::Part<'static> {
        let mut headers = bundle::Headers::new();
        headers.push(
            bundle::ES_EVENT_KIND,
            crate::topic::PROJECTION_ENTRY_UPSERTED,
        );
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, topic.to_string());
        headers.push(bundle::ES_SOURCE_INDEX, "1");
        headers.push(bundle::CONTENT_TYPE, "text/plain");
        bundle::Part::new(headers, body)
    }

    /// An upsert to projection type `topic` of a new entity, carrying `es-consensus: {request}`
    /// when a request is given.
    fn requesting(topic: &str, request: Option<&str>) -> bundle::Part<'static> {
        let mut part = upsert(topic, &uuid::Uuid::now_v7().to_string(), b"x".to_vec());
        if let Some(request) = request {
            part.headers.push(bundle::ES_CONSENSUS, request.to_string());
        }
        part
    }

    /// Bootstraps `node` alone, then declares the registry, three projection types (`widgets`
    /// with `consensus: optional`, `sprockets` with `bypass`, and `cogs` with the default,
    /// `required`) and `orders`, a plain topic.
    async fn lead_with_each_consensus(node: &EventSorcererNode) {
        lead_alone(node).await;
        let mut orders = declared_with(node.group_id, "orders", None);
        orders.body = serde_json::json!({
            "name": "orders",
            "ttl": null,
            "tombstoneTtl": null,
        })
        .to_string()
        .into_bytes()
        .into();
        node.submit(message(vec![
            declared(node.group_id, crate::topic::REGISTRY_TYPE, false),
            declared_with(node.group_id, "widgets", Some(Consensus::Optional)),
            declared_with(node.group_id, "sprockets", Some(Consensus::Bypass)),
            declared_with(node.group_id, "cogs", None),
            orders,
        ]))
        .await
        .expect("declare");
    }

    /// Whether [`EventSorcererNode::check_bypass`] finds `parts` to be a bypassed write. Panics
    /// when it refuses them.
    async fn bypasses(node: &EventSorcererNode, parts: Vec<bundle::Part<'static>>) -> bool {
        node.check_bypass(&Bundle {
            headers: bundle::Headers::new(),
            parts,
        })
        .await
        .expect("not refused")
    }

    /// The reasons that [`EventSorcererNode::check_bypass`] gave for refusing `parts`, with the
    /// index of the part that each names.
    async fn bypass_refusals(
        node: &EventSorcererNode,
        parts: Vec<bundle::Part<'static>>,
    ) -> Vec<(usize, String)> {
        let bundle = Bundle {
            headers: bundle::Headers::new(),
            parts,
        };
        part_refusals(&node.check_bypass(&bundle).await.expect_err("should refuse"))
    }

    /// The reasons in `error`, a [`RejectionReport`] of part-scoped rejections, with the index of
    /// the part that each names.
    fn part_refusals(error: &anyhow::Error) -> Vec<(usize, String)> {
        let report = error
            .downcast_ref::<RejectionReport>()
            .expect("a rejection");
        report
            .rejections()
            .iter()
            .map(|rejection| match rejection.scope {
                bundle::validate::VerdictScope::Part(index) => (index, rejection.reason.clone()),
                ref other => panic!("not part-scoped: {other:?}"),
            })
            .collect()
    }

    /// Under `consensus: optional`, each part chooses its path with `es-consensus`: `bypass`
    /// bypasses, and `required`, like no header, goes through consensus. `required` and `bypass`
    /// types stay absolute: the header on a part of either is refused, even when its value
    /// matches the type. A bundle whose parts take different paths is refused, whether the path
    /// comes from the type or from the header, and the refusal names each part that bypasses.
    #[tokio::test]
    async fn check_bypass_lets_only_an_optional_type_choose_per_write() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        lead_with_each_consensus(&node).await;

        assert!(bypasses(&node, vec![requesting("widgets", Some("bypass"))]).await);
        assert!(!bypasses(&node, vec![requesting("widgets", None)]).await);
        assert!(!bypasses(&node, vec![requesting("widgets", Some("required"))]).await);
        assert!(bypasses(&node, vec![requesting("sprockets", None)]).await);
        assert!(!bypasses(&node, vec![requesting("cogs", None)]).await);
        // Both parts bypass, one because of its type and one because it asks, so they share a
        // path.
        assert!(
            bypasses(
                &node,
                vec![
                    requesting("widgets", Some("bypass")),
                    requesting("sprockets", None),
                ]
            )
            .await
        );

        for (topic, request) in [
            ("sprockets", "bypass"),
            ("sprockets", "required"),
            ("cogs", "bypass"),
            ("cogs", "required"),
        ] {
            let refusals = bypass_refusals(&node, vec![requesting(topic, Some(request))]).await;
            assert_eq!(refusals.len(), 1, "{topic} {request}: {refusals:?}");
            assert_eq!(refusals[0].0, 0);
            assert!(
                refusals[0].1.contains(bundle::ES_CONSENSUS) && refusals[0].1.contains(topic),
                "{topic} {request}: {refusals:?}"
            );
        }

        // A header refusal takes precedence over the mixed-bundle refusal that the bypassing
        // part would otherwise get.
        let refusals = bypass_refusals(
            &node,
            vec![
                requesting("widgets", Some("bypass")),
                requesting("cogs", Some("required")),
            ],
        )
        .await;
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(refusals[0].0, 1, "{refusals:?}");
        assert!(
            refusals[0].1.contains("has consensus \"required\""),
            "{refusals:?}"
        );
        assert!(
            !refusals[0].1.contains("cannot share a bundle"),
            "{refusals:?}"
        );

        // A type that the applied registry does not list, and a plain topic, go through the log
        // and cannot carry the header, even when a `topic.created` in the same bundle declares
        // the type `optional`. A plain topic is refused as not being a projection type.
        assert!(!bypasses(&node, vec![requesting("gears", None)]).await);
        assert!(!bypasses(&node, vec![requesting("orders", None)]).await);
        for parts in [
            vec![requesting("gears", Some("bypass"))],
            vec![
                declared_with(node.group_id, "gears", Some(Consensus::Optional)),
                requesting("gears", Some("bypass")),
            ],
            vec![requesting("orders", Some("bypass"))],
        ] {
            let index = parts.len() - 1;
            let refusals = bypass_refusals(&node, parts).await;
            assert_eq!(refusals.len(), 1, "{refusals:?}");
            assert_eq!(refusals[0].0, index, "{refusals:?}");
            assert!(
                refusals[0]
                    .1
                    .contains("not a projection type in the registry"),
                "{refusals:?}"
            );
        }

        let mixed = [
            vec![
                requesting("widgets", Some("bypass")),
                requesting("widgets", None),
            ],
            vec![
                requesting("widgets", Some("required")),
                requesting("widgets", Some("bypass")),
            ],
            vec![requesting("cogs", None), requesting("sprockets", None)],
            vec![
                requesting("sprockets", None),
                requesting("widgets", Some("required")),
            ],
        ];
        // Each refusal says whether the part bypasses because it asks or because of its type.
        let reasons = ["asks for", "asks for", "has consensus", "has consensus"];
        for ((parts, bypassing), why) in mixed.into_iter().zip([0, 1, 1, 0]).zip(reasons) {
            let refusals = bypass_refusals(&node, parts).await;
            assert_eq!(refusals.len(), 1, "{refusals:?}");
            assert_eq!(refusals[0].0, bypassing, "{refusals:?}");
            assert!(
                refusals[0].1.contains("cannot share a bundle") && refusals[0].1.contains(why),
                "{refusals:?}"
            );
        }

        // The refusal names every part that bypasses, not only the first.
        let refusals = bypass_refusals(
            &node,
            vec![
                requesting("widgets", Some("bypass")),
                requesting("cogs", None),
                requesting("sprockets", None),
            ],
        )
        .await;
        assert_eq!(
            refusals.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
            [0, 2],
            "{refusals:?}"
        );
        assert!(refusals[0].1.contains("asks for"), "{refusals:?}");
        assert!(refusals[1].1.contains("has consensus"), "{refusals:?}");

        // A mixed bundle is refused even when it is not atomic.
        let mut headers = bundle::Headers::new();
        headers.push(bundle::ES_ATOMIC, "false");
        let non_atomic = Bundle {
            headers,
            parts: vec![
                requesting("widgets", Some("bypass")),
                requesting("widgets", None),
            ],
        };
        let refusals = part_refusals(
            &node
                .check_bypass(&non_atomic)
                .await
                .expect_err("should refuse"),
        );
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(refusals[0].0, 0, "{refusals:?}");
        assert!(
            refusals[0].1.contains("cannot share a bundle"),
            "{refusals:?}"
        );
    }

    /// A member that is not the leader may have a registry that is behind the leader's, so it
    /// does not refuse a write over `es-consensus`: it answers `ForwardToLeader`, as it does to
    /// any write. `bypassed_writes_reach_every_member` in `api/tests/cluster.rs` covers a mixed
    /// bundle on a follower.
    #[tokio::test]
    async fn only_the_leader_refuses_a_write_over_its_consensus() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        let error = node
            .check_bypass(&Bundle {
                headers: bundle::Headers::new(),
                parts: vec![requesting("widgets", Some("bypass"))],
            })
            .await
            .expect_err("should not accept");
        assert!(crate::ttl::is_not_leader(&error), "{error:?}");
    }

    /// [`EventSorcererNode::submit_bundle`] always proposes, so it refuses a projection write that
    /// carries `es-consensus`, whatever the type's setting and the header's value, rather than
    /// log the write and drop the header.
    #[tokio::test]
    async fn submit_bundle_refuses_es_consensus_on_a_projection_write() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        lead_with_each_consensus(&node).await;

        for (topic, request) in [
            ("widgets", "bypass"),
            ("widgets", "required"),
            ("sprockets", "bypass"),
            ("cogs", "required"),
        ] {
            let log_before = node.metrics().last_log_index;
            let error = node
                .submit_bundle(Bundle {
                    headers: bundle::Headers::new(),
                    parts: vec![requesting("cogs", None), requesting(topic, Some(request))],
                })
                .await
                .expect_err("should refuse");
            let refusals = part_refusals(&error);
            assert_eq!(refusals.len(), 1, "{topic} {request}: {refusals:?}");
            assert_eq!(refusals[0].0, 1, "{topic} {request}: {refusals:?}");
            assert!(
                refusals[0].1.contains(bundle::ES_CONSENSUS),
                "{topic} {request}: {refusals:?}"
            );
            assert_eq!(
                node.metrics().last_log_index,
                log_before,
                "{topic} {request}"
            );
        }
    }

    /// A write to an `optional` type that asks for `bypass` is stored without a proposal and
    /// carries exactly one `es-consensus` header, the server's bypass marker. One that asks for
    /// `required`, or does not ask, is proposed, and its row carries no `es-consensus`: the
    /// request is never stored.
    #[tokio::test]
    async fn a_write_to_an_optional_type_takes_the_path_it_asks_for() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        lead_with_each_consensus(&node).await;

        for (request, proposed, marker) in [
            (Some("bypass"), false, Some(bundle::ES_CONSENSUS_BYPASS)),
            (Some("required"), true, None),
            (None, true, None),
        ] {
            let log_before = node.metrics().last_log_index;
            let part = requesting("widgets", request);
            let id = part.headers.get(bundle::ES_ID).expect("id").to_string();
            node.submit(message(vec![part])).await.expect("submit");
            assert_eq!(
                node.metrics().last_log_index > log_before,
                proposed,
                "{request:?}"
            );
            let row = node
                .read_projection_row(&widgets(), &id)
                .await
                .expect("read")
                .expect("stored");
            let headers: bundle::Headers = serde_json::from_slice(&row.headers).expect("headers");
            let markers: Vec<&str> = headers
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case(bundle::ES_CONSENSUS))
                .map(|(_, value)| value)
                .collect();
            assert_eq!(markers, Vec::from_iter(marker), "{request:?}");
        }
    }

    fn message(parts: Vec<bundle::Part<'static>>) -> Vec<u8> {
        bundle::encode(&Bundle {
            headers: bundle::Headers::new(),
            parts,
        })
    }

    fn widgets() -> ProjectionType {
        ProjectionType::new("widgets").expect("name")
    }

    /// Whether a part bypasses is read from the registry that is applied when the bundle
    /// arrives. A write to `widgets` in the same bundle as the `topic.created` that declares it
    /// with `consensus: bypass` goes through the log, and its row has no `es-consensus` header.
    #[tokio::test]
    async fn a_write_in_the_bundle_that_declares_its_bypass_type_goes_through_the_log() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        lead_alone(&node).await;
        let log_before = node.metrics().last_log_index;

        let id = uuid::Uuid::now_v7().to_string();
        node.submit(message(vec![
            declared(node.group_id, crate::topic::REGISTRY_TYPE, false),
            declared(node.group_id, "widgets", true),
            widget(&id, b"a".to_vec()),
        ]))
        .await
        .expect("submit");

        assert!(
            node.metrics().last_log_index > log_before,
            "the bundle was not proposed"
        );
        let row = node
            .read_projection_row(&widgets(), &id)
            .await
            .expect("read")
            .expect("stored");
        let headers: bundle::Headers = serde_json::from_slice(&row.headers).expect("headers");
        assert_eq!(headers.get(bundle::ES_CONSENSUS), None);
    }

    /// A bypassed write is held to the byte limit as a proposal is: the client's message plus
    /// the stamps that a proposal would prepend. A message that fits only without the stamps is
    /// refused, and nothing is stored.
    #[tokio::test]
    async fn a_bypassed_write_is_held_to_the_byte_limit_with_its_stamps() {
        let at_limit_id = uuid::Uuid::now_v7().to_string();
        let at_limit = message(vec![widget(&at_limit_id, vec![b'x'; 4096])]);
        let node = open(RaftTimeouts::default())
            .await
            .expect("open")
            .with_limits(SubmissionLimits {
                max_encoded_bytes: Some(at_limit.len()),
                max_parts: None,
            });
        lead_alone(&node).await;
        node.submit(message(vec![
            declared(node.group_id, crate::topic::REGISTRY_TYPE, false),
            declared(node.group_id, "widgets", true),
        ]))
        .await
        .expect("declare");

        let error = node
            .submit(at_limit)
            .await
            .expect_err("the stamps take it over the limit");
        let report = error
            .downcast_ref::<RejectionReport>()
            .expect("a rejection");
        assert!(report.to_string().contains("-byte limit"), "{report}");
        assert!(node
            .read_projection_row(&widgets(), &at_limit_id)
            .await
            .expect("read")
            .is_none());

        // More than `es-ingested-at` and `es-governing-ttl` take.
        const STAMP_ROOM: usize = 128;
        let log_before = node.metrics().last_log_index;
        let fits_id = uuid::Uuid::now_v7().to_string();
        node.submit(message(vec![widget(
            &fits_id,
            vec![b'x'; 4096 - STAMP_ROOM],
        )]))
        .await
        .expect("room for the stamps");
        let row = node
            .read_projection_row(&widgets(), &fits_id)
            .await
            .expect("read")
            .expect("stored");
        let headers: bundle::Headers = serde_json::from_slice(&row.headers).expect("headers");
        assert_eq!(
            headers.get(bundle::ES_CONSENSUS),
            Some(bundle::ES_CONSENSUS_BYPASS),
            "the write took the bypass path"
        );
        assert_eq!(node.metrics().last_log_index, log_before);
    }

    /// The leader proposes the client's bytes as sent, with only its stamp headers prepended, so
    /// the bundle that `apply()` stores is the client's message byte for byte after the stamps.
    /// Header order, spacing and the body framing all survive, where an encode would rewrite
    /// them.
    #[tokio::test]
    async fn a_submission_is_logged_as_sent_with_the_stamps_in_front() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        node.bootstrap(BTreeMap::from([node.self_as_member()]))
            .await
            .expect("bootstrap");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while node.metrics().current_leader.is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("single member did not become leader");

        let unwrapped = uuid::Uuid::now_v7();
        let wrapped = uuid::Uuid::now_v7();
        let messages = [
            (
                unwrapped,
                format!(
                    "es-topic: orders\r\nx-client-note: first\r\nes-ttl: null\r\nes-event-kind: test.happened\r\n\
                     es-id: {unwrapped}\r\nx-client-spacing:   kept\r\n\r\nthe body, as sent"
                ),
            ),
            // A wrapped bundle with a preamble, an epilogue and bare LF line endings, all of
            // which an encode would drop or rewrite.
            (
                wrapped,
                format!(
                    "x-client-note: outer\ncontent-type: multipart/x-es-bundle; boundary=B\n\n\
                     a preamble\n--B\nes-topic: orders\nes-ttl: null\nes-event-kind: test.happened\n\
                     es-id: {wrapped}\n\nthe body, as sent\n--B--\nan epilogue\n"
                ),
            ),
        ];

        for (id, message) in messages {
            let message = message.into_bytes();
            node.submit(message.clone()).await.expect("submit");

            let bundles = node.state_machine.bundles_for_test().await;
            let logged = bundles
                .iter()
                .find(|row| row.bytes.ends_with(&message))
                .expect("the client's bytes, unchanged, at the end of a stored bundle");
            let stamps = std::str::from_utf8(&logged.bytes[..logged.bytes.len() - message.len()])
                .expect("the stamps are text");
            assert!(stamps.starts_with("es-ingested-at: "), "{stamps:?}");
            for line in stamps.split_terminator("\r\n") {
                assert!(
                    line.starts_with("es-ingested-at: ") || line.starts_with("es-governing-ttl: "),
                    "{line:?}"
                );
            }
            let event = node
                .read_event("orders", &id.to_string())
                .await
                .expect("read")
                .expect("stored");
            assert_eq!(event.body, b"the body, as sent");
        }
    }

    /// A cleanup step discards staging that openraft would refuse, before anything else, and the
    /// report shows that staging until then.
    #[tokio::test]
    async fn a_cleanup_step_discards_stale_staging() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        let legacy = Staged {
            id: uuid::Uuid::now_v7(),
            through: None,
            last_log_id: None,
        };
        node.state_machine.write_staged_for_test(&legacy).await;

        let before = node.eviction_cleanup().await.expect("report");
        assert_eq!(
            before.staged_checkpoint,
            Some(StagedCheckpoint {
                id: legacy.id,
                last_log_id: None,
            })
        );
        assert!(before.staging_stale);

        node.clean_up_evicted_copies().await.expect("cleanup step");
        let after = node.eviction_cleanup().await.expect("report");
        assert_eq!(after.staged_checkpoint, None);
        assert!(!after.staging_stale);
    }

    #[tokio::test]
    async fn a_fresh_node_owes_no_scrubs() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        let report = node.pending_scrub(None, None).await.expect("report");
        assert_eq!((report.total_rows, report.bytes_owed), (0, 0));
        assert!(report.rows.is_empty());
        assert_eq!(report.next, None);
    }

    /// The report says whether a purge loop is running on this node, and only while one is.
    #[tokio::test]
    async fn the_report_says_whether_a_cleanup_loop_is_running() {
        let node = open(RaftTimeouts::default()).await.expect("open");
        assert!(
            !node
                .eviction_cleanup()
                .await
                .expect("report")
                .cleanup_enabled
        );

        let running = node.cleanup_loop();
        assert!(
            node.eviction_cleanup()
                .await
                .expect("report")
                .cleanup_enabled
        );

        drop(running);
        assert!(
            !node
                .eviction_cleanup()
                .await
                .expect("report")
                .cleanup_enabled
        );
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
            heartbeat_interval: Duration::from_millis(150),
            election_timeout_min: Duration::from_millis(700),
            election_timeout_max: Duration::from_millis(900),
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
                heartbeat_interval: Duration::from_millis(300),
                ..RaftTimeouts::DEFAULT
            },
            RaftTimeouts {
                election_timeout_min: Duration::from_millis(600),
                ..RaftTimeouts::DEFAULT
            },
        ] {
            let err = open_error(raft_timeouts).await;
            assert!(err.contains("out of order"), "{raft_timeouts:?}: {err}");
        }
    }

    /// A `raft-timeouts` value that the member has applied wins over the host's timeouts when it
    /// next starts.
    #[tokio::test]
    async fn configured_timeouts_win_over_the_hosts_at_start() {
        use crate::storage::state_machine_tests::entry;
        use crate::storage::state_machine_tests::leader_stamped;
        use openraft::storage::RaftStateMachine as _;

        let group = GroupId::nil();
        let id = NodeId::now_v7();
        let storage = scratch_storage();
        let value = r#"{"heartbeat-interval":"PT0.2S","election-timeout-min":"PT0.7S","election-timeout-max":"PT0.9S"}"#;
        let mut headers = bundle::Headers::new();
        headers.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, group.to_string());
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::CONTENT_TYPE, "application/json");
        let body =
            group_config::GroupConfiguredBody::new(group_config::RAFT_TIMEOUTS_KEY, value).encode();
        let (log_store, mut state_machine, _) = storage::open(&storage, group, id).expect("open");
        state_machine
            .apply([entry(
                1,
                leader_stamped(vec![bundle::Part::new(headers, body)]),
            )])
            .await
            .expect("apply");
        drop((log_store, state_machine));

        // A configured value does not excuse bad timeouts from the host.
        for (heartbeat_interval, expected) in [
            (Duration::ZERO, "above zero"),
            (Duration::from_millis(300), "out of order"),
        ] {
            let refused = EventSorcererNode::new(NodeConfig {
                group_id: group,
                instance_id: id,
                base_url: Node::new(url::Url::parse("http://127.0.0.1:1").expect("valid URL"))
                    .expect("valid RAFT URL"),
                storage: storage.clone(),
                raft_timeouts: RaftTimeouts {
                    heartbeat_interval,
                    ..RaftTimeouts::DEFAULT
                },
                checkpoints: CheckpointPolicy::default(),
            })
            .await;
            let Err(err) = refused else {
                panic!("a heartbeat of {heartbeat_interval:?} should be refused");
            };
            assert!(format!("{err:#}").contains(expected), "{err:#}");
        }

        let node = EventSorcererNode::new(NodeConfig {
            group_id: group,
            instance_id: id,
            base_url: Node::new(url::Url::parse("http://127.0.0.1:1").expect("valid URL"))
                .expect("valid RAFT URL"),
            storage,
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: CheckpointPolicy::default(),
        })
        .await
        .expect("open node");

        assert_eq!(
            node.raft_timeouts(),
            RaftTimeouts {
                heartbeat_interval: Duration::from_millis(200),
                election_timeout_min: Duration::from_millis(700),
                election_timeout_max: Duration::from_millis(900),
            }
        );
        assert_eq!(node.raft.config().heartbeat_interval, 200);
    }

    /// openraft accepts a zero heartbeat, and a node with one would start but never replicate.
    #[tokio::test]
    async fn a_zero_heartbeat_stops_startup() {
        let err = open_error(RaftTimeouts {
            heartbeat_interval: Duration::ZERO,
            ..RaftTimeouts::DEFAULT
        })
        .await;
        assert!(err.contains("above zero"), "{err}");
    }
}
