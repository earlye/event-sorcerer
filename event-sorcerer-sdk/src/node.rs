//! The async facade a binary (or an in-process test) embeds: constructs the openraft `Raft`
//! instance wired to turso_core-backed storage and the HTTP network layer, and exposes
//! higher-level, CLI-shaped operations (`submit`, `bootstrap`, `add_learner`, ...) on top of
//! it. `raft` itself is public rather than hidden behind pass-through wrappers: the peer-RPC
//! routes (`crate::routes::raft_router`) call `append_entries`/`vote`/`install_snapshot` on it
//! directly, matching openraft's own reference network layer. The router checks that each
//! request is addressed to this member before it delegates; the calls themselves add nothing,
//! so wrapping them here would only add indirection.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Context as _;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use openraft::Config;
use openraft::Raft;
use openraft::RaftMetrics;

use crate::bundle;
use crate::bundle::validate::check_encoded_size;
use crate::bundle::validate::gate_one;
use crate::bundle::validate::BundleValidator;
use crate::bundle::validate::Rejection;
use crate::bundle::validate::RejectionReport;
use crate::bundle::validate::SubmissionLimits;
use crate::bundle::validate::MAX_TTL_MILLIS;
use crate::bundle::Bundle;
use crate::network::NetworkFactory;
use crate::storage;
use crate::storage::event_store::EventRange;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::Probe;
use crate::storage::StateMachineStore;
use crate::storage::Storage;
use crate::storage::StoredEvent;
use crate::types::AppRequest;
use crate::types::AppResponse;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// What [`EventSorcererNode::new`] takes: one instance's membership in one group. An instance in
/// several groups runs one node per group.
pub struct NodeConfig {
    /// This member's identity in the group, openraft's NodeId. Supplied by the host, never
    /// minted here; checked against the identity `storage` records (see [`storage::open`]).
    pub instance_id: NodeId,
    /// The RAFT base URL this member advertises to its peers.
    pub base_url: Node,
    pub storage: Storage,
    pub raft_timeouts: RaftTimeouts,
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

pub struct EventSorcererNode {
    pub id: NodeId,
    pub base_url: Node,
    pub raft: Raft<TypeConfig>,
    state_machine: StateMachineStore,
    /// Gate 1 admission control. Leader-local by design — see [`SubmissionLimits`].
    limits: SubmissionLimits,
    /// Speculative pre-checks run on the leader before anything is proposed. Never
    /// authoritative; Gate 2 re-decides inside `apply()`.
    validators: Vec<Arc<dyn BundleValidator>>,
    /// The group's governing TTL ceiling in milliseconds, `None` meaning unlimited. Stamped
    /// into every bundle this node proposes, so that `apply()` clamps against one value on
    /// every member rather than each consulting its own configuration.
    ///
    /// `u64` because it is a duration, not an instant: a negative ceiling would give every event
    /// in the group a `delete_after` before its own ingestion — born expired, and removed by the
    /// first chunk — and there is no reason to let that be expressible.
    governing_ttl: Option<u64>,
}

impl EventSorcererNode {
    /// Opens on the group db `storage` names. See [`Storage`] for what the host owns.
    ///
    /// Takes a [`Storage`] rather than a path because the SDK should never know whether its
    /// filesystem is real: it makes no directories and names no files. Building the IO and
    /// naming the db are the host's job.
    pub async fn new(config: NodeConfig) -> anyhow::Result<Self> {
        let NodeConfig {
            instance_id: id,
            base_url,
            storage,
            raft_timeouts,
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
            ..Default::default()
        };
        let config = Arc::new(
            config
                .validate()
                .context("the RAFT timeouts are out of order")?,
        );

        // Refuses a db that records a different id, or no id at all, so this member reads back
        // its vote, log and membership under the id it was given.
        let (log_store, state_machine, freshness) = storage::open(&storage, id)?;
        tracing::info!(name = %storage.name, ?freshness, "opened group storage");
        let network = NetworkFactory::new();

        let raft = Raft::new(id, config, network, log_store, state_machine.clone()).await?;

        Ok(Self {
            id,
            base_url,
            raft,
            state_machine,
            limits: SubmissionLimits::default(),
            validators: Vec::new(),
            governing_ttl: None,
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

    /// Sets the group's governing TTL ceiling, in milliseconds.
    ///
    /// Unlike [`Self::with_limits`], this is *not* a leader-local knob in the same harmless
    /// sense: it is stamped into the entry rather than consulted at apply time, precisely so
    /// that members cannot compute different retentions for the same event. The ordinary
    /// consequence is that the ceiling in force is whichever leader accepted the bundle — the
    /// same property a rate limit has, and it disappears once group configuration is itself
    /// replicated state, at which point the leader reads this from there instead.
    ///
    /// Unset means unlimited, which is a deliberate group-level decision rather than an
    /// accident: a governing TTL that could not be unlimited would forbid never-evict events
    /// outright.
    /// Clamped to [`MAX_TTL_MILLIS`], for the same reason that constant exists and with the same
    /// loss of nothing: a ceiling beyond it is indistinguishable from unlimited, which `None`
    /// already expresses. The clamp is not cosmetic — the ceiling is stamped as a decimal string
    /// and read back as an `i64` at Gate 2, so a value above `i64::MAX` would parse-fail there
    /// and reject *every bundle the group accepts*, on every member, permanently, while the node
    /// started normally and `/client/write` kept answering 200.
    pub fn with_governing_ttl(mut self, governing_ttl: Option<u64>) -> Self {
        self.governing_ttl = governing_ttl.map(|ttl| ttl.min(MAX_TTL_MILLIS as u64));
        self
    }

    /// Publishes a bundle supplied as an encoded MIME message — the raw `POST` body, or a
    /// WebSocket frame's payload. Decodes it and delegates to [`Self::submit_bundle`].
    ///
    /// Failures are real [`RejectionReport`]s, not look-alike strings, so a transport can
    /// classify them by downcast and answer 400 rather than 500.
    pub async fn submit(&self, message: Vec<u8>) -> anyhow::Result<AppResponse> {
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
            return Err(RejectionReport::single(rejection).into());
        }
        if let Some(max) = self.limits.max_parts {
            let parts = bundle::count_parts(&message).map_err(|e| {
                RejectionReport::single(Rejection::submission(format!("malformed bundle: {e}")))
            })?;
            if parts > max {
                return Err(RejectionReport::single(Rejection::submission(format!(
                    "bundle has {parts} parts, over the {max}-part limit"
                )))
                .into());
            }
        }

        let bundle = bundle::decode(&message).map_err(|e| {
            RejectionReport::single(Rejection::submission(format!("malformed bundle: {e}")))
        })?;
        self.submit_bundle(bundle).await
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
    pub async fn submit_bundle(&self, mut bundle: Bundle<'_>) -> anyhow::Result<AppResponse> {
        let validators: Vec<&dyn BundleValidator> =
            self.validators.iter().map(AsRef::as_ref).collect();
        gate_one(&bundle, &self.limits, &validators)?;

        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, now_millis().to_string());
        if let Some(governing_ttl) = self.governing_ttl {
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

    /// Every event this member has stored, in position order.
    pub async fn read_events(&self) -> anyhow::Result<Vec<StoredEvent>> {
        self.state_machine.read_events().await
    }

    /// The event with this id in `topic`, if this member has it stored. A local read: a lagging
    /// follower may not have it yet.
    pub async fn read_event(&self, topic: &str, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        self.state_machine.read_event(topic, id).await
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
    /// nodes" directly — no separate add_learner/change_membership dance is needed for initial
    /// formation; those remain useful later for dynamically growing an already-running cluster.
    ///
    /// Only `InitializeError::NotAllowed` (this node is already initialized) is swallowed —
    /// that's the sole case openraft's own docs say is safe to ignore. `NotInMembers` (the
    /// given member set doesn't include this node's own id) is a real configuration bug and is
    /// propagated, not silently treated as success.
    pub async fn bootstrap(&self, members: BTreeMap<NodeId, Node>) -> anyhow::Result<()> {
        match self.raft.initialize(members).await {
            Ok(()) => Ok(()),
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {
                tracing::info!("cluster already initialized, skipping");
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn self_as_member(&self) -> (NodeId, Node) {
        (self.id, self.base_url.clone())
    }

    pub async fn add_learner(&self, id: NodeId, base_url: url::Url) -> anyhow::Result<()> {
        let peer = Node::new(base_url).map_err(|e| anyhow::anyhow!(e))?;
        self.raft.add_learner(id, peer, true).await?;
        Ok(())
    }

    pub async fn change_membership(&self, members: BTreeSet<NodeId>) -> anyhow::Result<()> {
        self.raft.change_membership(members, false).await?;
        Ok(())
    }

    pub fn metrics(&self) -> RaftMetrics<NodeId, Node> {
        self.raft.metrics().borrow().clone()
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.raft.shutdown().await?;
        Ok(())
    }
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
            instance_id: NodeId::now_v7(),
            base_url: Node::new(url::Url::parse("http://127.0.0.1:1").expect("valid URL"))
                .expect("valid RAFT URL"),
            storage: scratch_storage(),
            raft_timeouts,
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
