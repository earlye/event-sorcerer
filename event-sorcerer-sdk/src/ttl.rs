//! Log-anchored TTL eviction: the two chunk event kinds, and the client loop
//! that proposes them.
//!
//! Routine eviction is not a local sweep. It is an ordinary event carrying a
//! leader-stamped cutoff, so every member executes the same chunk at the same
//! log index regardless of its own clock
//! (`docs/adr/0005-log-driven-ttl-eviction.md`). That is what keeps the event
//! store a deterministic function of the log prefix, which every apply-time read
//! depends on — dedup most of all, since `ON CONFLICT DO NOTHING` against live
//! rows gives a different verdict on a member that has swept than on one that
//! has not.
//!
//! Two event kinds, because there are two independent TTLs
//! (`vision.md#two-ttls`) over two tables: the event store, and
//! `{type}_projections`, whose rows the demux path's conditional-ordering guard
//! reads.
//!
//! The handlers live in `storage::demux`; this module owns the vocabulary and
//! the driver.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use openraft::error::ClientWriteError;
use openraft::error::RaftError;

use crate::bundle::{self, Bundle, Headers, Part};
use crate::node::EventSorcererNode;
use crate::storage::event_store::{self, Probe};
use crate::topic::projection_table;
use crate::types::{GroupId, Node, NodeId, Outcome};

/// Evict from the event store.
pub const EVENTS_TTL_CHUNK: &str = "events.ttl_chunk";
/// Evict from one projection type's table.
pub const PROJECTION_ENTRY_TTL_CHUNK: &str = "projection-entry.ttl_chunk";

/// How many rows one chunk may remove.
///
/// **This number is reasoned about but unmeasured.** It trades per-chunk stall
/// against log traffic: eviction runs on the single serial applier, so a large
/// chunk blocks publishes for its duration, while a small one spends a quorum
/// round-trip and a log entry per chunk. The wanted benchmark is the same one
/// wanted for applier throughput, and neither exists yet.
pub const DEFAULT_MAX_EVENTS: u64 = 512;

/// The largest chunk any member will run, whatever a body asks for.
///
/// `max_events` arrives from the event body, so it is client-supplied, and it is interpolated
/// into `LIMIT`. Without a ceiling a single bundle could ask for an effectively unbounded
/// `DELETE` — exactly the applier stall that makes "bounded" one of the two load-bearing halves
/// of the chunk's design. The bound therefore has to live at apply time, where it is the same on
/// every member, rather than in the client that happens to propose the chunk.
pub const MAX_MAX_EVENTS: u64 = 8_192;

/// How many chunks one pass will propose before yielding.
///
/// A bound rather than "until the probe goes quiet", so a large backlog cannot
/// monopolise the log: the next pass resumes where this one stopped, since a
/// chunk is convergent — every chunk removes only rows already below their
/// cutoff, so extra or partial progress advances the sweep rather than doing
/// wrong work.
pub const DEFAULT_MAX_CHUNKS_PER_PASS: usize = 16;

/// A chunk event's body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TtlChunkBody {
    /// The chunk's bound.
    #[serde(default = "default_max_events")]
    pub max_events: u64,
    /// Which projection type to evict from. Required by
    /// [`PROJECTION_ENTRY_TTL_CHUNK`], meaningless to [`EVENTS_TTL_CHUNK`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection_type: Option<String>,
}

pub(crate) fn default_max_events() -> u64 {
    DEFAULT_MAX_EVENTS
}

impl Default for TtlChunkBody {
    fn default() -> Self {
        Self {
            max_events: DEFAULT_MAX_EVENTS,
            projection_type: None,
        }
    }
}

impl TtlChunkBody {
    pub fn events(max_events: u64) -> Self {
        Self {
            max_events,
            projection_type: None,
        }
    }

    pub fn projection(projection_type: impl Into<String>, max_events: u64) -> Self {
        Self {
            max_events,
            projection_type: Some(projection_type.into()),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a chunk body is always serializable")
    }

    /// Parse a chunk body from an entry that has already committed, so the error
    /// is a rejection reason rather than a failure.
    ///
    /// Clamps `max_events` into `1..=MAX_MAX_EVENTS` rather than rejecting out-of-range values,
    /// which keeps the decode a pure function of the bytes and keeps a forward-compatible body
    /// working. The ceiling is what actually enforces "bounded"; the floor of 1 matters because
    /// `max_events: 0` would otherwise have the driver loop propose no-op chunks forever, the
    /// probe never going quiet because nothing is ever removed.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        let raw: Self =
            serde_json::from_slice(body).map_err(|e| format!("malformed ttl chunk body: {e}"))?;
        Ok(Self {
            max_events: raw.max_events.clamp(1, MAX_MAX_EVENTS),
            ..raw
        })
    }
}

/// Build the one-event bundle that carries a chunk.
///
/// It carries no cutoff of its own: the cutoff is the `es-ingested-at` the
/// leader stamps on this bundle when it accepts it, which is the only reading in
/// the entry that is leader-stamped by construction.
///
/// The chunk is published to the group-topic, whose name is the group's id, where the group's
/// other control-plane events live. A chunk is not stored, so the topic only labels the
/// submission. If chunks are later kept as eviction records, they already carry the right topic.
pub fn chunk_bundle<'a>(group: GroupId, event_kind: &'a str, body: &TtlChunkBody) -> Bundle<'a> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, event_kind);
    headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, group.to_string());
    Bundle::single(Part::new(headers, body.encode()))
}

/// The client loop that proposes eviction chunks.
///
/// Deliberately a client, not a background writer inside the state machine.
/// Eviction is triggered by an entry in the log, so the thing that decides *when*
/// sits outside `apply()` and reads an ordinary clock; the thing that decides
/// *what* sits inside `apply()` and reads only the entry. The nicety duration the
/// old background sweep needed is retired rather than ported: the single serial
/// applier is a FIFO that interleaves publishes between chunks on its own, and
/// awaiting each `AppResponse` keeps at most one chunk in flight.
pub struct TtlManager {
    node: Arc<EventSorcererNode>,
    max_events: u64,
    max_chunks_per_pass: usize,
    projection_types: Vec<String>,
}

impl TtlManager {
    pub fn new(node: Arc<EventSorcererNode>) -> Self {
        Self {
            node,
            max_events: DEFAULT_MAX_EVENTS,
            max_chunks_per_pass: DEFAULT_MAX_CHUNKS_PER_PASS,
            projection_types: Vec::new(),
        }
    }

    pub fn with_max_events(mut self, max_events: u64) -> Self {
        self.max_events = max_events;
        self
    }

    pub fn with_max_chunks_per_pass(mut self, max_chunks_per_pass: usize) -> Self {
        self.max_chunks_per_pass = max_chunks_per_pass;
        self
    }

    /// Also sweep this projection type's table. Every pass already sweeps the projection types
    /// that the topic registry lists; this adds one that the registry does not list.
    pub fn with_projection_type(mut self, projection_type: impl Into<String>) -> Self {
        let projection_type = projection_type.into();
        if !self.projection_types.contains(&projection_type) {
            self.projection_types.push(projection_type);
        }
        self
    }

    /// One pass: propose chunks while this member can still see expired rows,
    /// up to the per-pass bound. Returns how many chunks it proposed.
    ///
    /// The probe reads this member's own clock and its own copy of the store,
    /// which is sound precisely because it is advisory: it decides only whether
    /// to *ask*. The cutoff that decides what a chunk removes is the leader's,
    /// stamped on the entry. A member whose clock runs ahead of the leader's can
    /// therefore propose a chunk that removes nothing; the per-pass bound keeps
    /// that cheap, and it resolves itself as the leader's clock advances.
    pub async fn run_once(&self) -> anyhow::Result<usize> {
        let mut proposed = 0;
        proposed += self
            .sweep(
                EVENTS_TTL_CHUNK,
                event_store::EVENTS_TABLE.to_string(),
                None,
            )
            .await?;
        // The registry is read from this member's own store, which is advisory in the same way
        // as the probe: a type it does not list yet is swept on a later pass.
        // Each entry is a type's name and its table. A type named with `with_projection_type`
        // is not checked here; `apply()` rejects a chunk whose name is not a projection type.
        let mut tables: Vec<(String, String)> = self
            .projection_types
            .iter()
            .map(|name| (name.clone(), projection_table(name)))
            .collect();
        // Registry rows never expire, so the registry's own table is not swept.
        for listed in self.node.projection_types().await? {
            if listed.is_registry() {
                continue;
            }
            if !tables.iter().any(|(name, _)| name == listed.name()) {
                tables.push((listed.name().to_string(), listed.table().name().to_string()));
            }
        }
        for (name, table) in tables {
            proposed += self
                .sweep(PROJECTION_ENTRY_TTL_CHUNK, table, Some(name))
                .await?;
        }
        Ok(proposed)
    }

    async fn sweep(
        &self,
        event_kind: &str,
        table: String,
        projection_type: Option<String>,
    ) -> anyhow::Result<usize> {
        let mut proposed = 0;
        while proposed < self.max_chunks_per_pass {
            let cutoff = crate::node::now_millis();
            match self.node.probe(&table, cutoff).await? {
                Probe::Expired => {}
                Probe::Quiet => break,
                // Not the same as "nothing to evict": a configured projection type whose table
                // does not exist is a misconfiguration that would otherwise be indistinguishable
                // from an idle one, and would silently never evict.
                Probe::NoSuchTable => {
                    tracing::warn!(
                        %table,
                        "no such table; this projection type is not being evicted"
                    );
                    break;
                }
            }

            let body = TtlChunkBody {
                max_events: self.max_events,
                projection_type: projection_type.clone(),
            };
            let response = self
                .node
                .submit_bundle(chunk_bundle(self.node.group_id, event_kind, &body))
                .await?;
            proposed += 1;

            // A chunk that commits and is then *rejected* by Gate 2 comes back `Ok`, so without
            // this the reason the demux constructed is read by nobody, and the loop re-probes and
            // re-proposes the same doomed entry every interval forever.
            if let Some(reason) = response.parts.iter().find_map(|part| match &part.outcome {
                Outcome::Rejected(reason) => Some(reason),
                _ => None,
            }) {
                tracing::warn!(%table, %reason, "ttl chunk rejected; this table is not being evicted");
                break;
            }
        }
        Ok(proposed)
    }

    /// Run passes forever, one every `interval`.
    ///
    /// Eviction promptness is coupled to leader liveness: with no leader there
    /// are no eviction entries, so data outlives its TTL for the duration of an
    /// election or outage. That window is a known property rather than a
    /// discovered one — see ADR 0005's Consequences.
    /// Every member may run this; only the leader will get anywhere. A follower's pass fails
    /// with `ForwardToLeader` every interval, which is routine rather than a fault, so it is
    /// classified out rather than logged as a problem — the alternative would have every
    /// non-leader node reporting an error forever, which teaches operators to ignore the one
    /// signal that says eviction has stopped.
    pub async fn run(self, interval: Duration) {
        let mut consecutive_failures = 0u32;
        loop {
            tokio::time::sleep(interval).await;
            match self.run_once().await {
                Ok(_) => consecutive_failures = 0,
                // A pass correctly classified as "not the leader" is not a failing pass, so it
                // resets the streak too. Without that, a node with real failures behind it that
                // then spends an hour as a follower reports the whole old count against the
                // first genuine failure afterwards — and the count exists precisely to answer
                // "how long has eviction been broken".
                Err(e) if is_not_leader(&e) => {
                    consecutive_failures = 0;
                    tracing::debug!("ttl pass skipped: not the leader");
                }
                Err(e) => {
                    consecutive_failures += 1;
                    tracing::warn!(
                        error = %e,
                        consecutive_failures,
                        "ttl pass failed; events are outliving their retention"
                    );
                }
            }
        }
    }
}

/// Is this the ordinary "you are not the leader" refusal?
pub(crate) fn is_not_leader(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>(),
        Some(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
    )
}
