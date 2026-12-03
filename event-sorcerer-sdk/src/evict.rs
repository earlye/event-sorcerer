//! Chain purges: `events.evict_immediately`, the chunks that carry it out, and the leader loop
//! that proposes those chunks.
//!
//! A request names one event, `start_of_chain`, and one link key, `events_caused_via_link`. The
//! chain is that event plus every event that links to a chain member under that key, transitively.
//! Applying the request stores it in `es.evict` like any other event and, in the same `apply()`,
//! records an ongoing purge in `es_evict_purges` (Atomic tier, `vision.md#placement-tiers`). The
//! leader's [`PurgeManager`] then proposes `events.evict_chunk` entries for the oldest ongoing
//! purge until a chunk leaves its chain empty; that chunk removes the row. Each chunk deletes the
//! newest members first, so the root goes last. `docs/adr/0008-chain-purge.md` records the design
//! and the options it rejected.
//!
//! The progress and completion events are written by the chunk's own `apply()`, not by the loop,
//! so a leader that crashes between a chunk and its bookkeeping cannot lose a count. Their ids and
//! positions come from the chunk entry ([`synthesized_id`]), so every member writes the same bytes.
//!
//! This module defines the event kinds, their bodies and the leader loop; `storage::demux` applies
//! them.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::bundle::{self, Bundle, Headers, Part};
use crate::node::EventSorcererNode;
use crate::storage::event_store::OngoingPurge;
use crate::ttl::{is_not_leader, DEFAULT_MAX_EVENTS, MAX_MAX_EVENTS};
use crate::types::Outcome;
use anyhow::bail;

/// The request: purge one chain. Stored.
pub const EVENTS_EVICT_IMMEDIATELY: &str = "events.evict_immediately";
/// One bounded step of a purge. Applied and discarded, never stored, like a TTL chunk.
pub const EVENTS_EVICT_CHUNK: &str = "events.evict_chunk";
/// Written by a chunk that deleted something. Stored.
pub const EVENTS_EVICT_PROGRESS: &str = "events.evict_progress";
/// Written by the chunk that left the chain empty, after that chunk's progress event if it deleted
/// anything. Stored.
pub const EVENTS_EVICT_COMPLETED: &str = "events.evict_completed";

/// The reserved topic that requests, progress and completion events are stored in, and the label
/// on a chunk.
///
/// Unlike the label on a TTL chunk ([`crate::ttl::chunk_bundle`]), this one names a real stream:
/// the request is the lasting record of a purge once its ongoing-purges row is gone, and the
/// topic's retention governs it.
pub const EVICT_TOPIC: &str = "es.evict";

/// The link key a progress or completion event uses to name its request.
pub const TALLY_LINK: &str = "logical";

/// An `events.evict_immediately` body.
///
/// Field names follow [`crate::ttl::TtlChunkBody`]'s snake_case.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictRequestBody {
    /// The root of the chain. It need not be stored: a request whose root is missing is still
    /// accepted, and completes with `deleted: 0`.
    pub start_of_chain: String,
    /// The one link key the walk follows.
    pub events_caused_via_link: String,
}

impl EvictRequestBody {
    pub fn new(
        start_of_chain: impl Into<String>,
        events_caused_via_link: impl Into<String>,
    ) -> Self {
        Self {
            start_of_chain: start_of_chain.into(),
            events_caused_via_link: events_caused_via_link.into(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a request body is always serializable")
    }

    /// Parse a request body from an entry that has already committed, so the error is a
    /// rejection reason rather than a failure.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(body)
            .map_err(|e| format!("malformed {EVENTS_EVICT_IMMEDIATELY} body: {e}"))
    }
}

/// An `events.evict_chunk` body.
///
/// `request` names the purge the chunk serves, by the request's `es-id`. The chunk carries the
/// chain's root and link key too, and `apply()` rejects a chunk whose pair differs from the
/// recorded purge's, so a chunk can only ever delete the chain its purge names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictChunkBody {
    pub request: String,
    pub start_of_chain: String,
    pub events_caused_via_link: String,
    #[serde(default = "crate::ttl::default_max_events")]
    pub max_events: u64,
}

impl EvictChunkBody {
    /// The next chunk for this ongoing purge.
    pub fn for_purge(purge: &OngoingPurge, max_events: u64) -> Self {
        Self {
            request: purge.request_id.clone(),
            start_of_chain: purge.start_of_chain.clone(),
            events_caused_via_link: purge.link_key.clone(),
            max_events,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a chunk body is always serializable")
    }

    /// Parse a chunk body, clamping `max_events` into `1..=MAX_MAX_EVENTS` exactly as
    /// [`crate::ttl::TtlChunkBody::decode`] does and for the same reasons.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        let raw: Self = serde_json::from_slice(body)
            .map_err(|e| format!("malformed {EVENTS_EVICT_CHUNK} body: {e}"))?;
        Ok(Self {
            max_events: raw.max_events.clamp(1, MAX_MAX_EVENTS),
            ..raw
        })
    }
}

/// The body of an `events.evict_progress` or `events.evict_completed` event.
///
/// Counts, not ids: a list of deleted ids in one event would have no upper bound. A completion's
/// `deleted` is the sum over the progress events linked to `request`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictTallyBody {
    pub request: String,
    pub deleted: u64,
}

impl EvictTallyBody {
    pub fn new(request: impl Into<String>, deleted: u64) -> Self {
        Self {
            request: request.into(),
            deleted,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a tally body is always serializable")
    }

    pub fn decode(body: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(body).map_err(|e| format!("malformed tally body: {e}"))
    }
}

/// Build the one-event bundle that asks for a chain purge.
///
/// No `es-links`: a request that linked to its root would join the chain it purges, so
/// `apply()` rejects any request that carries them.
pub fn request_bundle(id: impl Into<String>, body: &EvictRequestBody) -> Bundle<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, EVENTS_EVICT_IMMEDIATELY);
    headers.push(bundle::ES_ID, id.into());
    headers.push(bundle::ES_TOPIC, EVICT_TOPIC);
    headers.push(bundle::CONTENT_TYPE, "application/json");
    Bundle::single(Part::new(headers, body.encode()))
}

/// Build the one-event bundle that carries a chunk.
pub fn chunk_bundle(body: &EvictChunkBody) -> Bundle<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, EVENTS_EVICT_CHUNK);
    headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, EVICT_TOPIC);
    Bundle::single(Part::new(headers, body.encode()))
}

/// The `es-id` of an event that `apply()` writes on its own, at position `(log_index, part)`.
///
/// A function of the position alone, so every member mints the same id, and distinct positions
/// give distinct ids. The value is a version 8 UUID: the position's 96 bits are laid out around
/// the version nibble and the variant bits, and the last three bytes are the marker `evc`.
pub fn synthesized_id(log_index: u64, part: u32) -> String {
    let l = log_index.to_be_bytes();
    let mut b = [0u8; 16];
    b[0..6].copy_from_slice(&l[0..6]);
    b[6] = 0x80 | (l[6] >> 4);
    b[7] = (l[6] << 4) | (l[7] >> 4);
    b[8] = 0x80 | ((l[7] & 0x0F) << 2);
    b[9..13].copy_from_slice(&part.to_be_bytes());
    b[13..16].copy_from_slice(b"evc");
    uuid::Uuid::from_bytes(b).to_string()
}

/// How many chunks one pass proposes before yielding to the next interval.
pub const DEFAULT_MAX_CHUNKS_PER_PASS: usize = 16;

/// The leader loop that proposes chunks for ongoing purges.
///
/// Built like [`crate::ttl::TtlManager`]: a client of the log rather than a writer inside the state
/// machine. Every member runs it, but only the leader's proposals are accepted; a follower's
/// proposals fail with `ForwardToLeader`. It holds no state of its own. Each pass reads the oldest
/// row of `es_evict_purges` and proposes a chunk for it, so after a leader change the new leader
/// resumes from the replicated table. One purge at a time, in request order.
///
/// Each tick of [`Self::run`] also takes a cleanup step on this member, leader or not, which
/// removes the log and staging copies of evicted events ([`Self::clean_up_once`]).
pub struct PurgeManager {
    node: Arc<EventSorcererNode>,
    max_events: u64,
    max_chunks_per_pass: usize,
}

impl PurgeManager {
    pub fn new(node: Arc<EventSorcererNode>) -> Self {
        Self {
            node,
            max_events: DEFAULT_MAX_EVENTS,
            max_chunks_per_pass: DEFAULT_MAX_CHUNKS_PER_PASS,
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

    /// One pass: propose chunks while this member's table holds an ongoing purge, up to the
    /// per-pass bound. Returns how many chunks it proposed.
    ///
    /// The read is advisory, like `TtlManager`'s probe. A member whose table lags can propose a
    /// chunk for a purge that has already completed; `apply()` treats that chunk as a no-op.
    ///
    /// A rejected chunk ends the pass with an error, so that [`Self::run`] counts it as a failure.
    pub async fn run_once(&self) -> anyhow::Result<usize> {
        let mut proposed = 0;
        while proposed < self.max_chunks_per_pass {
            let Some(purge) = self.node.first_purge().await? else {
                break;
            };
            let body = EvictChunkBody::for_purge(&purge, self.max_events);
            let response = self.node.submit_bundle(chunk_bundle(&body)).await?;
            proposed += 1;

            // A rejected chunk comes back `Ok`. Without this check the loop would re-propose the
            // rejected chunk up to the pass bound every interval, and the reason would never be
            // logged.
            if let Some(reason) = response.parts.iter().find_map(|part| match &part.outcome {
                Outcome::Rejected(reason) => Some(reason),
                _ => None,
            }) {
                bail!(
                    "evict chunk for request {} at ({}, {}) was rejected: {reason}",
                    purge.request_id,
                    purge.log_index,
                    purge.part
                );
            }
        }
        Ok(proposed)
    }

    /// One step of removing this member's copies of evicted events, which runs on every member,
    /// not only the leader. See [`EventSorcererNode::clean_up_evicted_copies`].
    pub async fn clean_up_once(&self) -> anyhow::Result<()> {
        self.node.clean_up_evicted_copies().await
    }

    /// Run passes forever, one every `interval`, each with a cleanup step
    /// ([`Self::clean_up_once`]).
    ///
    /// Polls rather than being woken: `TtlManager` has no wake mechanism either, and a pass that
    /// finds no ongoing purge is one indexed read. A follower's pass fails with
    /// `ForwardToLeader` whenever a purge is ongoing; that is routine and logged at debug. The
    /// cleanup step runs first, and its failure does not skip the pass.
    pub async fn run(self, interval: Duration) {
        let mut consecutive_failures = 0u32;
        let mut cleanup_failures = 0u32;
        loop {
            tokio::time::sleep(interval).await;
            match self.clean_up_once().await {
                Ok(()) => cleanup_failures = 0,
                Err(e) => {
                    cleanup_failures += 1;
                    tracing::warn!(
                        group = %self.node.group_id,
                        error = %e,
                        consecutive_failures = cleanup_failures,
                        "cleanup of evicted events' copies failed; copies may remain on this \
                         member"
                    );
                }
            }
            match self.run_once().await {
                Ok(_) => consecutive_failures = 0,
                Err(e) if is_not_leader(&e) => {
                    consecutive_failures = 0;
                    tracing::debug!("evict pass skipped: not the leader");
                }
                Err(e) => {
                    consecutive_failures += 1;
                    tracing::warn!(
                        error = %e,
                        consecutive_failures,
                        "evict pass failed; ongoing purges are not advancing"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthesized_ids_are_version_8_and_distinct_per_position() {
        let positions = [
            (0, 0),
            (0, 1),
            (1, 0),
            (15, 0),
            (16, 0),
            (0x0123_4567_89AB_CDEF, 7),
            (u64::MAX, u32::MAX),
            (u64::MAX, u32::MAX - 1),
            (u64::MAX - 1, u32::MAX),
        ];
        let mut ids = std::collections::BTreeSet::new();
        for (log_index, part) in positions {
            let id = synthesized_id(log_index, part);
            let parsed = uuid::Uuid::parse_str(&id).expect("a UUID");
            assert_eq!(parsed.get_version_num(), 8, "{id}");
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122, "{id}");
            assert!(ids.insert(id), "({log_index}, {part}) collided");
        }
        assert_eq!(synthesized_id(3, 4), synthesized_id(3, 4));
    }

    #[test]
    fn a_chunk_bound_is_clamped_like_a_ttl_chunks() {
        let decode = |max: &str| {
            EvictChunkBody::decode(
                format!(
                    r#"{{"request":"r","start_of_chain":"s","events_caused_via_link":"k","max_events":{max}}}"#
                )
                .as_bytes(),
            )
            .expect("decode")
            .max_events
        };
        assert_eq!(decode("0"), 1);
        assert_eq!(decode("18446744073709551615"), MAX_MAX_EVENTS);
        assert_eq!(decode("5"), 5);
    }

    #[test]
    fn a_request_body_needs_both_fields() {
        assert!(EvictRequestBody::decode(br#"{"start_of_chain":"a"}"#).is_err());
        assert!(EvictRequestBody::decode(b"not json").is_err());
        assert_eq!(
            EvictRequestBody::decode(
                br#"{"start_of_chain":"a","events_caused_via_link":"physical"}"#
            ),
            Ok(EvictRequestBody::new("a", "physical"))
        );
    }
}
