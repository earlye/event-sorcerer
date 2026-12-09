//! The publish path: `POST /events/v1/{group}`, and [`publish`], the function that both it and
//! the WebSocket's `publish` documents (`super::ws`) call.
//!
//! The route takes a bundle (the request's `es-*` headers and raw body) and calls [`publish`],
//! which applies the event-kind allow-list and the gates. The route carries the [`body_limit`]
//! layer. It answers with `multipart/mixed`, one part per submitted part, in order, each with
//! an empty body and these headers. A `published` document on the WebSocket carries the same
//! parts ([`published_parts`]).
//!
//! - `es-id`: the submitted part's id.
//! - `es-outcome`: `applied`, `duplicate` or `rejected`.
//! - `es-reason`: why the part was rejected, percent-encoded. Only on `rejected`.
//! - `es-positions`: a one-element array holding the part's position (`bundle::PositionEntry`).
//!   On `applied`, it is where the part landed, and both timestamps are the leader's
//!   `es-ingested-at` stamp. An applied part of a kind that is never stored (a TTL chunk or an
//!   evict chunk, which run their action and are discarded) gets no position, because no read
//!   can return anything at it. On `duplicate`, it is the position of the copy that was already
//!   stored, read back by id after the commit, so that racing duplicate submitters all report the
//!   same position. Dedup is by `es-id` alone, so that copy may sit in a different topic from the
//!   one the duplicate named; the position names the stored copy's own topic. A caller that sends
//!   `es-get-duplicate-position: false` on the outer message skips that read and gets no position
//!   on a duplicate. It is also absent when the stored copy has gone by the time it is read, such
//!   as when it was evicted in between, and when the stored copy has expired and only its
//!   tombstone remains (ADR 0023). Never on `rejected`, including every part of an atomic
//!   bundle that rolled back.
//!
//! The status is 200 whenever the entry committed and its response could be built, even if parts
//! were rejected at Gate 2. If the response cannot be built after the commit, the status is 500
//! and the body names the committed log index. A refusal before anything is proposed (the bundle
//! limits, the allow-list, Gate 1) is a 400, or a 413 for a body over the transport limit, and
//! nothing reaches the RAFT log. A member that is not the leader answers 503.
//!
//! A bundle of projection writes that each bypass consensus is a bypassed write
//! (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`). A write bypasses when
//! its type is registered with `consensus: bypass`, or with `consensus: optional` and the write
//! carries `es-consensus: bypass`
//! (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`). The leader stores a bypassed
//! write without proposing it and answers once it has committed locally, with the same response
//! parts. Like a consensus write, it must go to the leader, and any other member answers 503. On
//! the leader, a bundle that mixes such parts with any other part is a 400 that names the bypass
//! parts, even with `es-atomic: false`, and so is `es-consensus` on a write whose type is not
//! `optional`.
//!
//! `es-get-duplicate-position` stays in the replicated entry, as `es-atomic` does. It is an outer
//! header, so no stored event carries it, and `apply()` ignores it.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::DefaultBodyLimit;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::validate::RejectionReport;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::bundle::PositionEntry;
use event_sorcerer_sdk::types::AppResponse;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;

use super::mixed_response;
use super::EventKindAllowList;
use super::GroupNode;
use super::Groups;

type Rejection = (StatusCode, String);

pub fn router(
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<Arc<EventKindAllowList>>,
) -> Router<Groups> {
    let write_route = post(
        move |GroupNode(node): GroupNode, headers: HeaderMap, body: Bytes| {
            let event_kinds = event_kinds.clone();
            async move { write(node, event_kinds.as_deref(), headers, body).await }
        },
    );
    Router::new().route(
        "/events/v1/:group",
        write_route.layer(body_limit(max_bundle_bytes)),
    )
}

/// The body limit for a publish route: `max_bundle_bytes`, or none at all. See `routes::router`
/// for why it is attached to the publish route alone.
pub(super) fn body_limit(max_bundle_bytes: Option<usize>) -> DefaultBodyLimit {
    match max_bundle_bytes {
        Some(max) => DefaultBodyLimit::max(max),
        None => DefaultBodyLimit::disable(),
    }
}

/// A committed submission, with what the response needs to know about what was sent.
pub(super) struct Published {
    pub response: AppResponse,
    /// Each submitted part, in part order.
    pub submitted: Vec<Submitted>,
    /// The outer message's `es-get-duplicate-position`.
    pub gets_duplicate_position: bool,
}

/// What one submitted part named: its `es-id` and `es-topic`.
pub(super) struct Submitted {
    pub id: String,
    pub topic: String,
}

/// Composes the request's message with [`message_from_request`] and publishes it.
pub(super) async fn publish_request(
    node: &EventSorcererNode,
    event_kinds: Option<&EventKindAllowList>,
    headers: &HeaderMap,
    body: &Bytes,
    op: &str,
) -> Result<Published, Rejection> {
    let message = message_from_request(headers, body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("bundle rejected: {e}")))?;
    publish(node, event_kinds, &message, op).await
}

/// Decodes `message`, a complete MIME message, checks it against `event_kinds` when there is one,
/// and hands the checked submission to `submit_decoded`. The check reuses that one decode. `op`
/// names the route in log lines.
pub(super) async fn publish(
    node: &EventSorcererNode,
    event_kinds: Option<&EventKindAllowList>,
    message: &[u8],
    op: &str,
) -> Result<Published, Rejection> {
    let submission = node
        .decode_submission(message)
        .map_err(|report| rejected(op, report))?;
    let bundle = submission.bundle();
    if let Some(kinds) = event_kinds {
        kinds.check(bundle).map_err(|report| rejected(op, report))?;
    }
    let submitted = bundle
        .parts
        .iter()
        .map(|part| {
            let header = |name| part.headers.get(name).unwrap_or_default().to_string();
            Submitted {
                id: header(bundle::ES_ID),
                topic: header(bundle::ES_TOPIC),
            }
        })
        .collect();
    let gets_duplicate_position = bundle.gets_duplicate_position();
    let response = node
        .submit_decoded(submission)
        .await
        .map_err(|e| submission_error(op, e))?;
    Ok(Published {
        response,
        submitted,
        gets_duplicate_position,
    })
}

async fn write(
    node: Arc<EventSorcererNode>,
    event_kinds: Option<&EventKindAllowList>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Rejection> {
    const OP: &str = "events/write";
    let published = publish_request(&node, event_kinds, &headers, &body, OP).await?;
    let index = published.response.index;
    let parts = published_parts(&node, published, OP).await?;
    mixed_response(&parts).map_err(|e| unbuilt_response(OP, index, e))
}

/// The response parts for a committed submission; see the module doc. A failure to build them
/// is the 500 that says the entry committed.
pub(super) async fn published_parts(
    node: &EventSorcererNode,
    published: Published,
    op: &str,
) -> Result<Vec<Part<'static>>, Rejection> {
    let index = published.response.index;
    outcome_parts(node, published)
        .await
        .map_err(|e| unbuilt_response(op, index, e))
}

/// One response part per submitted part, in order. See the module doc for the headers.
async fn outcome_parts(
    node: &EventSorcererNode,
    published: Published,
) -> anyhow::Result<Vec<Part<'static>>> {
    let Published {
        response,
        submitted,
        gets_duplicate_position,
    } = published;
    if submitted.len() != response.parts.len() {
        anyhow::bail!(
            "{} parts were submitted, but apply() reported {} outcomes",
            submitted.len(),
            response.parts.len()
        );
    }
    let group = node.group_id;
    let mut parts = Vec::with_capacity(submitted.len());
    for (Submitted { id, topic }, outcome) in submitted.into_iter().zip(response.parts) {
        let mut headers = Headers::new();
        headers.push(bundle::ES_ID, id.clone());
        headers.push(bundle::ES_OUTCOME, outcome.outcome.wire_name());
        let position = match outcome.outcome {
            // A kind that applies without being stored (a TTL or evict chunk) has nothing at
            // its position for a reader to fetch, so it reports none.
            Outcome::Applied if !outcome.stored => None,
            Outcome::Applied => {
                let ingested_at = response.ingested_at.ok_or_else(|| {
                    anyhow::anyhow!(
                        "entry {} applied part {} but reported no ingestion stamp",
                        response.index,
                        outcome.part
                    )
                })?;
                Some(own_position(
                    group,
                    response.index,
                    outcome.part,
                    topic,
                    ingested_at,
                ))
            }
            Outcome::Duplicate if gets_duplicate_position => {
                // By id alone, as dedup is: the stored copy may be in another topic.
                node.read_event_by_id(&id).await?.map(|stored| {
                    own_position(
                        group,
                        stored.log_index,
                        stored.part,
                        stored.topic,
                        stored.ingested_at,
                    )
                })
            }
            Outcome::Duplicate => None,
            Outcome::Rejected(reason) => {
                headers.push(bundle::ES_REASON, bundle::percent_encode(&reason));
                None
            }
        };
        if let Some(position) = position {
            headers.push(bundle::ES_POSITIONS, serde_json::to_string(&[position])?);
        }
        parts.push(Part::new(headers, Vec::new()));
    }
    Ok(parts)
}

/// The position an event holds in its own group: both timestamps are the instant it was
/// ingested, since it was observed here first.
pub(super) fn own_position(
    group: GroupId,
    index: u64,
    part: u32,
    topic: String,
    ingested_at: i64,
) -> PositionEntry {
    PositionEntry {
        group,
        index,
        part,
        topic,
        observed_at: ingested_at,
        group_observed_at: ingested_at,
    }
}

/// Assembles the complete MIME message an HTTP request represents.
///
/// A request carries its headers out-of-band from its body; a bundle is one self-contained
/// message. Composing them here gives both shapes one path: a wrapped bundle's `Content-Type`
/// names the envelope and its boundary, so `decode` splits the body into parts; anything else is
/// one event whose `es-*` headers are the request's own.
///
/// Composing rather than decoding the body directly matters for three separate reasons. A
/// conventional multipart `POST` puts the boundary on the request and only delimiters in the
/// body, with no header block inside it — decoding the body alone rejects that outright, which
/// made multi-event bundles unreachable over HTTP. The request's own `es-atomic` was collected
/// and then discarded on the wrapped path. And handing `decode_submission` the composed bytes is
/// what applies the raw-size cap, which exists precisely because `decode` discards a multipart
/// preamble and epilogue.
pub(crate) fn message_from_request(headers: &HeaderMap, body: &Bytes) -> Result<Vec<u8>, String> {
    let mut collected = Headers::new();
    for (name, value) in headers {
        let name = name.as_str();
        if !kept_in_message(name) {
            continue;
        }
        let value = value
            .to_str()
            .map_err(|_| format!("header {name} is not valid ASCII; percent-encode it"))?;
        collected.push(name, value);
    }
    Ok(bundle::compose_message(&collected, body))
}

/// Whether a request header belongs to the message that [`message_from_request`] composes: the
/// `es-*` headers and `Content-Type`. The WebSocket's `publish` keeps the same ones.
pub(super) fn kept_in_message(name: &str) -> bool {
    name.starts_with("es-") || name == bundle::CONTENT_TYPE
}

/// A bundle refused before submission is the caller's bug, not the server's: 400, with the
/// report as the body. The byte and part limits, the decoder, the checks on the bytes as sent
/// (lowercase header names, a matching `content-length`) and the allow-list refuse this way.
/// Gate 1 and the encoded-size check run inside `submit_decoded` and reach the caller through
/// [`submission_error`], also as a 400.
fn rejected(op: &str, report: RejectionReport) -> Rejection {
    tracing::info!(operation = op, error = %report, "bundle rejected");
    (StatusCode::BAD_REQUEST, report.to_string())
}

/// How a 503 from [`submission_error`] for a write that reached a non-leader begins.
/// `crate::metrics::HttpForwarder` matches it to tell a routine leader change from a fault.
pub(crate) const NOT_THE_LEADER: &str = "not the leader";

/// The status a failed submission answers with. Shared with `/cluster/{group}/init`, which
/// submits a bootstrap bundle.
pub(crate) fn submission_error(op: &str, e: anyhow::Error) -> Rejection {
    // A write landing on a non-leader is routine, expected traffic in a healthy multi-node
    // cluster — not a server fault. Map it to 503 (retry elsewhere) rather than a general 500, so
    // HTTP-status-based monitoring doesn't see ordinary follower traffic as a failure, and so
    // callers get a status they can sensibly retry on.
    if let Some(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) =
        e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
    {
        tracing::info!(operation = op, leader = ?fwd.leader_id, "not the leader");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("{NOT_THE_LEADER}; forward to: {:?}", fwd.leader_node),
        );
    }
    // A Gate 1 rejection is the caller's bug, not the server's: 400, with the aggregated report
    // naming every problem rather than only the first.
    if e.downcast_ref::<RejectionReport>().is_some() {
        tracing::info!(operation = op, error = %e, "rejected at gate 1");
        return (StatusCode::BAD_REQUEST, e.to_string());
    }
    internal(op, e)
}

/// The entry committed, but its response could not be built. The server's fault: 500, with a body
/// that tells the caller the entry landed and that resubmitting is safe.
fn unbuilt_response(op: &str, index: u64, e: impl std::fmt::Display) -> Rejection {
    internal(
        op,
        format!(
            "entry {index} committed, but building the publish response failed: {e}; \
             resubmitting is safe, and parts that were applied and are still stored will report \
             `duplicate`"
        ),
    )
}

fn internal(op: &str, e: impl std::fmt::Display) -> Rejection {
    tracing::warn!(operation = op, error = %e, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}
