//! Client harness — plain HTTP, no WebSocket. There is no push channel yet, so the integration
//! test (and a human with `curl`) polls `GET /client/{group}/read`, which serves the demuxed
//! event store rather than the entries it was demuxed from.
//!
//! `POST /client/{group}/write` takes a **bundle**: the request's `es-*` headers and raw body,
//! exactly as `POST /events/v1/{group}` eventually will. It is still the toy harness — the real
//! route shape belongs to `events-api` — but the wire format is no longer a placeholder. The
//! `{group}` segment is forced rather than chosen: with one node per group there is no single
//! node for an unscoped route to bind to.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::DefaultBodyLimit;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::validate::RejectionReport;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::types::AppResponse;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;
use serde::Serialize;

use super::respond;
use super::EventKindAllowList;
use super::GroupNode;
use super::Groups;

/// The body limit is attached to the write route alone, not to the whole router: the read route
/// takes no body, and a router-wide layer would either miss later-added routes or strip the
/// default guard from routes that have nothing to do with bundles (see `routes::router`).
///
/// With no `event_kinds`, the write route skips the allow-list check and accepts every kind.
pub fn router(
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<EventKindAllowList>,
) -> Router<Groups> {
    let limit = match max_bundle_bytes {
        Some(max) => DefaultBodyLimit::max(max),
        None => DefaultBodyLimit::disable(),
    };
    let event_kinds = event_kinds.map(Arc::new);
    let write_route = post(
        move |GroupNode(node): GroupNode, headers: HeaderMap, body: Bytes| {
            let event_kinds = event_kinds.clone();
            async move { write(node, event_kinds.as_deref(), headers, body).await }
        },
    );
    Router::new()
        .route("/client/:group/write", write_route.layer(limit))
        .route("/client/:group/read", get(read))
}

/// What became of each part of a submitted bundle, as JSON.
#[derive(Serialize)]
pub struct WriteResponseBody {
    index: u64,
    parts: Vec<PartOutcomeBody>,
}

#[derive(Serialize)]
struct PartOutcomeBody {
    part: u32,
    outcome: &'static str,
    /// Present only for a rejection, carrying why.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

impl From<AppResponse> for WriteResponseBody {
    fn from(response: AppResponse) -> Self {
        Self {
            index: response.index,
            parts: response
                .parts
                .into_iter()
                .map(|p| match p.outcome {
                    // Mapped explicitly rather than via `{:?}`: `Debug` output is Rust-escaped,
                    // not meant for clients, and would change with the enum's own shape.
                    Outcome::Applied => PartOutcomeBody {
                        part: p.part,
                        outcome: "applied",
                        reason: None,
                    },
                    Outcome::Duplicate => PartOutcomeBody {
                        part: p.part,
                        outcome: "duplicate",
                        reason: None,
                    },
                    Outcome::Rejected(reason) => PartOutcomeBody {
                        part: p.part,
                        outcome: "rejected",
                        reason: Some(reason),
                    },
                })
                .collect(),
        }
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
/// and then discarded on the wrapped path. And handing `decode_submission` the composed bytes is what
/// applies the raw-size cap, which exists precisely because `decode` discards a multipart
/// preamble and epilogue.
pub(crate) fn message_from_request(headers: &HeaderMap, body: &Bytes) -> Result<Vec<u8>, String> {
    let mut collected = Headers::new();
    for (name, value) in headers {
        let name = name.as_str();
        if !name.starts_with("es-") && name != "content-type" {
            continue;
        }
        let value = value
            .to_str()
            .map_err(|_| format!("header {name} is not valid ASCII; percent-encode it"))?;
        collected.push(name, value);
    }
    Ok(bundle::compose_message(&collected, body))
}

/// Decodes the bundle once, checks it against `event_kinds` when there is one, and hands the
/// decoded bundle to `submit_bundle`, so the check costs no second decode.
async fn write(
    node: Arc<EventSorcererNode>,
    event_kinds: Option<&EventKindAllowList>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<WriteResponseBody>, (StatusCode, String)> {
    let message = message_from_request(&headers, &body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("bundle rejected: {e}")))?;

    let bundle = node.decode_submission(&message).map_err(rejected)?;
    if let Some(kinds) = event_kinds {
        kinds.check(&bundle).map_err(rejected)?;
    }
    node.submit_bundle(bundle)
        .await
        .map(|r| Json(r.into()))
        .map_err(|e| submission_error("client/write", e))
}

/// A refused bundle is the caller's bug, not the server's: 400, with the report as the body.
/// The size and part limits, the decoder, the allow-list and Gate 1 all refuse this way.
fn rejected(report: RejectionReport) -> (StatusCode, String) {
    tracing::info!(error = %report, "client/write: bundle rejected");
    (StatusCode::BAD_REQUEST, report.to_string())
}

/// The status a failed submission answers with. Shared with `/cluster/{group}/init`, which
/// submits a bootstrap bundle.
pub(crate) fn submission_error(op: &str, e: anyhow::Error) -> (StatusCode, String) {
    // A write landing on a non-leader is routine, expected traffic in a healthy multi-node
    // cluster — not a server fault. Map it to 503 (retry elsewhere) rather than the general 500
    // `respond()` uses, so HTTP-status-based monitoring doesn't see ordinary follower traffic as
    // a failure, and so callers get a status they can sensibly retry on.
    if let Some(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) =
        e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
    {
        tracing::info!(operation = op, leader = ?fwd.leader_id, "not the leader");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not the leader; forward to: {:?}", fwd.leader_node),
        );
    }
    // A Gate 1 rejection is the caller's bug, not the server's: 400, with the aggregated report
    // naming every problem rather than only the first.
    if e.downcast_ref::<RejectionReport>().is_some() {
        tracing::info!(operation = op, error = %e, "rejected at gate 1");
        return (StatusCode::BAD_REQUEST, e.to_string());
    }
    tracing::warn!(operation = op, error = %e, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

async fn read(GroupNode(node): GroupNode) -> Result<Json<Vec<StoredEvent>>, (StatusCode, String)> {
    respond("client/read", node.read_events().await)
}
