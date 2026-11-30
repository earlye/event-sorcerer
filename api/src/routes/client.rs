//! Client harness — plain HTTP, no WebSocket. There is no push channel yet, so the integration
//! test (and a human with `curl`) polls `GET /client/read`, which serves the demuxed event store
//! rather than the entries it was demuxed from.
//!
//! `POST /client/write` takes a **bundle**: the request's `es-*` headers and raw body, exactly
//! as `POST /events/v1/{group}` eventually will. It is still the toy harness — group scoping and
//! the real route shape belong to `events-api` — but the wire format is no longer a placeholder.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::DefaultBodyLimit;
use axum::extract::State;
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

/// The body limit is attached to the write route alone, not to the whole router: `/client/read`
/// takes no body, and a router-wide layer would either miss later-added routes or strip the
/// default guard from routes that have nothing to do with bundles (see `routes::router`).
///
/// With no `event_kinds` the write route is the plain handler, so leaving the allow-list out
/// adds nothing to the write path.
pub fn router(
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<EventKindAllowList>,
) -> Router<Arc<EventSorcererNode>> {
    let limit = match max_bundle_bytes {
        Some(max) => DefaultBodyLimit::max(max),
        None => DefaultBodyLimit::disable(),
    };
    let write_route = match event_kinds {
        None => post(write),
        Some(kinds) => {
            let kinds = Arc::new(kinds);
            post(
                move |State(node): State<Arc<EventSorcererNode>>,
                      headers: HeaderMap,
                      body: Bytes| {
                    let kinds = Arc::clone(&kinds);
                    async move { write_allowed(node, &kinds, headers, body).await }
                },
            )
        }
    };
    Router::new()
        .route("/client/write", write_route.layer(limit))
        .route("/client/read", get(read))
}

#[derive(Serialize)]
struct WriteResponseBody {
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
/// and then discarded on the wrapped path. And handing `submit` the composed bytes is what
/// applies the raw-size cap, which exists precisely because `decode` discards a multipart
/// preamble and epilogue.
fn message_from_request(headers: &HeaderMap, body: &Bytes) -> Result<Vec<u8>, String> {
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

async fn write(
    State(node): State<Arc<EventSorcererNode>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<WriteResponseBody>, (StatusCode, String)> {
    let message = message_from_request(&headers, &body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("bundle rejected: {e}")))?;

    node.submit(message)
        .await
        .map(|r| Json(r.into()))
        .map_err(submit_error)
}

/// [`write`] with the event-kind allow-list in front of it. The bundle is decoded once, checked,
/// and handed to `submit_bundle`, so the check costs no second decode.
async fn write_allowed(
    node: Arc<EventSorcererNode>,
    kinds: &EventKindAllowList,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<WriteResponseBody>, (StatusCode, String)> {
    let message = message_from_request(&headers, &body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("bundle rejected: {e}")))?;

    let bundle = node
        .decode_submission(&message)
        .map_err(|e| submit_error(e.into()))?;
    if let Err(report) = kinds.check(&bundle) {
        tracing::info!(error = %report, "client/write: event kind not allowed");
        return Err((StatusCode::BAD_REQUEST, report.to_string()));
    }
    node.submit_bundle(bundle)
        .await
        .map(|r| Json(r.into()))
        .map_err(submit_error)
}

fn submit_error(e: anyhow::Error) -> (StatusCode, String) {
    // A write landing on a non-leader is routine, expected traffic in a healthy multi-node
    // cluster — not a server fault. Map it to 503 (retry elsewhere) rather than the general 500
    // `respond()` uses, so HTTP-status-based monitoring doesn't see ordinary follower traffic as
    // a failure, and so callers get a status they can sensibly retry on.
    if let Some(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) =
        e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
    {
        tracing::info!(leader = ?fwd.leader_id, "client/write: not the leader");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not the leader; forward to: {:?}", fwd.leader_node),
        );
    }
    // A Gate 1 rejection is the caller's bug, not the server's: 400, with the aggregated report
    // naming every problem rather than only the first.
    if e.downcast_ref::<RejectionReport>().is_some() {
        tracing::info!(error = %e, "client/write: rejected at gate 1");
        return (StatusCode::BAD_REQUEST, e.to_string());
    }
    tracing::warn!(operation = "client/write", error = %e, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

async fn read(
    State(node): State<Arc<EventSorcererNode>>,
) -> Result<Json<Vec<StoredEvent>>, (StatusCode, String)> {
    respond("client/read", node.read_events().await)
}
