//! Client harness — plain HTTP, no WebSocket. There is no push channel yet, so the integration
//! test (and a human with `curl`) polls `GET /client/{group}/read`, which serves the demuxed
//! event store rather than the entries it was demuxed from.
//!
//! `POST /client/{group}/write` publishes exactly as `POST /events/v1/{group}` does, through
//! `events::publish`, and differs only in answering with JSON rather than `multipart/mixed`. It
//! stays as the harness that `api/tests/` reads until it is retired.

use std::sync::Arc;

use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::types::AppResponse;
use event_sorcerer_sdk::types::Outcome;
use serde::Serialize;

use super::events;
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
    event_kinds: Option<Arc<EventKindAllowList>>,
) -> Router<Groups> {
    let write_route = post(
        move |GroupNode(node): GroupNode, headers: HeaderMap, body: Bytes| {
            let event_kinds = event_kinds.clone();
            async move {
                events::publish(
                    &node,
                    event_kinds.as_deref(),
                    &headers,
                    &body,
                    "client/write",
                )
                .await
                .map(|published| Json(WriteResponseBody::from(published.response)))
            }
        },
    );
    Router::new()
        .route(
            "/client/:group/write",
            write_route.layer(events::body_limit(max_bundle_bytes)),
        )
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

async fn read(GroupNode(node): GroupNode) -> Result<Json<Vec<StoredEvent>>, (StatusCode, String)> {
    respond("client/read", node.read_events().await)
}
