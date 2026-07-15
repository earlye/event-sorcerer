mod admin;
mod client;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::EventSorcererNode;
use serde::Serialize;

/// Where this instance mounts `event_sorcerer_sdk::raft_router`'s peer-RPC routes by default. Purely
/// `api`'s own choice — the SDK has no opinion on it (see the issue's Grill Log) — and every
/// peer's `Node.base_url` must actually match wherever that peer chose to mount, which need not
/// be this constant.
pub const DEFAULT_RAFT_PREFIX: &str = "/raft";

/// One HTTP surface for RAFT peer traffic, admin operations, and the client harness — per the
/// issue's resolution, not three separate servers/ports. `raft_prefix` is `api`'s own choice of
/// where to `.nest()` the SDK's peer-RPC routes; the SDK itself is agnostic to it.
pub fn router(node: Arc<EventSorcererNode>, raft_prefix: &str) -> Router {
    Router::new()
        .merge(admin::router())
        .merge(client::router())
        .with_state(node.clone())
        .nest(raft_prefix, event_sorcerer_sdk::raft_router(node))
}

/// Shared admin/client-route response mapping: unlike `Json<Result<T, String>>` (which axum
/// always serves as HTTP 200 regardless of whether the wrapped value is `Ok` or `Err`), this
/// maps a failed operation to a non-2xx status so HTTP-status-based monitoring and load
/// balancer health checks see it as the failure it is, and logs it server-side so there's an
/// audit trail beyond whatever the caller does with the response body.
pub(crate) fn respond<T: Serialize>(
    op: &str,
    result: anyhow::Result<T>,
) -> Result<Json<T>, (StatusCode, String)> {
    match result {
        Ok(v) => Ok(Json(v)),
        Err(e) => {
            tracing::warn!(operation = op, error = %e, "request failed");
            Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        }
    }
}
