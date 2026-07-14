mod admin;
mod client;
mod raft;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::Json;
use axum::Router;
use embedded_sdk::EventSorcererNode;
use serde::Serialize;

/// One HTTP surface for RAFT peer traffic, admin operations, and the client harness — per the
/// issue's resolution, not three separate servers/ports.
pub fn router(node: Arc<EventSorcererNode>) -> Router {
    Router::new()
        .merge(raft::router())
        .merge(admin::router())
        .merge(client::router())
        .with_state(node)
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
