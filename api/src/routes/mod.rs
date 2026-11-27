mod admin;
mod client;
mod events;

use std::sync::Arc;

use axum::extract::DefaultBodyLimit;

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
/// `max_bundle_bytes` bounds the publish route, and only the publish route.
///
/// Three route groups with genuinely different needs, which is why this is not one router-wide
/// layer:
///
/// - **`/client/write`** takes the operator's limit, or none when the flag is unset. This is the
///   ingress the limit is *about*.
/// - **Admin routes** keep axum's 2 MB default. They take small JSON bodies and have nothing to
///   do with bundles, so a router-wide `disable()` would strip their only guard and let one
///   unauthenticated request buffer without bound.
/// - **RAFT peer routes** have their limit removed. A follower must never refuse an entry its
///   leader already accepted: `send_rpc` maps the 413 to a network error, openraft retries
///   forever, the entry never reaches quorum, and every later write queues behind it — a
///   permanent replication stall a restart just replays. The leader's Gate 1 is the real gate,
///   and peer traffic is already inside the deployment's trust boundary. The margin matters more
///   than it looks: `network.rs` sends entries as JSON, and a `Vec<u8>` payload renders as a
///   decimal array at roughly 3-4 bytes on the wire per payload byte, so a 2 MB peer ceiling
///   would start rejecting bundles somewhere around 600 KB.
///
/// Layer placement is load-bearing, not stylistic. `Router::layer` applies only to routes already
/// added, so a layer added before `.nest(...)` silently misses every nested route.
pub fn router(
    node: Arc<EventSorcererNode>,
    raft_prefix: &str,
    max_bundle_bytes: Option<usize>,
) -> Router {
    Router::new()
        .merge(admin::router())
        .merge(client::router(max_bundle_bytes))
        .merge(events::router())
        .with_state(node.clone())
        .nest(
            raft_prefix,
            event_sorcerer_sdk::raft_router(node).layer(DefaultBodyLimit::disable()),
        )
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
