//! RAFT peer RPCs — plain HTTP POST, correlated request/response, no WebSocket (per
//! `resolved-019f5ccf-...-raft-tmprocs-three-member-setup.md`'s "HTTP as the wire protocol"
//! decision).
//!
//! `raft_router` has no opinion on router/port topology, mount prefix, or auth — it returns a
//! standalone, already-stateful `Router` that a caller `.nest()`s wherever it likes (a shared
//! router, a dedicated listener, behind mTLS, whatever), one call per group. Routes are declared
//! relative (`/append`, not `/raft/append`) so the caller's own `.nest(prefix, ...)` supplies
//! the prefix — this crate never assumes what that prefix is, or that it's the same across
//! peers (see `issue-019f628c-...-sdk-mountable-raft-router.md`'s Grill Log).
//!
//! `append` and `snapshot` take the framed body that [`crate::network::frame`] describes;
//! `vote` takes JSON. A body that does not frame correctly is answered with 400, which the
//! sender's `send_rpc` reports to openraft as a network error.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::Json;
use axum::Router;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::InstallSnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;

use crate::network::frame;
use crate::network::frame::FrameError;
use crate::EventSorcererNode;

fn bad_frame(rpc: &'static str) -> impl FnOnce(FrameError) -> (StatusCode, String) {
    move |e| {
        tracing::warn!(rpc, error = %e, "rejected a peer request that does not frame");
        (StatusCode::BAD_REQUEST, format!("{rpc}: {e}"))
    }
}

pub fn raft_router(node: Arc<EventSorcererNode>) -> Router {
    Router::new()
        .route("/append", post(append))
        .route("/vote", post(vote))
        .route("/snapshot", post(snapshot))
        .with_state(node)
}

async fn append(
    State(node): State<Arc<EventSorcererNode>>,
    body: Bytes,
) -> Result<
    Json<Result<AppendEntriesResponse<uuid::Uuid>, openraft::error::RaftError<uuid::Uuid>>>,
    (StatusCode, String),
> {
    let req = frame::decode_append(body).map_err(bad_frame("append"))?;
    Ok(Json(node.raft.append_entries(req).await))
}

async fn vote(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<VoteRequest<uuid::Uuid>>,
) -> Json<Result<VoteResponse<uuid::Uuid>, openraft::error::RaftError<uuid::Uuid>>> {
    Json(node.raft.vote(req).await)
}

async fn snapshot(
    State(node): State<Arc<EventSorcererNode>>,
    body: Bytes,
) -> Result<
    Json<
        Result<
            InstallSnapshotResponse<uuid::Uuid>,
            openraft::error::RaftError<uuid::Uuid, openraft::error::InstallSnapshotError>,
        >,
    >,
    (StatusCode, String),
> {
    let req = frame::decode_snapshot(body).map_err(bad_frame("snapshot"))?;
    Ok(Json(node.raft.install_snapshot(req).await))
}
