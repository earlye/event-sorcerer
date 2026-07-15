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

use std::sync::Arc;

use axum::extract::State;
use axum::routing::post;
use axum::Json;
use axum::Router;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::InstallSnapshotRequest;
use openraft::raft::InstallSnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;

use crate::EventSorcererNode;

pub fn raft_router(node: Arc<EventSorcererNode>) -> Router {
    Router::new()
        .route("/append", post(append))
        .route("/vote", post(vote))
        .route("/snapshot", post(snapshot))
        .with_state(node)
}

async fn append(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<AppendEntriesRequest<crate::TypeConfig>>,
) -> Json<Result<AppendEntriesResponse<uuid::Uuid>, openraft::error::RaftError<uuid::Uuid>>> {
    Json(node.raft.append_entries(req).await)
}

async fn vote(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<VoteRequest<uuid::Uuid>>,
) -> Json<Result<VoteResponse<uuid::Uuid>, openraft::error::RaftError<uuid::Uuid>>> {
    Json(node.raft.vote(req).await)
}

async fn snapshot(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<InstallSnapshotRequest<crate::TypeConfig>>,
) -> Json<
    Result<
        InstallSnapshotResponse<uuid::Uuid>,
        openraft::error::RaftError<uuid::Uuid, openraft::error::InstallSnapshotError>,
    >,
> {
    Json(node.raft.install_snapshot(req).await)
}
