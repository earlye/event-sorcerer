//! RAFT peer RPCs — plain HTTP POST, correlated request/response, no WebSocket (see the
//! issue's Grill Log for why).

use std::sync::Arc;

use axum::extract::State;
use axum::routing::post;
use axum::Json;
use axum::Router;
use embedded_sdk::EventSorcererNode;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::InstallSnapshotRequest;
use openraft::raft::InstallSnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/raft/append", post(append))
        .route("/raft/vote", post(vote))
        .route("/raft/snapshot", post(snapshot))
}

async fn append(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<AppendEntriesRequest<embedded_sdk::TypeConfig>>,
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
    Json(req): Json<InstallSnapshotRequest<embedded_sdk::TypeConfig>>,
) -> Json<
    Result<
        InstallSnapshotResponse<uuid::Uuid>,
        openraft::error::RaftError<uuid::Uuid, openraft::error::InstallSnapshotError>,
    >,
> {
    Json(node.raft.install_snapshot(req).await)
}
