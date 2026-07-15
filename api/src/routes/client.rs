//! Client harness — plain HTTP, no WebSocket. This milestone's toy state machine has no real
//! event-subscribe feature yet, so the integration test (and a human with `curl`) polls
//! `GET /client/read` rather than watching a push channel.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;
use serde::Deserialize;
use serde::Serialize;

use super::respond;

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/client/write", post(write))
        .route("/client/read", get(read))
}

#[derive(Deserialize)]
struct WriteRequest {
    payload: Vec<u8>,
}

#[derive(Serialize)]
struct WriteResponseBody {
    log_index: u64,
}

async fn write(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<WriteRequest>,
) -> Result<Json<WriteResponseBody>, (StatusCode, String)> {
    match node.submit(req.payload).await {
        Ok(r) => Ok(Json(WriteResponseBody {
            log_index: r.log_index,
        })),
        Err(e) => {
            // A write landing on a non-leader is routine, expected traffic in a healthy
            // multi-node cluster — not a server fault. Map it to 503 (retry elsewhere) rather
            // than the general 500 `respond()` uses, so HTTP-status-based monitoring doesn't
            // see ordinary follower traffic as a failure, and so callers get a status they can
            // sensibly retry on.
            if let Some(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) =
                e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
            {
                tracing::info!(leader = ?fwd.leader_id, "client/write: not the leader");
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("not the leader; forward to: {:?}", fwd.leader_node),
                ));
            }
            tracing::warn!(operation = "client/write", error = %e, "request failed");
            Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        }
    }
}

async fn read(
    State(node): State<Arc<EventSorcererNode>>,
) -> Result<Json<Vec<(u64, Vec<u8>)>>, (StatusCode, String)> {
    respond("client/read", node.read_applied().await)
}
