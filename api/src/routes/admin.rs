use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use embedded_sdk::types::Node;
use embedded_sdk::types::NodeId;
use embedded_sdk::EventSorcererNode;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use openraft::BasicNode;
use serde::Deserialize;
use uuid::Uuid;

use super::respond;

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/cluster/init", post(init))
        .route("/cluster/add-learner", post(add_learner))
        .route("/cluster/change-membership", post(change_membership))
        .route("/cluster/metrics", get(metrics))
}

/// Empty body initializes a single-node cluster (this node only); a non-empty list of
/// `(id, addr)` pairs initializes with that full member set directly — both are valid per
/// openraft's own `initialize()` semantics (see `EventSorcererNode::bootstrap`'s doc comment).
async fn init(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<Vec<(Uuid, String)>>,
) -> Result<Json<()>, (StatusCode, String)> {
    let mut members = BTreeMap::new();
    if req.is_empty() {
        let (id, n) = node.self_as_member();
        members.insert(id, n);
    } else {
        for (id, addr) in req {
            members.insert(id, BasicNode { addr });
        }
    }
    match node.bootstrap(members).await {
        Ok(()) => Ok(Json(())),
        Err(e) => {
            // NotInMembers means the given member set doesn't include this node — a client
            // config error (a typo'd id, an incomplete member list), not a server fault.
            if let Some(RaftError::APIError(InitializeError::NotInMembers(_))) =
                e.downcast_ref::<RaftError<NodeId, InitializeError<NodeId, Node>>>()
            {
                tracing::info!(error = %e, "cluster/init: this node is not in the given member set");
                return Err((StatusCode::BAD_REQUEST, e.to_string()));
            }
            tracing::warn!(operation = "cluster/init", error = %e, "request failed");
            Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        }
    }
}

#[derive(Deserialize)]
struct AddLearnerReq {
    id: Uuid,
    addr: String,
}

async fn add_learner(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<AddLearnerReq>,
) -> Result<Json<()>, (StatusCode, String)> {
    respond(
        "cluster/add-learner",
        node.add_learner(req.id, req.addr).await,
    )
}

async fn change_membership(
    State(node): State<Arc<EventSorcererNode>>,
    Json(members): Json<BTreeSet<Uuid>>,
) -> Result<Json<()>, (StatusCode, String)> {
    respond(
        "cluster/change-membership",
        node.change_membership(members).await,
    )
}

async fn metrics(
    State(node): State<Arc<EventSorcererNode>>,
) -> Json<openraft::RaftMetrics<Uuid, BasicNode>> {
    Json(node.metrics())
}
