use std::collections::BTreeMap;
use std::collections::BTreeSet;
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
use openraft::error::InitializeError;
use openraft::error::RaftError;
use serde::Deserialize;
use uuid::Uuid;

use super::respond;

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/cluster/init", post(init))
        .route("/cluster/add-learner", post(add_learner))
        .route("/cluster/remove-voters", post(remove_voters))
        .route("/cluster/promote-learners", post(promote_learners))
        .route("/cluster/metrics", get(metrics))
}

/// Empty body initializes a single-node cluster (this node only); a non-empty list of
/// `(id, url::Url)` pairs initializes with that full member set directly — both are valid per
/// openraft's own `initialize()` semantics (see `EventSorcererNode::bootstrap`'s doc comment).
async fn init(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<Vec<(Uuid, url::Url)>>,
) -> Result<Json<()>, (StatusCode, String)> {
    let mut members = BTreeMap::new();
    if req.is_empty() {
        let (id, n) = node.self_as_member();
        members.insert(id, n);
    } else {
        for (id, base_url) in req {
            let member = Node::new(base_url).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
            members.insert(id, member);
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
    base_url: url::Url,
}

async fn add_learner(
    State(node): State<Arc<EventSorcererNode>>,
    Json(req): Json<AddLearnerReq>,
) -> Result<Json<()>, (StatusCode, String)> {
    let peer = Node::new(req.base_url).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    respond(
        "cluster/add-learner",
        node.add_learner(req.id, peer.into_base_url()).await,
    )
}

/// Takes a JSON array of voter ids to remove, and responds with the voter set after the change.
/// An id that is not a voter is skipped, so a retry after a lost reply gets a 200 again. A
/// mistyped id also gets a 200, and the response still lists the voter that was meant. An empty
/// array is a 400.
///
/// A request (including a retry) that arrives while an earlier membership change is still being
/// committed gets a 500; retry until it returns 200. If an earlier change was interrupted,
/// `/cluster/metrics` shows two configs, and a retry completes the change. Send every retry to the
/// current leader, which `current_leader` in `/cluster/metrics` names on any member. A former
/// leader that removed its own id is no longer the leader and may not know the new one.
async fn remove_voters(
    State(node): State<Arc<EventSorcererNode>>,
    Json(ids): Json<BTreeSet<Uuid>>,
) -> Result<Json<BTreeSet<Uuid>>, (StatusCode, String)> {
    require_ids(&ids)?;
    let result = node.remove_voters(ids.clone()).await;
    log_voter_change("cluster/remove-voters", &ids, &result);
    respond("cluster/remove-voters", result)
}

/// Takes a JSON array of learner ids to promote, and responds with the voter set after the
/// change. An id that is already a voter is skipped, so a retry after a lost reply gets a 200
/// again. An id that is neither a learner nor a voter fails the whole request. An empty array is
/// a 400.
///
/// A request (including a retry) that arrives while an earlier membership change is still being
/// committed gets a 500; retry until it returns 200. If an earlier change was interrupted,
/// `/cluster/metrics` shows two configs, and a retry completes the change. Send every retry to the
/// current leader, which `current_leader` in `/cluster/metrics` names on any member.
async fn promote_learners(
    State(node): State<Arc<EventSorcererNode>>,
    Json(ids): Json<BTreeSet<Uuid>>,
) -> Result<Json<BTreeSet<Uuid>>, (StatusCode, String)> {
    require_ids(&ids)?;
    let result = node.promote_learners(ids.clone()).await;
    log_voter_change("cluster/promote-learners", &ids, &result);
    respond("cluster/promote-learners", result)
}

fn log_voter_change(op: &str, requested: &BTreeSet<Uuid>, result: &anyhow::Result<BTreeSet<Uuid>>) {
    if let Ok(voters) = result {
        tracing::info!(
            operation = op,
            ?requested,
            ?voters,
            "voter change committed"
        );
    }
}

fn require_ids(ids: &BTreeSet<Uuid>) -> Result<(), (StatusCode, String)> {
    if ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "the request must name at least one member id".to_string(),
        ));
    }
    Ok(())
}

async fn metrics(
    State(node): State<Arc<EventSorcererNode>>,
) -> Json<openraft::RaftMetrics<Uuid, Node>> {
    Json(node.metrics())
}
