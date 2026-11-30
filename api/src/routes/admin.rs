use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::State;
use axum::http::header::LOCATION;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::error::ChangeMembershipError;
use openraft::error::ClientWriteError;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use serde::Deserialize;
use uuid::Uuid;

const ADD_LEARNER: &str = "/cluster/add-learner";
const CHANGE_MEMBERSHIP: &str = "/cluster/change-membership";

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/cluster/init", post(init))
        .route(ADD_LEARNER, post(add_learner))
        .route(CHANGE_MEMBERSHIP, post(change_membership))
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
) -> Result<Json<()>, Response> {
    let peer = Node::new(req.base_url).map_err(|e| (StatusCode::BAD_REQUEST, e).into_response())?;
    node.add_learner(req.id, peer.into_base_url())
        .await
        .map(Json)
        .map_err(|e| membership_refusal(ADD_LEARNER, e))
}

async fn change_membership(
    State(node): State<Arc<EventSorcererNode>>,
    Json(members): Json<BTreeSet<Uuid>>,
) -> Result<Json<()>, Response> {
    node.change_membership(members)
        .await
        .map(Json)
        .map_err(|e| membership_refusal(CHANGE_MEMBERSHIP, e))
}

/// Maps a failed `add-learner` or `change-membership` to a status, the way `init` maps its own
/// errors. `route` is the path that failed; a redirect repeats it on the leader.
///
/// - A member set that openraft cannot apply (an id that is not a learner, or no ids at all) is
///   the client's mistake: 400.
/// - Only the leader can change the membership. A node that knows the leader's address answers
///   307, so the client repeats the same POST there. This assumes that the leader serves the
///   admin routes at the root of the origin of its RAFT `base_url`, as `api` does. A node that
///   knows no leader address answers 503, because the request can succeed once there is one.
///   Both bodies carry openraft's text, which names the leader when there is one.
/// - Anything else, including a membership change that is still in progress, stays a 500.
fn membership_refusal(route: &str, e: anyhow::Error) -> Response {
    let text = e.to_string();
    if let Some(RaftError::APIError(err)) =
        e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
    {
        match err {
            ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::EmptyMembership(_)
                | ChangeMembershipError::LearnerNotFound(_),
            ) => {
                tracing::info!(route, error = %text, "membership change refused");
                return (StatusCode::BAD_REQUEST, text).into_response();
            }
            ClientWriteError::ForwardToLeader(forward) => {
                tracing::info!(route, error = %text, "membership change sent to a non-leader");
                let leader_url = forward
                    .leader_node
                    .as_ref()
                    .and_then(|leader| leader.base_url().join(route).ok());
                return match leader_url {
                    Some(url) => (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(LOCATION, url.to_string())],
                        text,
                    )
                        .into_response(),
                    None => (StatusCode::SERVICE_UNAVAILABLE, text).into_response(),
                };
            }
            ClientWriteError::ChangeMembershipError(ChangeMembershipError::InProgress(_)) => {}
        }
    }
    tracing::warn!(route, error = %text, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, text).into_response()
}

async fn metrics(
    State(node): State<Arc<EventSorcererNode>>,
) -> Json<openraft::RaftMetrics<Uuid, Node>> {
    Json(node.metrics())
}
