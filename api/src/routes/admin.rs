use std::collections::BTreeMap;
use std::collections::BTreeSet;

use axum::body::Bytes;
use axum::http::header::CONTENT_TYPE;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::Bootstrapped;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::client::submission_error;
use super::message_from_request;
use super::respond;
use super::GroupNode;
use super::Groups;
use super::WriteResponseBody;

pub fn router() -> Router<Groups> {
    Router::new()
        .route("/cluster/:group/init", post(init))
        .route("/cluster/:group/add-learner", post(add_learner))
        .route("/cluster/:group/change-membership", post(change_membership))
        .route("/cluster/:group/metrics", get(metrics))
}

#[derive(Serialize)]
struct InitResponse {
    /// `false` when the group already existed on this node, in which case nothing was done and
    /// no bundle was submitted.
    initialized: bool,
    /// What became of the bootstrap bundle's parts, when one was sent and submitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    bundle: Option<WriteResponseBody>,
}

/// Creates the group. The body picks the member set and the bootstrap bundle, by its
/// `Content-Type`:
///
/// - **`multipart/x-es-bundle`**: the group's bootstrap bundle
///   (`docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`), and this node alone as
///   the first member. Grow the group afterwards with `add-learner` and `change-membership`.
/// - **Anything else**: a JSON list of `(id, url)` member pairs, which initializes with that full
///   member set directly; an empty body or an empty list means this node alone. Both are valid
///   per openraft's own `initialize()` semantics (see `EventSorcererNode::bootstrap`'s doc
///   comment).
///
/// The bundle is decoded and checked before anything is initialized, so a file that fails to
/// decode or names another group creates nothing. It is submitted only when this call actually
/// created the group, and each part's outcome is in the response.
///
/// When this node already holds state for the group, the call does nothing. Unlike
/// `crate::spawn_bootstrap`, it does not ask the group's other members first, so calling it on
/// a member whose storage was wiped creates a second group with the same id
/// (`docs/adr/0007-group-creation-requires-peer-agreement.md`).
async fn init(
    GroupNode(node): GroupNode,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<InitResponse>, (StatusCode, String)> {
    let bad_request = |e: String| (StatusCode::BAD_REQUEST, e);
    let is_bundle = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| {
            media
                .trim()
                .eq_ignore_ascii_case(bundle::ENVELOPE_MEDIA_TYPE)
        });

    let mut members = BTreeMap::new();
    let message = if is_bundle {
        Some(message_from_request(&headers, &body).map_err(bad_request)?)
    } else {
        let req: Vec<(Uuid, url::Url)> = if body.is_empty() {
            Vec::new()
        } else {
            serde_json::from_slice(&body)
                .map_err(|e| bad_request(format!("expected a JSON list of [id, url]: {e}")))?
        };
        for (id, base_url) in req {
            members.insert(id, Node::new(base_url).map_err(bad_request)?);
        }
        None
    };
    if members.is_empty() {
        let (id, n) = node.self_as_member();
        members.insert(id, n);
    }
    let bundle = message
        .as_deref()
        .map(|message| crate::bootstrap_bundle(message, node.group_id))
        .transpose()
        .map_err(|e| bad_request(format!("{e:#}")))?;

    let created = match node.bootstrap(members).await {
        Ok(created) => created,
        Err(e) => {
            // NotInMembers means the given member set doesn't include this node — a client
            // config error (a typo'd id, an incomplete member list), not a server fault.
            if let Some(RaftError::APIError(InitializeError::NotInMembers(_))) =
                e.downcast_ref::<RaftError<NodeId, InitializeError<NodeId, Node>>>()
            {
                tracing::info!(error = %e, "cluster/init: this node is not in the given member set");
                return Err(bad_request(e.to_string()));
            }
            tracing::warn!(operation = "cluster/init", error = %e, "request failed");
            return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }
    };
    if created == Bootstrapped::AlreadyInitialized {
        return Ok(Json(InitResponse {
            initialized: false,
            bundle: None,
        }));
    }
    let submitted = match bundle {
        None => None,
        Some(bundle) => {
            let response = crate::submit_bootstrap_bundle(&node, bundle)
                .await
                .map_err(|e| {
                    let (status, reason) = submission_error("cluster/init", e);
                    (
                        status,
                        format!("{}: {reason}", crate::bundle_not_submitted(node.group_id)),
                    )
                })?;
            for part in &response.parts {
                if let Outcome::Rejected(reason) = &part.outcome {
                    tracing::warn!(
                        group = %node.group_id,
                        part = part.part,
                        %reason,
                        "cluster/init: the group was created, but a bootstrap bundle part was rejected"
                    );
                }
            }
            Some(response.into())
        }
    };
    Ok(Json(InitResponse {
        initialized: true,
        bundle: submitted,
    }))
}

#[derive(Deserialize)]
struct AddLearnerReq {
    id: Uuid,
    base_url: url::Url,
}

async fn add_learner(
    GroupNode(node): GroupNode,
    Json(req): Json<AddLearnerReq>,
) -> Result<Json<()>, (StatusCode, String)> {
    let peer = Node::new(req.base_url).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    respond(
        "cluster/add-learner",
        node.add_learner(req.id, peer.into_base_url()).await,
    )
}

async fn change_membership(
    GroupNode(node): GroupNode,
    Json(members): Json<BTreeSet<Uuid>>,
) -> Result<Json<()>, (StatusCode, String)> {
    respond(
        "cluster/change-membership",
        node.change_membership(members).await,
    )
}

async fn metrics(GroupNode(node): GroupNode) -> Json<openraft::RaftMetrics<Uuid, Node>> {
    Json(node.metrics())
}
