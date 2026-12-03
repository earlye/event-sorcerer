use std::collections::BTreeMap;
use std::collections::BTreeSet;

use axum::body::Bytes;
use axum::http::header::CONTENT_TYPE;
use axum::http::header::LOCATION;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::node::EvictionCleanup;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::Bootstrapped;
use openraft::error::ChangeMembershipError;
use openraft::error::ClientWriteError;
use openraft::error::InitializeError;
use openraft::error::RaftError;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::events::submission_error;
use super::message_from_request;
use super::GroupNode;
use super::Groups;
use super::WriteResponseBody;

/// The last path segment of the three membership routes, `/cluster/{group}/<action>`.
const ADD_LEARNER: &str = "add-learner";
const REMOVE_VOTERS: &str = "remove-voters";
const PROMOTE_LEARNERS: &str = "promote-learners";

pub fn router() -> Router<Groups> {
    Router::new()
        .route("/cluster/:group/init", post(init))
        .route(&format!("/cluster/:group/{ADD_LEARNER}"), post(add_learner))
        .route(
            &format!("/cluster/:group/{REMOVE_VOTERS}"),
            post(remove_voters),
        )
        .route(
            &format!("/cluster/:group/{PROMOTE_LEARNERS}"),
            post(promote_learners),
        )
        .route("/cluster/:group/metrics", get(metrics))
        .route("/cluster/:group/eviction-cleanup", get(eviction_cleanup))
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
///   the first member. Grow the group afterwards with `add-learner` and `promote-learners`.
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
) -> Result<Json<()>, Response> {
    let peer = Node::new(req.base_url).map_err(|e| (StatusCode::BAD_REQUEST, e).into_response())?;
    node.add_learner(req.id, peer.into_base_url())
        .await
        .map(Json)
        .map_err(|e| membership_refusal(node.group_id, ADD_LEARNER, e))
}

/// Takes a JSON array of voter ids to remove, and responds with the voter set after the change.
/// An id that is not a voter is skipped, so a retry after a lost reply gets a 200 again. A
/// mistyped id also gets a 200, and the response still lists the voter that was meant. An empty
/// array, or one that would remove every voter, is a 400.
///
/// A request (including a retry) that arrives while an earlier membership change is still being
/// committed gets a 500; retry until it returns 200. If an earlier change was interrupted,
/// `/cluster/{group}/metrics` shows two configs, and a retry completes the change. A follower
/// that knows the leader answers 307 to the same route on the leader, so send every retry there,
/// or to the member that `current_leader` in `/cluster/{group}/metrics` names. A former leader
/// that removed its own id is no longer the leader and may not know the new one, so it can
/// answer 503; read `current_leader` from a remaining member instead.
async fn remove_voters(
    GroupNode(node): GroupNode,
    Json(ids): Json<BTreeSet<Uuid>>,
) -> Result<Json<BTreeSet<Uuid>>, Response> {
    require_ids(&ids).map_err(IntoResponse::into_response)?;
    let result = node.remove_voters(ids.clone()).await;
    log_voter_change(node.group_id, REMOVE_VOTERS, &ids, &result);
    result
        .map(Json)
        .map_err(|e| membership_refusal(node.group_id, REMOVE_VOTERS, e))
}

/// Takes a JSON array of learner ids to promote, and responds with the voter set after the
/// change. An id that is already a voter is skipped, so a retry after a lost reply gets a 200
/// again. An id that is neither a learner nor a voter fails the whole request with a 400. An
/// empty array is a 400.
///
/// A request (including a retry) that arrives while an earlier membership change is still being
/// committed gets a 500; retry until it returns 200. If an earlier change was interrupted,
/// `/cluster/{group}/metrics` shows two configs, and a retry completes the change. A follower
/// that knows the leader answers 307 to the same route on the leader, so send every retry there,
/// or to the member that `current_leader` in `/cluster/{group}/metrics` names.
async fn promote_learners(
    GroupNode(node): GroupNode,
    Json(ids): Json<BTreeSet<Uuid>>,
) -> Result<Json<BTreeSet<Uuid>>, Response> {
    require_ids(&ids).map_err(IntoResponse::into_response)?;
    let result = node.promote_learners(ids.clone()).await;
    log_voter_change(node.group_id, PROMOTE_LEARNERS, &ids, &result);
    result
        .map(Json)
        .map_err(|e| membership_refusal(node.group_id, PROMOTE_LEARNERS, e))
}

fn log_voter_change(
    group: GroupId,
    action: &str,
    requested: &BTreeSet<Uuid>,
    result: &anyhow::Result<BTreeSet<Uuid>>,
) {
    if let Ok(voters) = result {
        tracing::info!(
            operation = format!("cluster/{action}"),
            group = %group,
            ?requested,
            ?voters,
            "voter change committed"
        );
    }
}

fn require_ids(ids: &BTreeSet<Uuid>) -> Result<(), (StatusCode, &'static str)> {
    if ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "the request must name at least one member id",
        ));
    }
    Ok(())
}

/// Maps a failed `add-learner`, `remove-voters` or `promote-learners` to a status, the way `init`
/// maps its own errors. `action` is the route's last segment; a redirect repeats the same
/// `/cluster/{group}/{action}` path on the leader.
///
/// - A change that openraft cannot apply (promoting an id that is not a learner, or removing
///   every voter) is the client's mistake: 400.
/// - Only the leader can change the membership. A node that knows the leader's address answers
///   307, so the client repeats the same POST there. This assumes that the leader serves the
///   admin routes at the same scheme, host and port as its RAFT `base_url`, with no path
///   prefix, as `api` does. A node that knows no leader address answers 503, because the
///   request can succeed once there is one. Both bodies carry openraft's text, which names the
///   leader when there is one.
/// - Anything else, including a membership change that is still in progress, stays a 500.
///
/// openraft checks the change against this node's own view of the membership before it
/// checks for a leader, so a follower can still answer 400 or 500 instead of redirecting.
fn membership_refusal(group: GroupId, action: &str, e: anyhow::Error) -> Response {
    let operation = format!("cluster/{action}");
    let operation = operation.as_str();
    let route = format!("/cluster/{group}/{action}");
    let text = e.to_string();
    if let Some(RaftError::APIError(err)) =
        e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>()
    {
        match err {
            ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::EmptyMembership(_)
                | ChangeMembershipError::LearnerNotFound(_),
            ) => {
                tracing::info!(operation, group = %group, error = %text, "membership change refused");
                return (StatusCode::BAD_REQUEST, text).into_response();
            }
            ClientWriteError::ForwardToLeader(forward) => {
                let Some(url) = forward
                    .leader_node
                    .as_ref()
                    .and_then(|leader| leader_url(leader, &route))
                else {
                    tracing::warn!(
                        operation, group = %group,
                        error = %text,
                        "membership change refused: no leader address is known"
                    );
                    return (StatusCode::SERVICE_UNAVAILABLE, text).into_response();
                };
                tracing::info!(
                    operation, group = %group,
                    location = %url,
                    error = %text,
                    "membership change redirected to the leader"
                );
                return (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(LOCATION, url.to_string())],
                    text,
                )
                    .into_response();
            }
            // Falls through to the 500 below.
            ClientWriteError::ChangeMembershipError(ChangeMembershipError::InProgress(_)) => {}
        }
    }
    tracing::warn!(operation, group = %group, error = %text, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, text).into_response()
}

/// `route` on `leader`. `route` is an absolute path and `Node::new` admits only http(s) base
/// URLs, so the join should not fail. If it does, this logs the error and returns `None`, and
/// the caller answers 503.
fn leader_url(leader: &Node, route: &str) -> Option<url::Url> {
    leader
        .base_url()
        .join(route)
        .map_err(|join_err| {
            tracing::error!(
                operation = route.trim_start_matches('/'),
                base_url = %leader.base_url(),
                error = %join_err,
                "cannot build the leader's admin URL"
            );
        })
        .ok()
}

async fn metrics(GroupNode(node): GroupNode) -> Json<openraft::RaftMetrics<Uuid, Node>> {
    Json(node.metrics())
}

/// This member's progress removing the copies of evicted events that survive the `DELETE`
/// (`docs/adr/0008-chain-purge.md`, Residual copies). Each member answers for itself, against the
/// purges that it has applied, so an operator asks every member and checks that each reports
/// `done: true` and a `purged` at or past the leader's `compact_through`. Kept apart from
/// `metrics`, which returns openraft's `RaftMetrics` unchanged.
async fn eviction_cleanup(
    GroupNode(node): GroupNode,
) -> Result<Json<EvictionCleanup>, (StatusCode, String)> {
    node.eviction_cleanup().await.map(Json).map_err(|e| {
        let message = format!("{e:#}");
        tracing::warn!(group = %node.group_id, error = %message, "eviction-cleanup failed");
        (StatusCode::INTERNAL_SERVER_ERROR, message)
    })
}

#[cfg(test)]
mod tests {
    use openraft::error::ForwardToLeader;
    use openraft::error::InProgress;

    use super::*;

    fn refusal(err: ClientWriteError<NodeId, Node>) -> Response {
        membership_refusal(
            Uuid::now_v7(),
            REMOVE_VOTERS,
            RaftError::<NodeId, ClientWriteError<NodeId, Node>>::APIError(err).into(),
        )
    }

    #[test]
    fn a_change_still_in_progress_is_a_server_error() {
        let resp = refusal(ClientWriteError::ChangeMembershipError(
            ChangeMembershipError::InProgress(InProgress {
                committed: None,
                membership_log_id: None,
            }),
        ));
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn an_error_that_is_not_a_raft_error_is_a_server_error() {
        let resp = membership_refusal(
            Uuid::now_v7(),
            REMOVE_VOTERS,
            anyhow::anyhow!("storage broke"),
        );
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn a_leader_id_without_an_address_is_unavailable() {
        let resp = refusal(ClientWriteError::ForwardToLeader(ForwardToLeader {
            leader_id: Some(Uuid::now_v7()),
            leader_node: None,
        }));
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp.headers().get(LOCATION).is_none());
    }
}
