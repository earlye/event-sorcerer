//! RAFT peer RPCs — plain HTTP, correlated request/response, no WebSocket (per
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
//! `append` takes the framed body that [`crate::network::frame`] describes; `vote` takes JSON.
//! `bypassed` takes the rows of a bypassed write that the leader pushes to its followers, outside
//! the log, framed the same way
//! (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`).
//! `GET read-index` answers a follower with the leader's read position, after the leader has
//! confirmed with a quorum that it still leads (`crate::read`).
//! `GET checkpoint` is the handshake of a checkpoint transfer, and `POST checkpoint` takes the
//! stream, read as it arrives (`crate::storage::checkpoint` describes both). A body that cannot
//! be decoded is answered with 400, which the sender reports to openraft as a network error.
//!
//! Every request must name the member id that it is addressed to, in the [`ES_TARGET_MEMBER`]
//! header. openraft 0.9's Vote, AppendEntries and snapshot messages do not name their
//! recipient (`openraft@0.9.24:src/raft/message/vote.rs:13-16`,
//! `openraft@0.9.24:src/raft/message/append_entries.rs:14-27`). Without this check, a node whose
//! storage was wiped, and that came back at the same URL with a new id, would answer the requests
//! that peers still address to its old id, and would grant a vote with none of the old member's
//! state. The router answers 421 Misdirected Request before openraft sees such a request, and
//! before it decodes a framed body.

use std::sync::Arc;

use axum::body::Body;
use axum::body::Bytes;
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use axum::Json;
use axum::Router;
use openraft::error::Fatal;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::Vote;

use crate::network::frame;
use crate::network::frame::FrameError;
use crate::storage::checkpoint::ReceiveError;
use crate::storage::checkpoint::Staged;
use crate::types::NodeId;
use crate::EventSorcererNode;

/// The request header that names the member id a RAFT request is addressed to. `network.rs` sets
/// it on every request, from the target id that openraft passes to `new_client`.
pub const ES_TARGET_MEMBER: &str = "es-target-member";

/// The request header of `POST checkpoint` that carries the leader's vote, as JSON. openraft checks
/// it when the follower installs the checkpoint.
pub const ES_CHECKPOINT_VOTE: &str = "es-checkpoint-vote";

fn bad_frame(rpc: &'static str) -> impl FnOnce(FrameError) -> (StatusCode, String) {
    move |e| {
        tracing::warn!(rpc, error = %e, "rejected a malformed peer request");
        (StatusCode::BAD_REQUEST, format!("{rpc}: {e}"))
    }
}

pub fn raft_router(node: Arc<EventSorcererNode>) -> Router {
    Router::new()
        .route("/append", post(append))
        .route("/vote", post(vote))
        .route("/checkpoint", get(staged_checkpoint).post(checkpoint))
        .route("/bypassed", post(bypassed))
        .route("/read-index", get(read_index))
        .route_layer(axum::middleware::from_fn_with_state(
            node.clone(),
            require_target_member,
        ))
        .with_state(node)
}

/// Answers 421 when [`ES_TARGET_MEMBER`] is missing, is not a member id, or is another member's
/// id. The request then never reaches openraft, so no vote is persisted for it.
async fn require_target_member(
    State(node): State<Arc<EventSorcererNode>>,
    request: Request,
    next: Next,
) -> Response {
    let refusal = match request.headers().get(ES_TARGET_MEMBER) {
        None => format!(
            "the request has no {ES_TARGET_MEMBER} header; this node is member {}",
            node.id
        ),
        Some(value) => match value.to_str().ok().and_then(|s| s.parse::<NodeId>().ok()) {
            Some(target) if target == node.id => return next.run(request).await,
            Some(target) => format!(
                "the request is addressed to member {target}, but this node is member {}",
                node.id
            ),
            None => format!(
                "the {ES_TARGET_MEMBER} header {value:?} is not a member id; this node is member {}",
                node.id
            ),
        },
    };
    tracing::warn!(path = %request.uri().path(), %refusal, "refusing a misdirected RAFT request");
    (StatusCode::MISDIRECTED_REQUEST, refusal).into_response()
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

/// Stores the rows of a bypassed write that the leader pushed, outside the log. Answers 204 once
/// they are stored, 400 for a body that does not decode, 409 when a row's type has no table here
/// yet, in which case none is stored, and 500 when storing fails.
async fn bypassed(
    State(node): State<Arc<EventSorcererNode>>,
    body: Bytes,
) -> Result<StatusCode, (StatusCode, String)> {
    let rows = frame::decode_bypassed(body).map_err(bad_frame("bypassed"))?;
    match node.store_pushed(rows).await {
        Ok(Ok(())) => Ok(StatusCode::NO_CONTENT),
        Ok(Err(reason)) => {
            tracing::info!(%reason, "refused a push of a bypassed write");
            Err((StatusCode::CONFLICT, format!("bypassed: {reason}")))
        }
        Err(e) => {
            tracing::warn!(error = %e, "failed to store a push of a bypassed write");
            Err((StatusCode::INTERNAL_SERVER_ERROR, format!("bypassed: {e}")))
        }
    }
}

/// The read position of this member as leader. Answers 503 when it is not the leader, or when no
/// quorum confirms that it is.
async fn read_index(
    State(node): State<Arc<EventSorcererNode>>,
) -> Result<Json<Option<u64>>, (StatusCode, String)> {
    node.confirm_read_position()
        .await
        .map(Json)
        .map_err(|why| (StatusCode::SERVICE_UNAVAILABLE, why))
}

/// The handshake: the checkpoint that this member has staged, if any.
async fn staged_checkpoint(
    State(node): State<Arc<EventSorcererNode>>,
) -> Result<Json<Option<Staged>>, (StatusCode, String)> {
    node.staged_checkpoint()
        .await
        .map(Json)
        .map_err(refused_checkpoint)
}

/// Reads the body as it arrives: a checkpoint is streamed, never held whole.
async fn checkpoint(
    State(node): State<Arc<EventSorcererNode>>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Result<SnapshotResponse<NodeId>, Fatal<NodeId>>>, (StatusCode, String)> {
    let vote: Vote<NodeId> = headers
        .get(ES_CHECKPOINT_VOTE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| serde_json::from_str(value).ok())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                format!("checkpoint: no {ES_CHECKPOINT_VOTE} header holding a vote"),
            )
        })?;
    node.receive_checkpoint(vote, body.into_data_stream())
        .await
        .map(Json)
        .map_err(refused_checkpoint)
}

/// An interrupted stream is 408, which the leader resumes on a new connection
/// (`crate::network`); a malformed one is 400, which it does not.
pub(crate) fn refused_checkpoint(e: ReceiveError) -> (StatusCode, String) {
    let status = match e {
        ReceiveError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
        ReceiveError::Interrupted(_) => StatusCode::REQUEST_TIMEOUT,
        ReceiveError::Malformed(_) => StatusCode::BAD_REQUEST,
    };
    tracing::warn!(error = %e, "refused a checkpoint");
    (status, format!("checkpoint: {e}"))
}

#[cfg(test)]
mod tests {
    use openraft::error::RPCError;
    use openraft::network::RPCOption;
    use openraft::network::RaftNetwork;
    use openraft::network::RaftNetworkFactory;
    use openraft::raft::AppendEntriesRequest;
    use openraft::Vote;

    use super::*;
    use crate::network::NetworkFactory;
    use crate::storage::scratch_storage;
    use crate::types::Node;
    use crate::NodeConfig;
    use crate::RaftTimeouts;

    /// A fresh, uninitialized node serving `raft_router` at the root of a local port.
    async fn serve_node() -> (Arc<EventSorcererNode>, url::Url) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base_url = url::Url::parse(&format!(
            "http://{}",
            listener.local_addr().expect("local addr")
        ))
        .expect("valid URL");
        let node = Arc::new(
            EventSorcererNode::new(NodeConfig {
                group_id: crate::types::GroupId::now_v7(),
                instance_id: NodeId::now_v7(),
                base_url: Node::new(base_url.clone()).expect("valid RAFT URL"),
                storage: scratch_storage(),
                raft_timeouts: RaftTimeouts::default(),
                checkpoints: Default::default(),
            })
            .await
            .expect("open node"),
        );
        let app = raft_router(node.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (node, base_url)
    }

    /// A vote request from a made-up candidate at term 5, which a fresh node grants.
    fn vote_request() -> VoteRequest<NodeId> {
        VoteRequest {
            vote: Vote::new(5, NodeId::now_v7()),
            last_log_id: None,
        }
    }

    async fn post_vote(base_url: &url::Url, target: Option<&str>) -> reqwest::Response {
        let mut request = reqwest::Client::new()
            .post(base_url.join("vote").expect("vote URL"))
            .json(&vote_request());
        if let Some(target) = target {
            request = request.header(ES_TARGET_MEMBER, target);
        }
        request.send().await.expect("send vote")
    }

    fn vote_term(node: &EventSorcererNode) -> u64 {
        node.metrics().vote.leader_id().term
    }

    #[tokio::test]
    async fn a_vote_addressed_to_this_member_reaches_openraft() {
        let (node, base_url) = serve_node().await;
        let resp = post_vote(&base_url, Some(&node.id.to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Result<VoteResponse<NodeId>, openraft::error::RaftError<NodeId>> =
            resp.json().await.expect("decode vote response");
        assert!(body.expect("vote handled").vote_granted);
        assert_eq!(vote_term(&node), 5);
    }

    #[tokio::test]
    async fn a_vote_addressed_to_another_member_is_refused_and_not_persisted() {
        let (node, base_url) = serve_node().await;
        let other = NodeId::now_v7();
        let resp = post_vote(&base_url, Some(&other.to_string())).await;
        assert_eq!(resp.status(), StatusCode::MISDIRECTED_REQUEST);
        let body = resp.text().await.expect("body");
        assert!(
            body.contains(&other.to_string()) && body.contains(&node.id.to_string()),
            "{body}"
        );
        assert_eq!(vote_term(&node), 0, "the refused vote was persisted");
    }

    #[tokio::test]
    async fn a_vote_with_no_target_or_a_malformed_target_is_refused() {
        let (node, base_url) = serve_node().await;
        for target in [None, Some("not-a-uuid")] {
            let resp = post_vote(&base_url, target).await;
            assert_eq!(resp.status(), StatusCode::MISDIRECTED_REQUEST, "{target:?}");
            let body = resp.text().await.expect("body");
            assert!(body.contains(ES_TARGET_MEMBER), "{body}");
        }
        assert_eq!(vote_term(&node), 0, "a refused vote was persisted");
    }

    /// The client sends the target that openraft names, and turns a 421 into `Unreachable`, so
    /// openraft backs off and never reads a refusal as a vote.
    #[tokio::test]
    async fn the_network_client_names_its_target_and_maps_421_to_unreachable() {
        let (node, base_url) = serve_node().await;
        let peer = Node::new(base_url).expect("valid RAFT URL");
        let mut factory = NetworkFactory::new();
        let option = || RPCOption::new(std::time::Duration::from_secs(5));

        let mut wrong = factory.new_client(NodeId::now_v7(), &peer).await;
        match wrong.vote(vote_request(), option()).await {
            Err(RPCError::Unreachable(_)) => {}
            other => panic!("expected Unreachable, got {other:?}"),
        }
        assert_eq!(vote_term(&node), 0, "the refused vote was persisted");

        let mut right = factory.new_client(node.id, &peer).await;
        let resp = right
            .vote(vote_request(), option())
            .await
            .expect("a vote addressed to this member is handled");
        assert!(resp.vote_granted);
    }

    /// The framed `append` carries the target in the same header as the JSON `vote`, and the
    /// router refuses it before it decodes the body or hands it to openraft.
    #[tokio::test]
    async fn a_framed_append_addressed_to_another_member_is_refused_and_not_persisted() {
        let (node, base_url) = serve_node().await;
        let peer = Node::new(base_url).expect("valid RAFT URL");
        let mut factory = NetworkFactory::new();
        let option = || RPCOption::new(std::time::Duration::from_secs(5));
        let append = || AppendEntriesRequest::<crate::TypeConfig> {
            vote: Vote::new_committed(5, NodeId::now_v7()),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };

        let mut wrong = factory.new_client(NodeId::now_v7(), &peer).await;
        match wrong.append_entries(append(), option()).await {
            Err(RPCError::Unreachable(_)) => {}
            other => panic!("expected Unreachable, got {other:?}"),
        }
        assert_eq!(vote_term(&node), 0, "the refused append was persisted");

        let mut right = factory.new_client(node.id, &peer).await;
        right
            .append_entries(append(), option())
            .await
            .expect("an append addressed to this member is handled");
        assert_eq!(vote_term(&node), 5);
    }
}
