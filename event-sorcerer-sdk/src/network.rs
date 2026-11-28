//! `RaftNetworkFactory`/`RaftNetwork` over plain HTTP POST — peer RPCs (AppendEntries/Vote/
//! InstallSnapshot) are correlated request/response calls, never uncorrelated push, so no
//! WebSocket is involved (see the issue's Grill Log for that reasoning).
//!
//! Deviates from openraft's own reference network layer in one deliberate way: a single
//! `reqwest::Client` is built once and shared/cloned across every peer connection, instead of
//! constructing a new `Client` per RPC (which the reference example does, defeating HTTP
//! keep-alive). Repeated heartbeats to the same peer reuse the same pooled connection.
//!
//! `append` and `snapshot` send a framed binary body ([`frame`]); `vote` carries no payload
//! and stays JSON. Every successful response is JSON: responses are small and carry no payload.
//! An error status carries a plain-text reason.
//!
//! Every request, framed or JSON, names the member id that openraft addressed it to, in the
//! [`ES_TARGET_MEMBER`] header, and a peer that is not that member answers 421. See
//! `crate::routes` for why.

pub mod frame;

use openraft::error::NetworkError;
use openraft::error::RPCError;
use openraft::error::RaftError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetwork;
use openraft::network::RaftNetworkFactory;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::InstallSnapshotRequest;
use openraft::raft::InstallSnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use serde::de::DeserializeOwned;

use crate::routes::ES_TARGET_MEMBER;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

#[derive(Clone)]
pub struct NetworkFactory {
    client: reqwest::Client,
}

impl Default for NetworkFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl NetworkFactory {
    pub fn new() -> Self {
        Self {
            // Built once; `Client` is internally `Arc`'d, so `.clone()` below shares this same
            // connection pool across every peer instead of paying a fresh TCP handshake per RPC.
            client: reqwest::Client::builder()
                .pool_idle_timeout(None)
                .build()
                .expect("reqwest client"),
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = NetworkConnection;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> Self::Network {
        NetworkConnection {
            client: self.client.clone(),
            target,
            base_url: node.base_url().clone(),
        }
    }
}

pub struct NetworkConnection {
    client: reqwest::Client,
    target: NodeId,
    base_url: url::Url,
}

impl NetworkConnection {
    /// Boxes its error, which is large; the [`RaftNetwork`] methods unbox it, since openraft fixes
    /// their error type.
    async fn send_rpc<Resp, Err>(
        &self,
        uri: &str,
        body: RequestBody,
    ) -> Result<Resp, Box<RPCError<NodeId, Node, RaftError<NodeId, Err>>>>
    where
        Err: std::error::Error + DeserializeOwned,
        Resp: DeserializeOwned,
    {
        // `base_url` already includes whatever prefix this peer's own operator mounted its RAFT
        // routes at (e.g. `http://host:port/raft`) — not necessarily `/raft`, and not
        // necessarily the same prefix as any other peer.
        let url = format!("{}/{}", self.base_url.as_str().trim_end_matches('/'), uri);

        let request = self
            .client
            .post(&url)
            .header(ES_TARGET_MEMBER, self.target.to_string());
        let request = match body {
            RequestBody::Json(json) => request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(json),
            RequestBody::Framed(framed) => request
                .header(reqwest::header::CONTENT_TYPE, frame::BODY_CONTENT_TYPE)
                .body(framed),
        };
        let resp = request.send().await.map_err(|e| {
            // A connection that never established or timed out waiting for one both mean
            // "this peer is currently unreachable" to openraft's replication backoff policy
            // (`RPCError::Network` does not back off at all, per openraft's replication
            // module — only `Unreachable` does), so both are classified the same way here.
            if e.is_connect() || e.is_timeout() {
                tracing::debug!(peer = %self.base_url, rpc = uri, error = %e, "peer unreachable");
                RPCError::Unreachable(Unreachable::new(&e))
            } else {
                tracing::warn!(peer = %self.base_url, rpc = uri, error = %e, "RPC send failed");
                RPCError::Network(NetworkError::new(&e))
            }
        })?;

        let status = resp.status();
        if status == reqwest::StatusCode::MISDIRECTED_REQUEST {
            // The node at this URL is not `target`: most likely its storage was wiped and it came
            // back with a new id. It stays that way until an operator changes the membership, so
            // this is `Unreachable`, which openraft backs off on, and never a response it counts.
            let body = resp
                .text()
                .await
                .unwrap_or_else(|e| format!("<failed to read body: {e}>"));
            tracing::warn!(peer = %self.base_url, target = %self.target, rpc = uri, %body, "peer is not the member this request is addressed to");
            return Err(Box::new(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(format!(
                    "peer {} is not member {} ({uri}): {body}",
                    self.base_url, self.target
                )),
            ))));
        }
        if !status.is_success() {
            let body = resp
                .text()
                .await
                .unwrap_or_else(|e| format!("<failed to read body: {e}>"));
            tracing::warn!(peer = %self.base_url, rpc = uri, %status, %body, "peer returned non-success status");
            return Err(Box::new(RPCError::Network(NetworkError::new(
                &std::io::Error::other(format!(
                    "peer {} returned HTTP {status} for {uri}: {body}",
                    self.base_url
                )),
            ))));
        }

        let result: Result<Resp, RaftError<NodeId, Err>> = resp.json().await.map_err(|e| {
            tracing::warn!(peer = %self.base_url, rpc = uri, error = %e, "failed to decode peer response");
            RPCError::Network(NetworkError::new(&e))
        })?;

        result.map_err(|e| {
            Box::new(RPCError::RemoteError(openraft::error::RemoteError::new(
                self.target,
                e,
            )))
        })
    }
}

/// An already-encoded request body. Encoding happens before `send_rpc` so that one generic
/// function serves both encodings.
enum RequestBody {
    Json(Vec<u8>),
    Framed(Vec<u8>),
}

/// Encoding our own request types cannot fail in practice. If it ever did, the peer was never
/// contacted, and the call is reported as `RPCError::Network`, which openraft retries at once,
/// without backoff (see `send_rpc`).
fn encode_failed<E: std::error::Error + 'static, Err: std::error::Error>(
    uri: &str,
    e: E,
) -> RPCError<NodeId, Node, RaftError<NodeId, Err>> {
    tracing::error!(rpc = uri, error = %e, "failed to encode peer request");
    RPCError::Network(NetworkError::new(&e))
}

impl RaftNetwork<TypeConfig> for NetworkConnection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        let body = frame::encode_append(rpc).map_err(|e| encode_failed("append", e))?;
        self.send_rpc("append", RequestBody::Framed(body))
            .await
            .map_err(|e| *e)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        let body = frame::encode_snapshot(rpc).map_err(|e| encode_failed("snapshot", e))?;
        self.send_rpc("snapshot", RequestBody::Framed(body))
            .await
            .map_err(|e| *e)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        let body = serde_json::to_vec(&rpc).map_err(|e| encode_failed("vote", e))?;
        self.send_rpc("vote", RequestBody::Json(body))
            .await
            .map_err(|e| *e)
    }
}
