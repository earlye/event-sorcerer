//! `RaftNetworkFactory`/`RaftNetwork` over plain HTTP POST — peer RPCs (AppendEntries/Vote/
//! InstallSnapshot) are correlated request/response calls, never uncorrelated push, so no
//! WebSocket is involved (see the issue's Grill Log for that reasoning).
//!
//! Deviates from openraft's own reference network layer in one deliberate way: a single
//! `reqwest::Client` is built once and shared/cloned across every peer connection, instead of
//! constructing a new `Client` per RPC (which the reference example does, defeating HTTP
//! keep-alive). Repeated heartbeats to the same peer reuse the same pooled connection.
//!
//! Every request names the member id that openraft addressed it to, in the
//! [`ES_TARGET_MEMBER`] header, and a peer that is not that member answers 421. See
//! `crate::routes` for why.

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
use serde::Serialize;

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
    async fn send_rpc<Req, Resp, Err>(
        &self,
        uri: &str,
        req: Req,
    ) -> Result<Resp, Box<RPCError<NodeId, Node, RaftError<NodeId, Err>>>>
    where
        Req: Serialize,
        Err: std::error::Error + DeserializeOwned,
        Resp: DeserializeOwned,
    {
        // `base_url` already includes whatever prefix this peer's own operator mounted its RAFT
        // routes at (e.g. `http://host:port/raft`) — not necessarily `/raft`, and not
        // necessarily the same prefix as any other peer.
        let url = format!("{}/{}", self.base_url.as_str().trim_end_matches('/'), uri);

        let resp = self
            .client
            .post(&url)
            .header(ES_TARGET_MEMBER, self.target.to_string())
            .json(&req)
            .send()
            .await
            .map_err(|e| {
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

impl RaftNetwork<TypeConfig> for NetworkConnection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        self.send_rpc("append", rpc).await.map_err(|e| *e)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        self.send_rpc("snapshot", rpc).await.map_err(|e| *e)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        self.send_rpc("vote", rpc).await.map_err(|e| *e)
    }
}
