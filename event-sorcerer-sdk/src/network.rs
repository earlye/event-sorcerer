//! `RaftNetworkFactory`/`RaftNetwork` over plain HTTP — peer RPCs (AppendEntries/Vote and the
//! checkpoint transfer) are correlated request/response calls, never uncorrelated push, so no
//! WebSocket is involved (see the issue's Grill Log for that reasoning).
//!
//! Deviates from openraft's own reference network layer in one deliberate way: a single
//! `reqwest::Client` is built once and shared/cloned across every peer connection, instead of
//! constructing a new `Client` per RPC (which the reference example does, defeating HTTP
//! keep-alive). Repeated heartbeats to the same peer reuse the same pooled connection.
//!
//! `append` sends a framed binary body ([`frame`]); `vote` carries no payload and stays JSON.
//! A checkpoint is a handshake (`GET checkpoint`) and then a streamed `POST checkpoint`, resumed
//! on a new connection when one drops; `crate::storage::checkpoint` describes both. Every
//! successful response is JSON: responses are small and carry no payload. An error status
//! carries a plain-text reason.
//!
//! Every request, framed or JSON, names the member id that openraft addressed it to, in the
//! [`ES_TARGET_MEMBER`] header, and a peer that is not that member answers 421. See
//! `crate::routes` for why.

pub mod frame;

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use futures::StreamExt;

use openraft::error::Fatal;
use openraft::error::NetworkError;
use openraft::error::RPCError;
use openraft::error::RaftError;
use openraft::error::RemoteError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetwork;
use openraft::network::RaftNetworkFactory;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::OptionalSend;
use openraft::Snapshot;
use openraft::StorageError;
use openraft::StorageIOError;
use openraft::Vote;
use serde::de::DeserializeOwned;

use crate::routes::ES_CHECKPOINT_VOTE;
use crate::routes::ES_TARGET_MEMBER;
use crate::storage::checkpoint;
use crate::storage::checkpoint::CheckpointData;
use crate::storage::checkpoint::Source;
use crate::storage::checkpoint::Staged;
use crate::storage::event_store::Position;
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
                // Notices a peer that vanished while this member waits on it, such as a follower
                // installing a checkpoint, which sends nothing until it answers.
                .tcp_keepalive(Duration::from_secs(30))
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

/// Why a peer request got no usable response, in the two classes openraft treats differently.
enum PeerFailure {
    /// openraft backs off before it tries again.
    Unreachable(Unreachable),
    /// openraft tries again at once.
    Network(NetworkError),
}

impl<E: std::error::Error> From<PeerFailure> for RPCError<NodeId, Node, E> {
    fn from(failure: PeerFailure) -> Self {
        match failure {
            PeerFailure::Unreachable(e) => RPCError::Unreachable(e),
            PeerFailure::Network(e) => RPCError::Network(e),
        }
    }
}

impl From<PeerFailure> for SendError {
    fn from(failure: PeerFailure) -> Self {
        match failure {
            PeerFailure::Unreachable(e) => StreamingError::Unreachable(e),
            PeerFailure::Network(e) => StreamingError::Network(e),
        }
    }
}

impl NetworkConnection {
    fn url(&self, uri: &str) -> String {
        // `base_url` already includes whatever prefix this peer's own operator mounted its RAFT
        // routes at (e.g. `http://host:port/raft`) — not necessarily `/raft`, and not
        // necessarily the same prefix as any other peer.
        format!("{}/{}", self.base_url.as_str().trim_end_matches('/'), uri)
    }

    fn send_failed(&self, uri: &str, e: reqwest::Error) -> PeerFailure {
        // A connection that never established or timed out waiting for one both mean
        // "this peer is currently unreachable" to openraft's replication backoff policy
        // (`RPCError::Network` does not back off at all, per openraft's replication
        // module — only `Unreachable` does), so both are classified the same way here.
        if e.is_connect() || e.is_timeout() {
            tracing::debug!(peer = %self.base_url, rpc = uri, error = %e, "peer unreachable");
            PeerFailure::Unreachable(Unreachable::new(&e))
        } else {
            tracing::warn!(peer = %self.base_url, rpc = uri, error = %e, "RPC send failed");
            PeerFailure::Network(NetworkError::new(&e))
        }
    }

    /// Passes a success through, and turns an error status into the failure openraft should see.
    async fn check_status(
        &self,
        uri: &str,
        resp: reqwest::Response,
    ) -> Result<reqwest::Response, PeerFailure> {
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
            return Err(PeerFailure::Unreachable(Unreachable::new(
                &std::io::Error::other(format!(
                    "peer {} is not member {} ({uri}): {body}",
                    self.base_url, self.target
                )),
            )));
        }
        if !status.is_success() {
            let body = resp
                .text()
                .await
                .unwrap_or_else(|e| format!("<failed to read body: {e}>"));
            tracing::warn!(peer = %self.base_url, rpc = uri, %status, %body, "peer returned non-success status");
            return Err(PeerFailure::Network(NetworkError::new(
                &std::io::Error::other(format!(
                    "peer {} returned HTTP {status} for {uri}: {body}",
                    self.base_url
                )),
            )));
        }
        Ok(resp)
    }

    async fn json<T: DeserializeOwned>(
        &self,
        uri: &str,
        resp: reqwest::Response,
    ) -> Result<T, PeerFailure> {
        resp.json().await.map_err(|e| {
            tracing::warn!(peer = %self.base_url, rpc = uri, error = %e, "failed to decode peer response");
            PeerFailure::Network(NetworkError::new(&e))
        })
    }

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
        let request = self
            .client
            .post(self.url(uri))
            .header(ES_TARGET_MEMBER, self.target.to_string());
        let request = match body {
            RequestBody::Json(json) => request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(json),
            RequestBody::Framed(framed) => request
                .header(reqwest::header::CONTENT_TYPE, frame::BODY_CONTENT_TYPE)
                .body(framed),
        };
        let resp = request
            .send()
            .await
            .map_err(|e| RPCError::from(self.send_failed(uri, e)))?;
        let resp = self.check_status(uri, resp).await.map_err(RPCError::from)?;
        let result: Result<Resp, RaftError<NodeId, Err>> =
            self.json(uri, resp).await.map_err(RPCError::from)?;

        result.map_err(|e| {
            Box::new(RPCError::RemoteError(openraft::error::RemoteError::new(
                self.target,
                e,
            )))
        })
    }

    /// The handshake: what the follower has staged.
    async fn staged_checkpoint(&self, timeout: Duration) -> Result<Option<Staged>, PeerFailure> {
        let resp = self
            .client
            .get(self.url(CHECKPOINT))
            .header(ES_TARGET_MEMBER, self.target.to_string())
            .timeout(timeout)
            .send()
            .await
            .map_err(|e| self.send_failed(CHECKPOINT, e))?;
        let resp = self.check_status(CHECKPOINT, resp).await?;
        self.json(CHECKPOINT, resp).await
    }

    /// One connection's stream: the header document, the events past `after`, the end document.
    async fn stream_checkpoint(
        &self,
        vote: &Vote<NodeId>,
        source: Arc<Mutex<Source>>,
        after: Option<Position>,
    ) -> Result<SnapshotResponse<NodeId>, Attempt> {
        let vote = serde_json::to_string(vote)
            .map_err(|e| Attempt::Failed(StreamingError::Network(NetworkError::new(&e))))?;
        // When the transport last took a page, and whether it has taken them all. A follower that
        // stops reading stops the transport polling the stream, so the stream cannot notice that
        // itself; the loop below does.
        let last_taken = Arc::new(Mutex::new(Instant::now()));
        let all_taken = Arc::new(AtomicBool::new(false));
        let documents = {
            let last_taken = last_taken.clone();
            let all_taken = all_taken.clone();
            checkpoint::documents(source, after)
                .inspect(move |_| *last_taken.lock().expect("unpoisoned") = Instant::now())
                .chain(futures::stream::poll_fn(move |_| {
                    all_taken.store(true, Ordering::Relaxed);
                    Poll::Ready(None)
                }))
        };
        let send = self
            .client
            .post(self.url(CHECKPOINT))
            .header(ES_TARGET_MEMBER, self.target.to_string())
            .header(ES_CHECKPOINT_VOTE, vote)
            .header(reqwest::header::CONTENT_TYPE, checkpoint::MEDIA_TYPE)
            .body(reqwest::Body::wrap_stream(documents))
            .send();
        tokio::pin!(send);
        let resp = loop {
            tokio::select! {
                sent = &mut send => break sent
                    .map_err(|e| Attempt::Dropped(self.send_failed(CHECKPOINT, e).into()))?,
                () = tokio::time::sleep(checkpoint::IDLE_TIMEOUT / 4) => {
                    let idle = last_taken.lock().expect("unpoisoned").elapsed();
                    if !all_taken.load(Ordering::Relaxed) && idle >= checkpoint::IDLE_TIMEOUT {
                        tracing::warn!(peer = %self.base_url, ?idle, "a checkpoint stream stopped moving; dropping the connection");
                        return Err(Attempt::Dropped(StreamingError::Network(NetworkError::new(
                            &std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                format!("the checkpoint stream did not move for {idle:?}"),
                            ),
                        ))));
                    }
                }
            }
        };
        let fail = |failure: PeerFailure| Attempt::Failed(failure.into());
        let resp = self.check_status(CHECKPOINT, resp).await.map_err(fail)?;
        let result: Result<SnapshotResponse<NodeId>, Fatal<NodeId>> =
            self.json(CHECKPOINT, resp).await.map_err(fail)?;
        result.map_err(|e| Attempt::Failed(RemoteError::new(self.target, e).into()))
    }

    /// Sends `source`'s checkpoint, resuming on a new connection each time one drops, for as long
    /// as each connection gets the follower further.
    async fn send_checkpoint(
        &self,
        vote: Vote<NodeId>,
        source: Source,
        handshake_timeout: Duration,
    ) -> Result<SnapshotResponse<NodeId>, SendError> {
        let id = source.id();
        let source = Arc::new(Mutex::new(source));
        // Where the last connection started, and how it ended.
        let mut previous: Option<(Option<Position>, SendError)> = None;
        loop {
            let after = match self.staged_checkpoint(handshake_timeout).await? {
                Some(staged) if staged.id == id => staged.through,
                _ => None,
            };
            if let Some((before, dropped)) = previous.take() {
                if before == after {
                    tracing::warn!(peer = %self.base_url, checkpoint = %id, ?after, "a checkpoint connection dropped without progress; giving up on this checkpoint");
                    return Err(dropped);
                }
                tracing::info!(peer = %self.base_url, checkpoint = %id, ?after, "resuming a checkpoint");
            }
            match self.stream_checkpoint(&vote, source.clone(), after).await {
                Ok(resp) => return Ok(resp),
                Err(Attempt::Dropped(e)) => previous = Some((after, e)),
                Err(Attempt::Failed(e)) => return Err(e),
            }
        }
    }
}

/// How `full_snapshot` fails.
type SendError = StreamingError<TypeConfig, Fatal<NodeId>>;

/// The route that a checkpoint goes to.
const CHECKPOINT: &str = "checkpoint";

/// How one connection of a checkpoint transfer ended, when it did not succeed.
enum Attempt {
    /// The connection broke, or the stream stopped moving, so a new one may resume.
    Dropped(SendError),
    /// Anything else: the follower refused, or a request or answer could not be encoded or
    /// decoded. A new connection would not help.
    Failed(SendError),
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

    /// Streams the checkpoint until the follower has installed it, refused it, or stopped
    /// making progress. `option`'s time limit, which openraft sizes for one chunk, bounds only
    /// the handshake: a stream takes as long as the store takes to send, and is dropped only
    /// when it stops moving for `checkpoint::IDLE_TIMEOUT`.
    async fn full_snapshot(
        &mut self,
        vote: Vote<NodeId>,
        snapshot: Snapshot<TypeConfig>,
        cancel: impl std::future::Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<NodeId>, SendError> {
        let CheckpointData::Source(source) = *snapshot.snapshot else {
            return Err(StreamingError::StorageError(StorageError::IO {
                source: StorageIOError::read_snapshot(
                    None,
                    &std::io::Error::other("only a checkpoint source can be sent"),
                ),
            }));
        };
        tokio::select! {
            sent = self.send_checkpoint(vote, source, option.hard_ttl()) => sent,
            closed = cancel => Err(StreamingError::Closed(closed)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicUsize;

    use axum::body::Body;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::get;
    use axum::Json;
    use axum::Router;
    use openraft::storage::RaftStateMachine;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;

    use super::*;
    use crate::storage::scratch_storage;
    use crate::storage::state_machine_tests::checkpoint_of;
    use crate::storage::state_machine_tests::many_events;
    use crate::storage::state_machine_tests::open;
    use crate::storage::StateMachineStore;

    /// A follower's `checkpoint` route over a bare state machine, locking the way
    /// `EventSorcererNode` does.
    fn follower(store: StateMachineStore) -> Router {
        async fn handshake(
            State(store): State<StateMachineStore>,
        ) -> Result<Json<Option<Staged>>, (StatusCode, String)> {
            let _receiving = store.lock_receiving().await;
            store
                .staged_checkpoint()
                .await
                .map(Json)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        }
        async fn receive(
            State(store): State<StateMachineStore>,
            body: Body,
        ) -> Result<Json<Result<SnapshotResponse<NodeId>, Fatal<NodeId>>>, (StatusCode, String)>
        {
            // Spawned, so that a dropped connection cannot cancel the commit of what it delivered.
            tokio::spawn(async move {
                let mut store = store;
                let _receiving = store.lock_receiving().await;
                let received = store
                    .receive_checkpoint(body.into_data_stream())
                    .await
                    .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
                let meta = received.meta().clone();
                store
                    .install_snapshot(&meta, Box::new(CheckpointData::Received(received)))
                    .await
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                Ok(Json(Ok(SnapshotResponse {
                    vote: Vote::default(),
                })))
            })
            .await
            .expect("the receive task")
        }
        Router::new()
            .route("/checkpoint", get(handshake).post(receive))
            .with_state(store)
    }

    async fn serve(router: Router) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move { axum::serve(listener, router).await });
        addr
    }

    /// Forwards connections to `upstream`. The first `cuts` connections that send more than
    /// `limit` bytes are closed, both ways, once they have forwarded `limit`. Returns its address
    /// and how many connections it has cut.
    async fn cutting_proxy(
        upstream: SocketAddr,
        limit: usize,
        cuts: usize,
    ) -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let cut = Arc::new(AtomicUsize::new(0));
        let counter = cut.clone();
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.expect("accept");
                let counter = counter.clone();
                tokio::spawn(async move {
                    let upstream = TcpStream::connect(upstream).await.expect("connect");
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_upstream, mut to_upstream) = upstream.into_split();
                    let down = tokio::spawn(async move {
                        let _ = tokio::io::copy(&mut from_upstream, &mut to_client).await;
                    });
                    let mut sent = 0;
                    let mut buf = vec![0; 8192];
                    loop {
                        let n = match from_client.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        if sent + n > limit
                            && counter
                                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |done| {
                                    (done < cuts).then_some(done + 1)
                                })
                                .is_ok()
                        {
                            let _ = to_upstream.write_all(&buf[..limit - sent]).await;
                            down.abort();
                            return;
                        }
                        if to_upstream.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        sent += n;
                    }
                    let _ = down.await;
                });
            }
        });
        (addr, cut)
    }

    fn connection_to(addr: SocketAddr) -> NetworkConnection {
        NetworkConnection {
            // One connection per request, so that a cut connection is never the next one's.
            client: reqwest::Client::builder()
                .pool_max_idle_per_host(0)
                .build()
                .expect("client"),
            target: NodeId::nil(),
            base_url: format!("http://{addr}").parse().expect("url"),
        }
    }

    async fn source_of(store: &mut StateMachineStore) -> Source {
        let (_, view) = checkpoint_of(store).await;
        let view = Arc::into_inner(view).expect("the only reference");
        view.into_inner().expect("unpoisoned")
    }

    /// A connection that drops partway through is followed by a handshake and a stream of only
    /// the rest, and the follower ends with the leader's events.
    #[tokio::test]
    async fn a_dropped_connection_resumes_and_installs() {
        let mut leader = open(&scratch_storage());
        many_events(&mut leader, 120).await;
        let expected = leader.read_events().await.expect("read leader");
        let source = source_of(&mut leader).await;

        let follower_store = open(&scratch_storage());
        let upstream = serve(follower(follower_store.clone())).await;
        let (proxy, cut) = cutting_proxy(upstream, 20_000, 1).await;

        connection_to(proxy)
            .send_checkpoint(Vote::default(), source, Duration::from_secs(5))
            .await
            .expect("the checkpoint is sent");
        assert_eq!(cut.load(Ordering::SeqCst), 1, "the first stream was cut");
        assert_eq!(
            follower_store.read_events().await.expect("read follower"),
            expected
        );
        assert_eq!(
            follower_store.staged_checkpoint().await.expect("staged"),
            None
        );
    }

    /// When a dropped connection delivered nothing that the follower could stage, the leader
    /// gives up on the checkpoint instead of trying forever.
    #[tokio::test]
    async fn a_connection_that_makes_no_progress_gives_up() {
        let mut leader = open(&scratch_storage());
        many_events(&mut leader, 3).await;
        let source = source_of(&mut leader).await;

        let follower_store = open(&scratch_storage());
        let upstream = serve(follower(follower_store.clone())).await;
        // Past a handshake request, short of the end of the header document.
        let (proxy, cut) = cutting_proxy(upstream, 400, usize::MAX).await;

        let result = connection_to(proxy)
            .send_checkpoint(Vote::default(), source, Duration::from_secs(5))
            .await;
        assert!(result.is_err(), "the leader gave up");
        assert_eq!(
            cut.load(Ordering::SeqCst),
            1,
            "the handshake after the drop shows no progress, so no second stream starts"
        );
        assert_eq!(follower_store.read_events().await.expect("read"), vec![]);
    }
}
