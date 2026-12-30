//! Automated proof of this milestone's success criteria (see the issue's Success criteria
//! section): a 3-member RAFT group converges and survives a leader kill, and single-member
//! mode commits immediately with no peers. Each node runs a real axum HTTP server so RAFT's
//! peer traffic (AppendEntries/Vote/checkpoints) exercises the actual network layer, not
//! just in-process Rust calls. The single-member test additionally drives bootstrap through real
//! HTTP and its writes and reads through `/ws/v1` (not just in-process node method calls), and the
//! 3-node test publishes and reads some of its events the same way, so the handlers in
//! `api/src/routes/` get exercised end to end, not only the node methods they delegate to.
//!
//! Every test runs on a multi-threaded runtime, so that one node's blocking Turso calls are unlikely
//! to delay another node's append-entries transfer. If a large transfer takes longer than
//! openraft's per-call timeout (`heartbeat_interval`) on every resend, the follower stays behind
//! for good. See
//! `issues/resolved/resolved-01a24dff-7c78-7346-8119-47284d1866f5-large-bundle-replication-stalls.md`.

use std::path::Path;
use std::str::FromStr as _;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use api::cli::GroupSpec;
use api::metrics::HealthProjector;
use api::routes::EventKindAllowList;
use api::routes::Groups;
use axum::response::IntoResponse as _;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::validate::SubmissionLimits;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::evict;
use event_sorcerer_sdk::evict::PurgeManager;
use event_sorcerer_sdk::group_config;
use event_sorcerer_sdk::storage::checkpoint;
use event_sorcerer_sdk::storage::checkpoint::CheckpointData;
use event_sorcerer_sdk::storage::recorded_instance_id;
use event_sorcerer_sdk::storage::Storage;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::topic;
use event_sorcerer_sdk::ttl::TtlChunkBody;
use event_sorcerer_sdk::ttl::TtlManager;
use event_sorcerer_sdk::ttl::PROJECTION_ENTRY_TTL_CHUNK;
use event_sorcerer_sdk::types::Node as EsNode;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::CheckpointPolicy;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk::NodeConfig;
use event_sorcerer_sdk::RaftTimeouts;
use futures::SinkExt as _;
use futures::StreamExt as _;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;
use openraft::storage::RaftStateMachine as _;
use openraft::SnapshotMeta;
use uuid::Uuid;

mod common;

/// The group every test node joins, unless a test says otherwise.
const GROUP: Uuid = Uuid::from_u128(0x019f6760_0000_7000_8000_0000000000c1);

/// A one-event bundle, the smallest thing `submit_bundle` accepts.
fn one_event(body: &[u8]) -> Bundle<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, "cluster-test");
    Bundle::single(Part::new(headers, body.to_vec()))
}

struct TestNode {
    id: Uuid,
    addr: String,
    /// Where this node mounts every group's RAFT routes, the form a `--group` entry takes.
    raft_base: url::Url,
    /// This node's RAFT URL in `GROUP`: `raft_base` plus `/{GROUP}`.
    base_url: url::Url,
    node: Arc<EventSorcererNode>,
    groups: Groups,
    server: tokio::task::JoinHandle<()>,
    /// Starts the server's graceful shutdown, which closes the connections it has already
    /// accepted. See `kill`.
    stop: Arc<tokio::sync::Notify>,
}

impl TestNode {
    /// Simulates a process kill: shuts down this node's own Raft core (so it stops sending
    /// heartbeats/AppendEntries to peers over its *outbound* client — the previous version of
    /// this test only aborted the HTTP *server* task, which left the "dead" leader still able
    /// to dial out and keep acting like a leader, so no election ever triggered) and stops its
    /// HTTP server, so that peers can't reach it either.
    ///
    /// `axum::serve` runs each connection in its own task, and peers pool their connections, so
    /// aborting the server task alone would leave them reaching this node's old router, even
    /// after a new node starts on the same port. A killed process closes its sockets, so `kill`
    /// first signals a graceful shutdown, which closes idle connections at once and the rest as
    /// soon as their current request finishes. axum waits for that
    /// signal in a task of its own, so aborting the server task straight afterwards does not
    /// cancel it. The abort makes the server task end at once instead of waiting for the
    /// connections to drain.
    async fn kill(&self) {
        let _ = self.node.shutdown().await;
        self.stop.notify_one();
        self.server.abort();
    }
}

/// Serves `app` on `listener` until the returned `Notify` is signalled.
fn serve(
    listener: tokio::net::TcpListener,
    app: axum::Router,
) -> (tokio::task::JoinHandle<()>, Arc<tokio::sync::Notify>) {
    let stop = Arc::new(tokio::sync::Notify::new());
    let signal = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move { signal.notified().await })
            .await
            .expect("test server failed");
    });
    (server, stop)
}

fn storage(root: &Path) -> Storage {
    api::platform_storage(root, GROUP).expect("storage")
}

/// `raft_prefix` is deliberately a per-call parameter, not a shared constant, so tests can prove
/// `event_sorcerer_sdk::raft_router` isn't hardcoded to any one prefix — including differing across
/// peers in the same cluster (see the issue's Grill Log on non-homogeneous prefixes).
async fn spawn_node(port: u16, storage_root: &Path, raft_prefix: &str) -> TestNode {
    spawn_node_as(Uuid::now_v7(), port, storage_root, raft_prefix)
        .await
        .expect("open node")
}

async fn spawn_node_as(
    id: Uuid,
    port: u16,
    storage_root: &Path,
    raft_prefix: &str,
) -> anyhow::Result<TestNode> {
    spawn_node_as_with(
        id,
        port,
        storage_root,
        raft_prefix,
        None,
        CheckpointPolicy::default(),
    )
    .await
}

/// [`spawn_node_as`], with an event-kind allow-list in front of publishing, and a
/// checkpoint policy.
async fn spawn_node_as_with(
    id: Uuid,
    port: u16,
    storage_root: &Path,
    raft_prefix: &str,
    event_kinds: Option<EventKindAllowList>,
    checkpoints: CheckpointPolicy,
) -> anyhow::Result<TestNode> {
    spawn_node_with_options(
        id,
        port,
        storage_root,
        raft_prefix,
        NodeOptions {
            event_kinds,
            checkpoints,
            ..NodeOptions::default()
        },
    )
    .await
}

/// The settings of a test node that most tests leave at their defaults.
#[derive(Default)]
struct NodeOptions {
    event_kinds: Option<EventKindAllowList>,
    checkpoints: CheckpointPolicy,
    raft_timeouts: RaftTimeouts,
    /// While this holds `true`, the node answers every request to its RAFT routes with 503, so
    /// that it hears nothing from its leader and falls behind.
    raft_gate: Option<Arc<AtomicBool>>,
}

/// [`spawn_node_as`], with every setting of [`NodeOptions`].
async fn spawn_node_with_options(
    id: Uuid,
    port: u16,
    storage_root: &Path,
    raft_prefix: &str,
    options: NodeOptions,
) -> anyhow::Result<TestNode> {
    let NodeOptions {
        event_kinds,
        checkpoints,
        raft_timeouts,
        raft_gate,
    } = options;
    let addr = format!("127.0.0.1:{port}");
    let raft_base = url::Url::parse(&format!("http://{addr}{raft_prefix}")).expect("valid URL");
    let base_url = url::Url::parse(&format!(
        "http://{addr}{}",
        api::routes::raft_mount(raft_prefix, GROUP)
    ))
    .expect("valid URL");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: GROUP,
            instance_id: id,
            base_url: EsNode::new(base_url.clone()).expect("valid RAFT URL"),
            storage: storage(storage_root),
            raft_timeouts,
            checkpoints,
        })
        .await?,
    );
    let groups = Groups::new([node.clone()]);
    let mut app = api::routes::router(
        groups.clone(),
        raft_prefix,
        None,
        event_kinds,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    if let Some(gate) = raft_gate {
        let raft_routes = api::routes::raft_mount(raft_prefix, GROUP);
        app = app.layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let closed =
                    gate.load(Ordering::SeqCst) && request.uri().path().starts_with(&raft_routes);
                async move {
                    if closed {
                        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    next.run(request).await
                }
            },
        ));
    }
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    let (server, stop) = serve(listener, app);
    // Give the listener a moment to actually start accepting before any peer dials it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    Ok(TestNode {
        id,
        addr,
        raft_base,
        base_url,
        node,
        groups,
        server,
        stop,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn three_node_convergence_and_leader_failover() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Deliberately non-homogeneous prefixes across the 3 peers — proves `raft_router`'s mount
    // point is genuinely caller-supplied, not assumed to be `/raft` or consistent cluster-wide.
    let nodes = vec![
        spawn_node(19101, &dir.path().join("a"), "/raft").await,
        spawn_node(19102, &dir.path().join("b"), "/internal/raft/v1").await,
        spawn_node(19103, &dir.path().join("c"), "/x").await,
    ];

    // Drives bootstrap via the real HTTP `/cluster/{group}/init` route with a populated member list
    // (not the in-process `bootstrap()` method) — this is the one place a broken
    // `Vec<(Uuid, url::Url)>` JSON shape for a non-empty member list would otherwise ship
    // untested; the single-member test below only ever exercises the empty-body case.
    let members_body: Vec<(Uuid, url::Url)> =
        nodes.iter().map(|n| (n.id, n.base_url.clone())).collect();
    let init_status = reqwest::Client::new()
        .post(format!("http://{}/cluster/{GROUP}/init", nodes[0].addr))
        .json(&members_body)
        .send()
        .await
        .expect("http init")
        .status();
    assert!(
        init_status.is_success(),
        "cluster/init failed: {init_status}"
    );

    let members = nodes.iter().collect::<Vec<_>>();
    let leader_id = agreed_leader(&members).await.id;
    let leader_idx = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("leader is one of our 3 nodes");

    // A write submitted to a non-leader node must not silently succeed as if it were the
    // leader — openraft rejects it (ForwardToLeader) rather than accepting/misrouting it.
    let follower_idx = (leader_idx + 1) % nodes.len();
    assert!(
        nodes[follower_idx]
            .node
            .submit_bundle(one_event(b"should be rejected"))
            .await
            .is_err(),
        "a write to a non-leader node should be rejected, not silently accepted"
    );

    let (resp, leader) = submit_on_leader(&members, one_event(b"hello"))
        .await
        .expect("submit");
    let leader_id = leader.id;
    let leader_idx = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("leader is one of our 3 nodes");
    assert!(resp.index > 0);
    assert_eq!(resp.parts.len(), 1);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let applied: Vec<_> = read_all(&nodes).await;
            if applied.iter().all(|a| a == &applied[0]) && !applied[0].is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("did not converge across all 3 nodes before leader kill");

    // Not just "replicas agree with each other" — the converged value must be the exact bytes
    // that were submitted, not some corrupted-but-identical-across-replicas value.
    let converged = read_all(&nodes).await;
    assert_eq!(converged[0].len(), 1);
    assert_eq!(converged[0][0].log_index, resp.index);
    assert_eq!(converged[0][0].part, 0);
    assert_eq!(converged[0][0].body, b"hello");

    // Also publish through `/ws/v1`, not only the in-process node method above, so that this test
    // covers the route on a replicated group. An unwrapped single event: `es-*` headers at the
    // top level and a raw body.
    let ws_write_index = post_event(
        &nodes[leader_idx].addr,
        "test.happened",
        "cluster-test",
        vec![1u8, 2, 3],
        &[],
    )
    .await
    .expect("ws publish")
    .index();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let served = common::read_group(&nodes[0].addr, GROUP)
                .await
                .expect("ws read");
            if served.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the /ws/v1 write did not converge");

    let converged = read_all(&nodes).await;
    assert_eq!(converged[0][1].log_index, ws_write_index);
    assert_eq!(converged[0][1].body, vec![1u8, 2, 3]);

    // Bundles far larger than a toy payload, replicated across all three nodes. Covers the RAFT
    // peer routes' body limit: a router-wide layer applied ahead of `.nest(...)` once left them on
    // axum's 2 MB default, so a follower refused the 3 MiB entry. The publish route's own limit is
    // covered by `a_bundle_over_the_default_limit_is_rejected_before_it_is_proposed`.
    //
    // Also the regression test for large entries. When the peer RPC sent entries as JSON, a
    // bundle past roughly half a megabyte could not replicate within openraft's per-call time
    // limit (`heartbeat_interval`), and the write failed with a 503 or never returned. The peer
    // RPC now sends each payload as raw bytes (`event_sorcerer_sdk::network::frame`), and both
    // sizes here are well under `--max-bundle-bytes`'s default.
    for (i, size) in [1024 * 1024, 3 * 1024 * 1024].into_iter().enumerate() {
        let big = vec![b'x'; size];
        // A stall here must fail the test rather than hang it: if followers refuse the entry,
        // `client_write` never returns and `common::publish` times out waiting for the answer.
        let big_index = post_event(
            &nodes[leader_idx].addr,
            "test.happened",
            "cluster-test",
            big.clone(),
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("{size}-byte publish -> {e:?}"))
        .index();

        let expected_len = 3 + i;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let applied = read_all(&nodes).await;
                if applied.iter().all(|a| a.len() == expected_len) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("a {size}-byte bundle did not replicate to every node"));

        for applied in read_all(&nodes).await {
            assert_eq!(applied[expected_len - 1].log_index, big_index);
            assert_eq!(applied[expected_len - 1].body, big);
        }
    }

    // Kill the leader and confirm the remaining 2 (still a quorum of 3) elect a new leader and
    // keep accepting + converging writes.
    nodes[leader_idx].kill().await;
    let survivors: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader_idx)
        .map(|(_, n)| n)
        .collect();

    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let leaders: Vec<_> = survivors
                .iter()
                .map(|n| n.node.metrics().current_leader)
                .collect();
            if leaders.iter().all(|l| l.is_some() && *l != Some(leader_id))
                && leaders[0] == leaders[1]
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("no new leader elected among survivors after kill");

    let new_leader_id = survivors[0]
        .node
        .metrics()
        .current_leader
        .expect("new leader");
    let new_leader = survivors
        .iter()
        .find(|n| n.id == new_leader_id)
        .expect("new leader is a survivor");

    let post_failover_resp = new_leader
        .node
        .submit_bundle(one_event(b"after failover"))
        .await
        .expect("submit after failover");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let a = survivors[0].node.read_events().await.unwrap();
            let b = survivors[1].node.read_events().await.unwrap();
            if a == b && a.len() == 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("survivors did not converge on the post-failover write");

    let final_applied = survivors[0].node.read_events().await.unwrap();
    assert_eq!(final_applied[4].log_index, post_failover_resp.index);
    assert_eq!(final_applied[4].body, b"after failover");
}

/// Convergence is observed over the **event store**, not over the entries it was demuxed from:
/// that store is the state machine's actual state, and since `apply()` no longer retains the raw
/// message there is nothing else to compare. One row per *part*, so a two-event bundle adds two
/// rows at one log index, told apart by `part`.
async fn read_all(nodes: &[TestNode]) -> Vec<Vec<StoredEvent>> {
    let mut out = Vec::with_capacity(nodes.len());
    for n in nodes {
        out.push(n.node.read_events().await.expect("read_events"));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn single_member_mode_commits_immediately() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(
        19201,
        &dir.path().join("single"),
        api::routes::DEFAULT_RAFT_PREFIX,
    )
    .await;
    let http_client = reqwest::Client::new();

    // Bootstrap via the real HTTP admin route (empty body = single-node cluster), not the
    // in-process `bootstrap()` method — this is the path an operator's `curl` would actually
    // take, and `POST /cluster/{group}/init` had no test coverage before this.
    let init_status = http_client
        .post(format!("http://{}/cluster/{GROUP}/init", node.addr))
        .json(&Vec::<(Uuid, url::Url)>::new())
        .send()
        .await
        .expect("http init")
        .status();
    assert!(
        init_status.is_success(),
        "cluster/init failed: {init_status}"
    );

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if node.node.metrics().current_leader == Some(node.id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("single node never became its own leader");

    let log_index = post_event(
        &node.addr,
        "test.happened",
        "cluster-test",
        b"solo".to_vec(),
        &[],
    )
    .await
    .expect("ws publish")
    .index();

    let applied = common::read_group(&node.addr, GROUP)
        .await
        .expect("ws read");
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].log_index, log_index);
    assert_eq!(applied[0].topic, "cluster-test");
    assert_eq!(applied[0].body, b"solo".to_vec());

    // Cross-check against the in-process view too, since that's what the rest of this
    // codebase (and the 3-node test) relies on for convergence assertions.
    let applied = node.node.read_events().await.expect("read_events");
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].log_index, log_index);
    assert_eq!(applied[0].body, b"solo".to_vec());

    // A *multi-event* bundle through `/ws/v1` — the conventional multipart shape, with the
    // boundary on the document's `content-type` and only delimiters in the body. The publish
    // handler composes the document's headers and body into one message, and this checks that
    // composition end to end.
    let body = format!(
        "--{b}\r\n{kind}: test.happened\r\n{ttl}: null\r\n{id}: {id1}\r\n{topic}: cluster-test\r\n\r\nfirst\r\n\
--{b}\r\n{kind}: test.happened\r\n{ttl}: null\r\n{id}: {id2}\r\n{topic}: cluster-test\r\n\r\nsecond\r\n--{b}--\r\n",
        b = "BOUNDARY",
        kind = bundle::ES_EVENT_KIND,
        ttl = bundle::ES_TTL,
        id = bundle::ES_ID,
        topic = bundle::ES_TOPIC,
        id1 = Uuid::now_v7(),
        id2 = Uuid::now_v7(),
    );
    let published = common::publish(
        &node.addr,
        GROUP,
        &[("content-type", "multipart/x-es-bundle; boundary=BOUNDARY")],
        body,
    )
    .await
    .expect("ws publish");

    assert_eq!(
        published.parts.len(),
        2,
        "both events must be reported: {published:?}"
    );
    assert_eq!(published.outcome(0), "applied");
    assert_eq!(published.outcome(1), "applied");

    // Three rows now, not two entries: the demux lands one row per part, so this bundle's two
    // events join the earlier "solo" one. They share a log index and are distinguished by
    // `part` — which is exactly why `part` had to join the address in the first place.
    let applied = node.node.read_events().await.expect("read_events");
    assert_eq!(applied.len(), 3);
    assert_eq!(applied[1].log_index, applied[2].log_index);
    assert_eq!((applied[1].part, applied[2].part), (0, 1));
    assert_eq!(applied[1].body, b"first");
    assert_eq!(applied[2].body, b"second");
}

#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_forms_a_cluster_from_peer_urls_alone() {
    // Exercises `api::spawn_bootstrap` and `cli::GroupSpec` directly — the actual production
    // `main.rs`/`--group`/`--bootstrap-group` join path — rather than the in-process
    // `node.bootstrap(members)` shortcut most other tests in this file use. Only node `a`
    // creates the group, matching real usage where exactly one instance sets
    // `--bootstrap-group`. It is given only URLs, so the member set it initializes with can
    // only have come from the ids `b` and `c` report through `/cluster/{group}/metrics`.
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19501, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19502, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19503, &dir.path().join("c"), "/internal/raft").await;

    let bootstrap = api::spawn_bootstrap(
        a.groups.clone(),
        a.node.clone(),
        peers(&[b.raft_base.to_string(), c.raft_base.to_string()]),
        None,
    );

    let nodes = [&a, &b, &c];
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let leaders: Vec<_> = nodes
                .iter()
                .map(|n| n.node.metrics().current_leader)
                .collect();
            if leaders[0].is_some() && leaders.iter().all(|l| l == &leaders[0]) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("cluster driven by spawn_bootstrap never elected a leader");
    bootstrap
        .await
        .expect("bootstrap task")
        .expect("bootstrap succeeds");

    assert_eq!(voters(&a), nodes.iter().map(|n| n.id).collect());

    // A restart of the creating node, with `--bootstrap-group` still set, runs bootstrap again.
    // It must see its own state and stop there: not wait for a peer that is down, and not refuse
    // its own group because the peers report it initialized.
    c.kill().await;
    tokio::time::timeout(
        Duration::from_secs(2),
        api::spawn_bootstrap(
            a.groups.clone(),
            a.node.clone(),
            peers(&[b.raft_base.to_string(), c.raft_base.to_string()]),
            None,
        ),
    )
    .await
    .expect("a restart does not wait for its peers")
    .expect("bootstrap task")
    .expect("a restart succeeds");
    assert!(
        a.groups.node(GROUP).is_ok(),
        "a restart does not refuse its own group"
    );
}

/// The voter ids in `node`'s current membership.
fn voters(node: &TestNode) -> std::collections::BTreeSet<Uuid> {
    node.node
        .metrics()
        .membership_config
        .membership()
        .voter_ids()
        .collect()
}

/// The reference server's boot path, run the way `main` runs it: `api::member_id` peeks the
/// storage and mints an id when it is fresh, then the node opens with that id. On restart the
/// same call returns the recorded id. Opening the storage under any other id is refused, so a
/// node cannot reuse a log and vote that were recorded under a different id.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_keeps_the_id_its_storage_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("a");
    assert_eq!(
        recorded_instance_id(&storage(&root)).expect("peek fresh"),
        None
    );
    let id = api::member_id(&storage(&root)).expect("mint");
    let other_fresh = api::member_id(&storage(&dir.path().join("other"))).expect("mint");
    assert_ne!(id, other_fresh, "each fresh storage gets its own id");
    assert!(
        !id.is_nil() && !other_fresh.is_nil(),
        "a minted id is not nil"
    );
    let first = spawn_node_as(id, 19801, &root, "/raft")
        .await
        .expect("first boot opens the storage it just peeked");
    first
        .node
        .bootstrap(std::collections::BTreeMap::from([first
            .node
            .self_as_member()]))
        .await
        .expect("bootstrap");
    first.kill().await;
    let _ = first.server.await;
    drop(first.node);

    let recorded = api::member_id(&storage(&root)).expect("peek");
    assert_eq!(recorded, id);

    let other = Uuid::now_v7();
    let err = format!(
        "{:#}",
        spawn_node_as(other, 19801, &root, "/raft")
            .await
            .err()
            .expect("a different id must be refused")
    );
    assert!(
        err.contains(&id.to_string()) && err.contains(&other.to_string()),
        "{err}"
    );

    let again = spawn_node_as(recorded, 19801, &root, "/raft")
        .await
        .expect("reopen with the recorded id");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if again.node.metrics().current_leader == Some(id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restarted member never led its group again under its old id");
    let metrics: serde_json::Value =
        reqwest::get(format!("http://{}/cluster/{GROUP}/metrics", again.addr))
            .await
            .expect("http metrics")
            .json()
            .await
            .expect("decode metrics");
    assert_eq!(metrics["id"], id.to_string());
}

/// A member whose storage is wiped comes back at the same URL with a new id, while its old id is
/// still in the membership. Its peers keep sending RAFT requests for the old id to that URL. The
/// node must refuse them, rather than answer for a member whose vote and log it does not have,
/// and the remaining two members must keep the group writable.
#[tokio::test(flavor = "multi_thread")]
async fn a_wiped_member_at_the_same_url_refuses_requests_for_its_old_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let c_root = dir.path().join("c");
    let a = spawn_node(19151, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19152, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19153, &c_root, "/raft").await;
    a.node
        .bootstrap(std::collections::BTreeMap::from([
            a.node.self_as_member(),
            b.node.self_as_member(),
            c.node.self_as_member(),
        ]))
        .await
        .expect("bootstrap");
    let old_c = c.id;

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if c.node.metrics().current_leader.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("c never saw a leader");
    c.kill().await;
    let _ = c.server.await;
    drop(c.node);
    std::fs::remove_dir_all(&c_root).expect("wipe c's storage");

    let leader = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let leader = a.node.metrics().current_leader;
            if let Some(id) = leader.filter(|id| *id != old_c) {
                if b.node.metrics().current_leader == Some(id) {
                    break if id == a.id { &a } else { &b };
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a and b never agreed on a leader without c");

    let wiped = spawn_node(19153, &c_root, "/raft").await;
    assert_ne!(wiped.id, old_c, "a wiped member gets a new id");
    assert!(
        voters(leader).contains(&old_c),
        "the old id is still a voter"
    );

    // A vote request addressed to the old id, at a term well past the group's.
    let term = leader.node.metrics().current_term + 10;
    let resp = reqwest::Client::new()
        .post(format!("{}/vote", wiped.base_url))
        .header(
            event_sorcerer_sdk::routes::ES_TARGET_MEMBER,
            old_c.to_string(),
        )
        .json(&openraft::raft::VoteRequest {
            vote: openraft::Vote::new(term, a.id),
            last_log_id: None,
        })
        .send()
        .await
        .expect("send vote");
    assert_eq!(resp.status(), reqwest::StatusCode::MISDIRECTED_REQUEST);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains(&old_c.to_string()) && body.contains(&wiped.id.to_string()),
        "{body}"
    );

    // Give the leader's replication to the old id several heartbeats to reach the wiped node. It
    // must refuse all of them, so it learns no membership, no leader and no log.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let metrics = wiped.node.metrics();
    assert_eq!(metrics.vote.leader_id().term, 0, "the wiped node voted");
    assert_eq!(metrics.current_leader, None);
    assert_eq!(metrics.last_log_index, None);
    assert_eq!(voters(&wiped), std::collections::BTreeSet::new());

    leader
        .node
        .submit_bundle(one_event(b"two of three voters"))
        .await
        .expect("the remaining two members still commit");
}

/// `Cli::validate` compares URLs exactly, so `localhost` for `127.0.0.1` gets past it, for two
/// entries that reach one peer or for an entry that reaches this instance itself. Bootstrap must
/// then fail, naming the entry, before it initializes anything, rather than form a group with
/// fewer members than `--group` lists.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_fails_when_two_entries_reach_one_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19901, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19902, &dir.path().join("b"), "/raft").await;

    let err = bootstrap_error(
        &a,
        &[
            b.raft_base.to_string(),
            "http://localhost:19902/raft".to_string(),
        ],
    )
    .await;
    assert!(err.to_string().contains("reach the same member"), "{err}");

    let err = bootstrap_error(&a, &["http://localhost:19901/raft"]).await;
    assert!(err.to_string().contains("is this instance"), "{err}");

    assert_uninitialized(&a);
}

/// No membership was written: bootstrap failed before calling `initialize()`.
fn assert_uninitialized(node: &TestNode) {
    assert!(
        voters(node).is_empty(),
        "bootstrap must fail before initializing"
    );
}

/// Bootstrap keeps waiting for a peer that is not up yet, as it must when every node of a
/// cluster starts at once, and finishes once the peer appears.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_waits_for_a_peer_that_is_not_up_yet() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19905, &dir.path().join("a"), "/raft").await;
    let bootstrap = api::spawn_bootstrap(
        a.groups.clone(),
        a.node.clone(),
        peers(&["http://127.0.0.1:19906/raft"]),
        None,
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        !bootstrap.is_finished(),
        "bootstrap must keep retrying an unreachable peer"
    );

    let b = spawn_node(19906, &dir.path().join("b"), "/raft").await;
    tokio::time::timeout(Duration::from_secs(10), bootstrap)
        .await
        .expect("bootstrap finished once the peer was up")
        .expect("bootstrap task")
        .expect("bootstrap succeeds");
    assert_eq!(voters(&a), [a.id, b.id].into_iter().collect());
}

/// A peer that answers `/cluster/{group}/metrics` without an `id` is not an event-sorcerer api,
/// and waiting will not change that, so bootstrap fails at once and names the entry.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_fails_when_a_peer_reports_no_member_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19903, &dir.path().join("a"), "/raft").await;
    let stranger = axum::Router::new().route(
        &format!("/cluster/{GROUP}/metrics"),
        axum::routing::get(|| async { axum::Json(serde_json::json!({ "current_leader": null })) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:19904")
        .await
        .expect("bind");
    tokio::spawn(async move {
        let _ = axum::serve(listener, stranger).await;
    });

    let entry = "http://127.0.0.1:19904/raft";
    let err = bootstrap_error(&a, &[entry]).await.to_string();
    assert!(err.contains("no member `id`"), "{err}");
    assert!(err.contains(entry), "{err}");
    assert_uninitialized(&a);
}

/// The peers of a `--group` entry for `GROUP` listing `urls`, parsed the way the CLI parses
/// them, so each carries the `/{GROUP}` suffix.
fn peers(urls: &[impl AsRef<str>]) -> Vec<EsNode> {
    let urls: Vec<&str> = urls.iter().map(AsRef::as_ref).collect();
    GroupSpec::from_str(&format!("{GROUP}:{}", urls.join(",")))
        .expect("valid --group entry")
        .peers
}

/// Runs bootstrap from `node` against `urls` and returns the error it must end with.
async fn bootstrap_error(node: &TestNode, urls: &[impl AsRef<str>]) -> anyhow::Error {
    tokio::time::timeout(
        Duration::from_secs(10),
        api::spawn_bootstrap(node.groups.clone(), node.node.clone(), peers(urls), None),
    )
    .await
    .expect("bootstrap gave up in time")
    .expect("bootstrap task")
    .expect_err("bootstrap must fail")
}

#[tokio::test(flavor = "multi_thread")]
async fn cluster_init_rejects_an_invalid_peer_url() {
    // Proves `Node::new`'s validation is actually wired into the HTTP boundary, not just the
    // CLI's `GroupSpec::from_str` — a bare struct-literal regression here would silently accept
    // a malformed peer URL and only misbehave later, deep inside the network layer.
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19601, &dir.path().join("single"), "/raft").await;

    let status = reqwest::Client::new()
        .post(format!("http://{}/cluster/{GROUP}/init", node.addr))
        .json(&vec![(
            Uuid::now_v7(),
            "http://127.0.0.1:9999/raft?x=1".to_string(),
        )])
        .send()
        .await
        .expect("http init")
        .status();
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn cluster_compact_packs_bundle_files_and_refuses_bad_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19602, &dir.path().join("single"), "/raft").await;
    let client = reqwest::Client::new();
    client
        .post(format!("http://{}/cluster/{GROUP}/init", node.addr))
        .send()
        .await
        .expect("http init")
        .error_for_status()
        .expect("init");
    let (response, _) = submit_on_leader(&[&node], one_event(b"compact me"))
        .await
        .expect("submit");
    let compact = |files: Vec<String>| {
        client
            .post(format!("http://{}/cluster/{GROUP}/compact", node.addr))
            .json(&serde_json::json!({ "files": files }))
            .send()
    };
    let before = node.node.read_events().await.expect("read");

    for (files, status) in [
        (vec![], reqwest::StatusCode::BAD_REQUEST),
        (vec!["../x".to_string()], reqwest::StatusCode::BAD_REQUEST),
        (
            vec!["999.bundle".to_string()],
            reqwest::StatusCode::NOT_FOUND,
        ),
    ] {
        let answer = compact(files.clone()).await.expect("http compact");
        assert_eq!(answer.status(), status, "{files:?}");
    }

    let answer: serde_json::Value = compact(vec![format!("{}.bundle", response.index)])
        .await
        .expect("http compact")
        .error_for_status()
        .expect("compact")
        .json()
        .await
        .expect("json");

    assert_eq!(answer["bundles"], serde_json::json!([response.index]));
    assert!(answer["pack"].as_str().expect("pack").ends_with(".pack"));
    assert_eq!(node.node.read_events().await.expect("read"), before);
}

/// Log-anchored TTL eviction, end to end across three members.
///
/// The point of `docs/adr/0005-log-driven-ttl-eviction.md` is not that expired rows eventually
/// go — a local wall-clock sweep did that. It is that they go *at a log position*, so every
/// member's store is a function of the log prefix rather than of its own timer phase. What this
/// test can observe of that: eviction happens only once a chunk entry is proposed and applied,
/// and when it does, all three members agree — including the follower that never ran the driver
/// loop and never consulted its own clock about the cutoff.
#[tokio::test(flavor = "multi_thread")]
async fn ttl_eviction_is_driven_by_the_log_and_converges_across_members() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = vec![
        spawn_node(19301, &dir.path().join("a"), "/raft").await,
        spawn_node(19302, &dir.path().join("b"), "/raft").await,
        spawn_node(19303, &dir.path().join("c"), "/raft").await,
    ];

    let members_body: Vec<(Uuid, url::Url)> =
        nodes.iter().map(|n| (n.id, n.base_url.clone())).collect();
    let init_status = reqwest::Client::new()
        .post(format!("http://{}/cluster/{GROUP}/init", nodes[0].addr))
        .json(&members_body)
        .send()
        .await
        .expect("http init")
        .status();
    assert!(
        init_status.is_success(),
        "cluster/init failed: {init_status}"
    );

    let leader_id = agreed_leader(&nodes.iter().collect::<Vec<_>>()).await.id;
    let leader_idx = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("leader is one of our 3 nodes");
    let leader = &nodes[leader_idx];

    // One event that has already expired by the time it lands (a 1 ms retention), and one that
    // never expires. Retention is computed from the leader's stamp, so "already expired" is a
    // property of the entry rather than a race with this test's own clock.
    let mut expiring = Headers::new();
    expiring.push(bundle::ES_EVENT_KIND, "test.happened");
    expiring.push(bundle::ES_ID, Uuid::now_v7().to_string());
    expiring.push(bundle::ES_TOPIC, "ttl-test");
    expiring.push(bundle::ES_TTL, "PT0.001S");
    let bundle = Bundle::new(
        Headers::new(),
        vec![
            Part::new(expiring, b"transient".to_vec()),
            // An `es-ttl` of null and no governing ceiling: never evict.
            one_event(b"permanent").parts.remove(0),
        ],
    );
    leader
        .node
        .submit_bundle(bundle)
        .await
        .expect("submit the ttl fixture");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let applied = read_all(&nodes).await;
            if applied.iter().all(|a| a.len() == 2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the ttl fixture did not replicate");

    // Expired, and still present everywhere: nothing evicts without an entry saying to. A
    // wall-clock sweep would already have taken it, and would have taken it at a different
    // moment on each member.
    tokio::time::sleep(Duration::from_millis(100)).await;
    for applied in read_all(&nodes).await {
        assert_eq!(
            applied.len(),
            2,
            "an expired row must survive until a chunk entry is applied"
        );
    }

    let before = leader.node.metrics().last_applied.map(|l| l.index);
    let proposed = TtlManager::new(leader.node.clone())
        .with_max_events(64)
        .run_once()
        .await
        .expect("ttl pass");
    assert_eq!(proposed, 1, "one chunk should clear a one-row backlog");
    let after = leader.node.metrics().last_applied.map(|l| l.index);
    assert!(
        after > before,
        "the chunk must have cost a log entry ({before:?} -> {after:?}); eviction that did not \
         go through the log is the wall-clock-anchored behaviour ADR 0005 replaced"
    );

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let applied = read_all(&nodes).await;
            if applied.iter().all(|a| a.len() == 1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the eviction did not converge across all 3 nodes");

    // Every member, the two followers included, holds exactly the same survivor — and the chunk
    // entry itself is not in the store, since an evictor subject to its own eviction would be a
    // strange thing to keep.
    let converged = read_all(&nodes).await;
    for applied in &converged {
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].body, b"permanent");
        assert_eq!(applied[0].delete_after, None);
    }
    assert!(converged.iter().all(|a| a == &converged[0]));

    // A second pass has nothing to do: the probe goes quiet, so no further entries are spent.
    let idle = TtlManager::new(leader.node.clone())
        .run_once()
        .await
        .expect("idle ttl pass");
    assert_eq!(idle, 0, "a quiet probe must not propose chunks");

    // Every member runs the loop, so a follower's pass must fail in the one way `TtlManager::run`
    // treats as routine. That classification is a downcast to a concrete openraft error, and a
    // downcast that never matches is silently dead code — it would turn every follower's ordinary
    // refusal into a `warn!` every interval, which is how operators learn to ignore the warning
    // that actually matters. Seed an expired row first, or the follower's probe goes quiet and
    // the pass succeeds without ever proposing anything.
    let follower = &nodes[(leader_idx + 1) % nodes.len()];
    let mut expiring = Headers::new();
    expiring.push(bundle::ES_EVENT_KIND, "test.happened");
    expiring.push(bundle::ES_ID, Uuid::now_v7().to_string());
    expiring.push(bundle::ES_TOPIC, "ttl-test");
    expiring.push(bundle::ES_TTL, "PT0.001S");
    leader
        .node
        .submit_bundle(Bundle::single(Part::new(expiring, b"transient".to_vec())))
        .await
        .expect("seed a second expired row");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if follower.node.read_events().await.expect("read").len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the follower did not receive the second row");

    let error = TtlManager::new(follower.node.clone())
        .run_once()
        .await
        .expect_err("a follower may not propose an eviction entry");
    assert!(
        matches!(
            error.downcast_ref::<RaftError<Uuid, ClientWriteError<Uuid, EsNode>>>(),
            Some(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
        ),
        "a follower's refusal must still carry the concrete ForwardToLeader error that \
         TtlManager::run classifies on, got: {error}"
    );
}

/// A `group.configured` part that sets `key` to `value` for `group`.
fn group_configured(group: Uuid, key: &str, value: &str) -> Part<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, group.to_string());
    headers.push(bundle::CONTENT_TYPE, "application/json");
    Part::new(
        headers,
        group_config::GroupConfiguredBody::new(key, value).encode(),
    )
}

/// Publishes a `group.configured` event setting `key` on `node`'s group, which must be led by
/// `node`.
async fn configure(node: &EventSorcererNode, key: &str, value: &str) {
    let response = node
        .submit_bundle(Bundle::single(group_configured(node.group_id, key, value)))
        .await
        .expect("submit group.configured");
    assert_eq!(response.parts[0].outcome, Outcome::Applied);
}

/// A single-member node, bootstrapped and ready, with its group's governing TTL ceiling set
/// through replicated group configuration when `governing_ttl` is given.
async fn spawn_single_member(
    port: u16,
    storage_root: &Path,
    governing_ttl: Option<&str>,
) -> TestNode {
    spawn_single_member_with(port, storage_root, governing_ttl, None).await
}

/// [`spawn_single_member`], with an event-kind allow-list in front of publishing.
async fn spawn_single_member_with(
    port: u16,
    storage_root: &Path,
    governing_ttl: Option<&str>,
    event_kinds: Option<EventKindAllowList>,
) -> TestNode {
    let node = spawn_node_as_with(
        Uuid::now_v7(),
        port,
        storage_root,
        api::routes::DEFAULT_RAFT_PREFIX,
        event_kinds,
        CheckpointPolicy::default(),
    )
    .await
    .expect("open node");
    node.node
        .bootstrap(std::collections::BTreeMap::from([node
            .node
            .self_as_member()]))
        .await
        .expect("bootstrap");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if node.node.metrics().current_leader.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("single member did not become leader");
    if let Some(ceiling) = governing_ttl {
        configure(&node.node, group_config::GOVERNING_TTL_KEY, ceiling).await;
    }
    node
}

/// The governing ceiling has to reach the entry, not just be stored in the group configuration.
///
/// The clamp itself is unit-tested by feeding `es-governing-ttl` in by hand; this is the other
/// half — that a `group.configured` event setting the ceiling actually gets it stamped. Without
/// this, deleting the stamp block in `submit_bundle` would leave every test green while every
/// event in the group silently took its requested retention instead of the ceiling.
#[tokio::test(flavor = "multi_thread")]
async fn a_configured_governing_ttl_reaches_the_stored_event() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ceiling = 1_000u64;

    let capped = spawn_single_member(19701, &dir.path().join("capped"), Some("PT1S")).await;
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, "ttl-test");
    headers.push(bundle::ES_TTL, "PT500S");
    capped
        .node
        .submit_bundle(Bundle::single(Part::new(headers.clone(), b"x".to_vec())))
        .await
        .expect("submit");

    let rows: Vec<_> = capped
        .node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .filter(|row| row.topic == "ttl-test")
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].delete_after,
        Some(rows[0].ingested_at + ceiling as i64),
        "a requested retention above the ceiling must be clamped to it"
    );

    // The control: the same submission against a node with no ceiling keeps its full request.
    // Without this the assertion above would pass for a node that simply ignored `es-ttl`.
    let uncapped = spawn_single_member(19702, &dir.path().join("uncapped"), None).await;
    headers.set(bundle::ES_ID, Uuid::now_v7().to_string());
    uncapped
        .node
        .submit_bundle(Bundle::single(Part::new(headers, b"x".to_vec())))
        .await
        .expect("submit");

    let rows = uncapped.node.read_events().await.expect("read");
    assert_eq!(rows[0].delete_after, Some(rows[0].ingested_at + 500_000));
}

/// One pass makes bounded progress and stops at its bound; the next clears the rest.
///
/// The cluster TTL test seeds a single expired row, so the loop's continuation, the per-pass
/// bound, and the convergence claim are all unexercised by it — replacing the `while` with an
/// `if` would leave it green.
#[tokio::test(flavor = "multi_thread")]
async fn a_ttl_pass_is_bounded_and_successive_passes_converge() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19703, &dir.path().join("a"), None).await;

    for _ in 0..5 {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, "ttl-test");
        headers.push(bundle::ES_TTL, "PT0.001S");
        node.node
            .submit_bundle(Bundle::single(Part::new(headers, b"x".to_vec())))
            .await
            .expect("submit");
    }
    assert_eq!(node.node.read_events().await.expect("read").len(), 5);

    let manager = || {
        TtlManager::new(node.node.clone())
            .with_max_events(2)
            .with_max_chunks_per_pass(2)
    };

    let proposed = manager().run_once().await.expect("first pass");
    assert_eq!(proposed, 2, "the pass must stop at its per-pass bound");
    assert_eq!(
        node.node.read_events().await.expect("read").len(),
        1,
        "two chunks of two should have removed four rows and stopped"
    );

    let proposed = manager().run_once().await.expect("second pass");
    assert_eq!(proposed, 1, "one chunk clears the remainder");
    assert!(
        node.node.read_events().await.expect("read").is_empty(),
        "successive passes must converge on the expired set"
    );

    // And then go quiet, rather than proposing entries forever against an empty backlog.
    assert_eq!(manager().run_once().await.expect("idle pass"), 0);
}

/// A projection type whose table was never built must not spin the loop.
///
/// This is the state *every* projection type is in today, since nothing creates
/// `{type}_projections` tables yet. If the probe reported work here, each pass would spend its
/// whole per-pass budget on entries that come back rejected, forever.
#[tokio::test(flavor = "multi_thread")]
async fn a_configured_but_unbuilt_projection_type_proposes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19704, &dir.path().join("a"), None).await;

    let proposed = TtlManager::new(node.node.clone())
        .with_projection_type("widget")
        .run_once()
        .await
        .expect("pass");

    assert_eq!(proposed, 0);
    assert!(node.node.read_events().await.expect("read").is_empty());
}

/// A `topic.created` or `topic.changed` with `body`, on the group-topic of `node`.
fn topic_control(
    node: &EventSorcererNode,
    kind: &'static str,
    body: serde_json::Value,
) -> Part<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, kind);
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, node.group_id.to_string());
    headers.push(bundle::CONTENT_TYPE, "application/json");
    Part::new(headers, body.to_string().into_bytes())
}

/// One TTL pass runs every recalculation to completion, oldest first, and then evicts the rows
/// that the recalculations made due.
///
/// `orders` gets two absolute recalculations: the first sets a `deleteAfter` in the past, the
/// second one far in the future. Taken oldest first, the second wins and the events survive;
/// taken newest first, they would be evicted. `metrics` gets one recalculation into the past, and
/// its event must be gone after the same pass, which fails if the sweeps run before the
/// recalculations.
#[tokio::test(flavor = "multi_thread")]
async fn a_ttl_pass_runs_recalculations_oldest_first_and_then_evicts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19709, &dir.path().join("a"), None).await;
    let far_future = 4_000_000_000_000i64;

    let declared = node
        .node
        .submit_bundle(Bundle::new(
            Headers::new(),
            vec![
                topic_control(
                    &node.node,
                    event_sorcerer_sdk::topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": event_sorcerer_sdk::topic::REGISTRY_TYPE,
                        "asProjection": true,
                        "ttl": "PT0S",
                        "tombstoneTtl": "PT0S",
                    }),
                ),
                topic_control(
                    &node.node,
                    event_sorcerer_sdk::topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": "orders",
                        "ttl": null,
                        "tombstoneTtl": "PT0S",
                    }),
                ),
                topic_control(
                    &node.node,
                    event_sorcerer_sdk::topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": "metrics",
                        "ttl": null,
                        "tombstoneTtl": "PT0S",
                    }),
                ),
            ],
        ))
        .await
        .expect("declare the topics");
    assert!(
        declared.parts.iter().all(|p| p.outcome == Outcome::Applied),
        "{declared:?}"
    );

    for topic in ["orders", "orders", "metrics"] {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, topic);
        node.node
            .submit_bundle(Bundle::single(Part::new(
                headers,
                topic.as_bytes().to_vec(),
            )))
            .await
            .expect("submit");
    }

    for (topic, delete_after) in [("orders", 1), ("orders", far_future), ("metrics", 1)] {
        let changed = node
            .node
            .submit_bundle(Bundle::single(topic_control(
                &node.node,
                event_sorcerer_sdk::topic::TOPIC_CHANGED,
                serde_json::json!({
                    "name": topic,
                    "ttl": null,
                    "recalculateExisting": { "mode": "absolute", "deleteAfter": delete_after },
                }),
            )))
            .await
            .expect("submit topic.changed");
        assert_eq!(changed.parts[0].outcome, Outcome::Applied);
    }
    assert_eq!(
        node.node
            .ongoing_ttl_recalcs()
            .await
            .expect("recalcs")
            .len(),
        3
    );

    TtlManager::new(node.node.clone())
        .run_once()
        .await
        .expect("pass");

    assert_eq!(
        node.node.ongoing_ttl_recalcs().await.expect("recalcs"),
        vec![],
        "one pass runs every recalculation to completion"
    );
    let stored: Vec<(String, Option<i64>)> = node
        .node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .filter(|e| e.event_kind == "test.happened")
        .map(|e| (e.topic, e.delete_after))
        .collect();
    assert_eq!(
        stored,
        vec![
            ("orders".to_string(), Some(far_future)),
            ("orders".to_string(), Some(far_future)),
        ],
        "the later recalculation of orders wins, and metrics is evicted in the same pass"
    );
}

/// A large recalculation proposes at most the per-pass bound of chunks, so the eviction sweeps
/// still get their turn, and the next pass carries on where it stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_ttl_pass_bounds_its_recalculation_chunks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19712, &dir.path().join("a"), None).await;

    let declared = node
        .node
        .submit_bundle(Bundle::new(
            Headers::new(),
            vec![
                topic_control(
                    &node.node,
                    event_sorcerer_sdk::topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": event_sorcerer_sdk::topic::REGISTRY_TYPE,
                        "asProjection": true,
                        "ttl": "PT0S",
                        "tombstoneTtl": "PT0S",
                    }),
                ),
                topic_control(
                    &node.node,
                    event_sorcerer_sdk::topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": "orders",
                        "ttl": null,
                        "tombstoneTtl": "PT0S",
                    }),
                ),
            ],
        ))
        .await
        .expect("declare the topics");
    assert!(
        declared.parts.iter().all(|p| p.outcome == Outcome::Applied),
        "{declared:?}"
    );
    for _ in 0..3 {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, "orders");
        node.node
            .submit_bundle(Bundle::single(Part::new(headers, b"x".to_vec())))
            .await
            .expect("submit");
    }
    let changed = node
        .node
        .submit_bundle(Bundle::single(topic_control(
            &node.node,
            event_sorcerer_sdk::topic::TOPIC_CHANGED,
            serde_json::json!({
                "name": "orders",
                "ttl": null,
                "recalculateExisting": { "mode": "absolute", "deleteAfter": 4_000_000_000_000i64 },
            }),
        )))
        .await
        .expect("submit topic.changed");
    assert_eq!(changed.parts[0].outcome, Outcome::Applied);

    let manager = || {
        TtlManager::new(node.node.clone())
            .with_max_events(1)
            .with_max_chunks_per_pass(2)
    };
    assert_eq!(manager().run_once().await.expect("first pass"), 2);
    assert_eq!(
        node.node
            .ongoing_ttl_recalcs()
            .await
            .expect("recalcs")
            .len(),
        1,
        "two chunks of one event cannot finish three events"
    );

    manager().run_once().await.expect("second pass");
    assert_eq!(
        node.node.ongoing_ttl_recalcs().await.expect("recalcs"),
        vec![],
        "the next pass finishes the recalculation"
    );
}

/// Clients see the `duplicate` and `rejected` per-part outcomes through the publish answer.
///
/// A Gate 2 rejection is a *successful* publish carrying a per-part verdict. The `rejected` error
/// comes only from the checks that run before anything is proposed: the limits, the decoder, the
/// allow-list and Gate 1.
#[tokio::test(flavor = "multi_thread")]
async fn the_publish_answer_reports_duplicate_and_rejected_outcomes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19705, &dir.path().join("a"), None).await;
    let event_id = Uuid::now_v7().to_string();

    let post = |kind: &'static str, id: String, body: Vec<u8>| {
        let addr = node.addr.clone();
        async move {
            common::publish(
                &addr,
                GROUP,
                &[
                    (bundle::ES_EVENT_KIND, kind),
                    (bundle::ES_TTL, "null"),
                    (bundle::ES_ID, &id),
                    (bundle::ES_TOPIC, "http-test"),
                ],
                body,
            )
            .await
        }
    };

    let first = post("test.happened", event_id.clone(), b"original".to_vec())
        .await
        .expect("publish");
    assert_eq!(first.outcome(0), "applied");

    let second = post("test.happened", event_id, b"resent".to_vec())
        .await
        .expect("a duplicate is a no-op, not an error");
    assert_eq!(second.outcome(0), "duplicate");
    assert_eq!(second.reason(0), None);

    // A Gate 2 rejection: a projection chunk naming a type whose table does not exist.
    let chunk = TtlChunkBody::projection("nonexistent", 10);
    let rejected = post(
        PROJECTION_ENTRY_TTL_CHUNK,
        Uuid::now_v7().to_string(),
        chunk.encode(),
    )
    .await
    .expect("a Gate 2 rejection is not an error");
    assert_eq!(rejected.outcome(0), "rejected");
    assert!(
        rejected
            .reason(0)
            .is_some_and(|r| r.contains("nonexistent_projections")),
        "the rejection must carry the reason the demux built: {rejected:?}"
    );

    // Only the one real event landed; neither the duplicate nor the chunk added a row.
    assert_eq!(node.node.read_events().await.expect("read").len(), 1);
}

/// `es-atomic: false` has to survive the WebSocket's publish path.
///
/// The publish handler collects the document's `es-*` headers into the outer block. If it dropped
/// this one, a rejected part would take its bundle-mates down, and a partial-success submission
/// would silently become a total rollback.
#[tokio::test(flavor = "multi_thread")]
async fn es_atomic_false_survives_the_publish_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19706, &dir.path().join("a"), None).await;

    let chunk = String::from_utf8(TtlChunkBody::projection("nonexistent", 10).encode())
        .expect("chunk body is utf-8");
    let body = format!(
        "--{b}\r\n{kind}: test.happened\r\n{ttl}: null\r\n{id}: {id0}\r\n{topic}: atomic-test\r\n\r\nfirst\r\n\
--{b}\r\n{kind}: {chunk_kind}\r\n{ttl}: null\r\n{id}: {id1}\r\n{topic}: atomic-test\r\n\r\n{chunk}\r\n\
--{b}\r\n{kind}: test.happened\r\n{ttl}: null\r\n{id}: {id2}\r\n{topic}: atomic-test\r\n\r\nthird\r\n--{b}--\r\n",
        b = "BOUNDARY",
        kind = bundle::ES_EVENT_KIND,
        ttl = bundle::ES_TTL,
        id = bundle::ES_ID,
        topic = bundle::ES_TOPIC,
        chunk_kind = PROJECTION_ENTRY_TTL_CHUNK,
        id0 = Uuid::now_v7(),
        id1 = Uuid::now_v7(),
        id2 = Uuid::now_v7(),
    );

    let content_type = ("content-type", "multipart/x-es-bundle; boundary=BOUNDARY");
    let response = common::publish(
        &node.addr,
        GROUP,
        &[content_type, (bundle::ES_ATOMIC, "false")],
        body.clone(),
    )
    .await
    .expect("ws publish");

    assert_eq!(response.parts.len(), 3, "{response:?}");
    assert_eq!(response.outcome(0), "applied");
    assert_eq!(response.outcome(1), "rejected");
    assert_eq!(response.outcome(2), "applied");

    let rows = node.node.read_events().await.expect("read");
    assert_eq!(rows.len(), 2, "the two sound events must have committed");
    assert_eq!((rows[0].part, rows[1].part), (0, 2));

    // The control: the identical submission *without* the header is atomic by default and lands
    // nothing. If the header were being dropped, both halves would look like this one.
    let body = body.replace("atomic-test", "atomic-control");
    let response = common::publish(&node.addr, GROUP, &[content_type], body)
        .await
        .expect("ws publish");

    assert!(
        response.outcomes().all(|o| o == "rejected"),
        "an atomic bundle rolls back whole, so no part may still claim it applied: {response:?}"
    );
    assert_eq!(
        node.node.read_events().await.expect("read").len(),
        2,
        "the control must have added nothing"
    );
}

/// A governing ceiling beyond the largest TTL is refused when it is configured, so it never
/// reaches a stamp.
///
/// The ceiling is stamped as an ISO 8601 duration and read back at Gate 2, which refuses one
/// above the largest TTL and so would reject **every bundle the group accepts**, on every
/// member. The check on the `group.configured` value is what keeps the stamp total, and the
/// group keeps writing with no ceiling.
#[tokio::test(flavor = "multi_thread")]
async fn a_governing_ttl_too_large_to_stamp_is_refused_rather_than_poisoning_the_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19707, &dir.path().join("a"), None).await;

    let mut config = Headers::new();
    config.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
    config.push(bundle::ES_TTL, "null");
    config.push(bundle::ES_ID, Uuid::now_v7().to_string());
    config.push(bundle::ES_TOPIC, node.node.group_id.to_string());
    config.push(bundle::CONTENT_TYPE, "application/json");
    let response = node
        .node
        .submit_bundle(Bundle::single(Part::new(
            config,
            group_config::GroupConfiguredBody::new(group_config::GOVERNING_TTL_KEY, "P999999D")
                .encode(),
        )))
        .await
        .expect("submit group.configured");
    assert!(
        matches!(response.parts[0].outcome, Outcome::Rejected(_)),
        "{:?}",
        response.parts[0].outcome
    );

    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, "ttl-test");
    let response = node
        .node
        .submit_bundle(Bundle::single(Part::new(headers, b"x".to_vec())))
        .await
        .expect("submit");

    assert!(
        matches!(response.parts[0].outcome, Outcome::Applied),
        "a refused ceiling must leave the group writable: {:?}",
        response.parts[0].outcome
    );
    let rows: Vec<_> = node
        .node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .filter(|row| row.topic == "ttl-test")
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].delete_after, None,
        "no ceiling and no request: never"
    );
}

/// A bundle over `--max-bundle-bytes`'s default is refused before anything is proposed, with a
/// client error, rather than being replicated until it fails or hangs.
///
/// The limit is taken from the CLI parser rather than from the constant, so that this covers the
/// default that the parser produces. The wiring in `main.rs` is repeated here by hand, not
/// exercised.
#[tokio::test(flavor = "multi_thread")]
async fn a_bundle_over_the_default_limit_is_rejected_before_it_is_proposed() {
    use clap::Parser as _;

    let limit = api::cli::Cli::try_parse_from([
        "api",
        "--storage-root",
        "/unused",
        "--http-addr",
        "127.0.0.1:0",
        "--group",
        &GROUP.to_string(),
    ])
    .expect("the defaults parse")
    .max_bundle_bytes(RaftTimeouts::DEFAULT.heartbeat_interval);

    let dir = tempfile::tempdir().expect("tempdir");
    let id = Uuid::now_v7();
    let addr = "127.0.0.1:19710".to_string();
    let base_url = url::Url::parse(&format!(
        "http://{addr}{}",
        api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, GROUP)
    ))
    .expect("url");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: GROUP,
            instance_id: id,
            base_url: EsNode::new(base_url).expect("valid RAFT URL"),
            storage: storage(&dir.path().join("a")),
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node")
        .with_limits(SubmissionLimits {
            max_encoded_bytes: Some(limit),
            max_parts: None,
        }),
    );
    let app = api::routes::router(
        Groups::new([node.clone()]),
        api::routes::DEFAULT_RAFT_PREFIX,
        Some(limit),
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    node.bootstrap(std::collections::BTreeMap::from([node.self_as_member()]))
        .await
        .expect("bootstrap");
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.metrics().current_leader.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("single member did not become leader");
    let last_log_before = node.metrics().last_log_index;

    let ws_post =
        |size: usize| post_event(&addr, "test.happened", "limit-test", vec![b'x'; size], &[]);
    let http_post = |size: usize| {
        let addr = addr.clone();
        async move {
            reqwest::Client::new()
                .post(format!("http://{addr}/events/v1/{GROUP}"))
                .header(bundle::ES_EVENT_KIND, "test.happened")
                .header(bundle::ES_TTL, "null")
                .header(bundle::ES_ID, Uuid::now_v7().to_string())
                .header(bundle::ES_TOPIC, "limit-test")
                .body(vec![b'x'; size])
                .timeout(Duration::from_secs(30))
                .send()
                .await
                .expect("http publish")
        }
    };

    // A body exactly at the limit passes the transport's own check, and the bundle composed from
    // it (the body plus its headers) is over the limit, so the decoder's size check refuses it
    // before Gate 1 runs. Both transports are checked, because each sets its own body limit from
    // `--max-bundle-bytes`.
    let at_limit = ws_post(limit)
        .await
        .expect_err("the size check must refuse it");
    assert_eq!(at_limit.code, "rejected", "{at_limit:?}");
    assert!(
        at_limit
            .message
            .contains(&format!("over the {limit}-byte limit")),
        "{at_limit:?}"
    );
    let at_limit = http_post(limit).await;
    assert_eq!(at_limit.status(), 400);
    let text = at_limit.text().await.expect("body");
    assert!(
        text.contains(&format!("over the {limit}-byte limit")),
        "{text}"
    );

    // A body over the limit is refused by the transport before the decoder sees it.
    let over = ws_post(limit + 1)
        .await
        .expect_err("the socket must refuse it");
    assert_eq!(over.code, "too-large", "{over:?}");
    assert_eq!(http_post(limit + 1).await.status(), 413);

    assert_eq!(
        node.metrics().last_log_index,
        last_log_before,
        "a rejected bundle must not reach the log"
    );
    assert!(node.read_events().await.expect("read").is_empty());
    server.abort();
}

/// A peer body that cannot be decoded, such as the JSON that the peer RPC used to send, is
/// answered with a 400 that names the RPC, and never reaches openraft. The request names this
/// member, so that the target check passes and the body is what is refused. A checkpoint is
/// refused for the vote that it lacks, before its body is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_request_that_cannot_be_decoded_gets_a_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let member = spawn_single_member(19711, &dir.path().join("a"), None).await;
    let last_log_before = member.node.metrics().last_log_index;

    for rpc in ["append", "checkpoint"] {
        let resp = reqwest::Client::new()
            .post(format!("{}/{rpc}", member.base_url))
            .header(
                event_sorcerer_sdk::routes::ES_TARGET_MEMBER,
                member.node.id.to_string(),
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(r#"{"vote":{},"entries":[]}"#)
            .send()
            .await
            .expect("http");
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{rpc}");
        let body = resp.text().await.expect("body");
        assert!(body.starts_with(&format!("{rpc}: ")), "{rpc}: {body}");
    }
    assert_eq!(member.node.metrics().last_log_index, last_log_before);
    member.kill().await;
}

/// A member that falls behind the oldest entry its leader keeps catches up from a checkpoint,
/// streamed over the real peer routes, and ends with the same events, binary bodies included.
///
/// Checkpoints are taken every few entries and keep no log behind them, so the leader purges
/// the entries that the stopped member missed. That member can then only catch up from a
/// checkpoint, which also has to replace the state it already held.
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_member_catches_up_from_a_streamed_checkpoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let checkpoints = CheckpointPolicy {
        every_entries: 5,
        keep_entries: 0,
    };
    let ports = [19971, 19972, 19973];
    let roots = ports.map(|port| dir.path().join(port.to_string()));
    let mut nodes = Vec::new();
    for (port, root) in ports.iter().zip(&roots) {
        nodes.push(
            spawn_node_as_with(Uuid::now_v7(), *port, root, "/raft", None, checkpoints)
                .await
                .expect("open node"),
        );
    }
    let leader_id = bootstrap_group(&nodes.iter().collect::<Vec<_>>()).await.id;
    let binary = |n: u8| {
        let mut body = (0..=255u8).collect::<Vec<_>>();
        body.extend_from_slice(b"\r\n\r\nContent-Length: 0\r\n\r\n");
        body.push(n);
        body
    };
    let leader = nodes.iter().find(|n| n.id == leader_id).expect("leader");
    for n in 0..3 {
        leader
            .node
            .submit_bundle(one_event(&binary(n)))
            .await
            .expect("submit before the stop");
    }

    let lagging_idx = nodes
        .iter()
        .position(|n| n.id != leader_id)
        .expect("a follower");
    let lagging = nodes.remove(lagging_idx);
    let lagging_id = lagging.id;
    tokio::time::timeout(Duration::from_secs(10), async {
        while lagging.node.read_events().await.expect("read").len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the follower never applied the first events");
    let behind = lagging.node.metrics().last_log_index.expect("a log");
    lagging.kill().await;
    let _ = lagging.server.await;
    drop(lagging.node);

    let leader_id = agreed_leader(&nodes.iter().collect::<Vec<_>>()).await.id;
    let leader = nodes.iter().find(|n| n.id == leader_id).expect("leader");
    for n in 3..30 {
        leader
            .node
            .submit_bundle(one_event(&binary(n)))
            .await
            .expect("submit while the follower is stopped");
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while leader.node.metrics().purged.map(|id| id.index) <= Some(behind + 1) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the leader never purged the entries the stopped follower needs");
    let expected = leader.node.read_events().await.expect("read leader");
    assert_eq!(expected.len(), 30);

    let restarted = spawn_node_as_with(
        lagging_id,
        ports[lagging_idx],
        &roots[lagging_idx],
        "/raft",
        None,
        checkpoints,
    )
    .await
    .expect("restart the follower");
    nodes.push(restarted);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if read_all(&nodes)
                .await
                .iter()
                .all(|events| events == &expected)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the restarted follower never caught up");
    assert_eq!(
        nodes
            .last()
            .expect("restarted")
            .node
            .staged_checkpoint()
            .await
            .expect("staged"),
        None
    );
    for node in &nodes {
        node.kill().await;
    }
}

/// Reads back, from the stopped member `id`'s storage, the whole checkpoint stream that it would
/// send as leader, with the meta it was taken at. The stream carries every kind of replicated
/// state that a checkpoint holds (`event_sorcerer_sdk::storage::checkpoint`). The checkpoint id,
/// which is new for every checkpoint, is replaced by a nil id so that two streams compare equal.
async fn stopped_member_checkpoint(root: &Path, id: Uuid) -> (SnapshotMeta<Uuid, EsNode>, Vec<u8>) {
    let (_, mut state_machine, _) =
        event_sorcerer_sdk::storage::open(&storage(root), GROUP, id).expect("reopen");
    let snapshot = state_machine
        .get_current_snapshot()
        .await
        .expect("get checkpoint")
        .expect("a member that has applied entries has a checkpoint");
    let CheckpointData::Source(source) = *snapshot.snapshot else {
        panic!("a member's own checkpoint is a source");
    };
    let checkpoint_id = source.id().to_string();
    let mut bytes = checkpoint::documents(Arc::new(std::sync::Mutex::new(source)), None)
        .map(|chunk| chunk.expect("read the checkpoint"))
        .fold(Vec::new(), |mut all, chunk| async move {
            all.extend_from_slice(&chunk);
            all
        })
        .await;
    let nil = Uuid::nil().to_string();
    let mut at = 0;
    while at + checkpoint_id.len() <= bytes.len() {
        if bytes[at..].starts_with(checkpoint_id.as_bytes()) {
            bytes[at..at + nil.len()].copy_from_slice(nil.as_bytes());
            at += nil.len();
        } else {
            at += 1;
        }
    }
    let mut meta = snapshot.meta;
    meta.snapshot_id = nil;
    (meta, bytes)
}

/// A learner with empty storage joins a group whose leader has purged the log entries that hold
/// the group's state, so it can only get that state from a checkpoint. It ends with the same
/// stored state as the leader, and receives the entries written after it joined.
///
/// The state covers each kind that a checkpoint carries: events (with binary bodies and links),
/// an expired event's tombstone, projection rows, a projection tombstone, a bypassed write (which
/// is never logged), a projection type with no rows, `es.consumers`, the topic registry, group
/// configuration, retained unstored parts, an ongoing chain purge and an ongoing TTL
/// recalculation. No node here runs the TTL or purge loops, so the last two stay ongoing.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_learner_catches_up_with_a_group_whose_log_was_purged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let checkpoints = CheckpointPolicy {
        every_entries: 10,
        keep_entries: 0,
    };
    let ports = [19961, 19962, 19963, 19964];
    let roots = ports.map(|port| dir.path().join(port.to_string()));
    let mut nodes = Vec::new();
    for (port, root) in ports.iter().zip(&roots).take(3) {
        nodes.push(
            spawn_node_as_with(Uuid::now_v7(), *port, root, "/raft", None, checkpoints)
                .await
                .expect("open node"),
        );
    }
    let members = nodes.iter().collect::<Vec<_>>();
    let first_leader = bootstrap_group(&members).await;

    // The registry and `widgets`. This must be the group's first application entry, because only
    // that entry may declare the topic registry (ADR 0013).
    declare_widgets_with_consensus(&first_leader.addr, "optional").await;
    let applied = |node: &TestNode| node.node.metrics().last_applied.map(|id| id.index);
    tokio::time::timeout(Duration::from_secs(10), async {
        while members.iter().any(|n| applied(n) < applied(first_leader)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the followers never applied the declaration");
    let submit = |parts: Vec<Part<'static>>| {
        let members = &members;
        async move {
            let (response, _) = submit_on_leader(members, Bundle::new(Headers::new(), parts))
                .await
                .expect("submit");
            assert!(
                response.parts.iter().all(|p| p.outcome == Outcome::Applied),
                "{response:?}"
            );
        }
    };
    let control = |kind, body| topic_control(&first_leader.node, kind, body);
    // From here on, each entry keeps the bytes of its parts that do not become events.
    submit(vec![group_configured(
        GROUP,
        group_config::UNSTORED_PART_RETENTION_KEY,
        "P30D",
    )])
    .await;
    submit(vec![
        control(
            topic::TOPIC_CREATED,
            serde_json::json!({
                "name": "gadgets", "asProjection": true, "ttl": null, "tombstoneTtl": null,
            }),
        ),
        control(
            topic::TOPIC_CREATED,
            serde_json::json!({ "name": "orders", "ttl": null, "tombstoneTtl": null }),
        ),
    ])
    .await;

    let event = |id: Uuid, ttl: &'static str, body: Vec<u8>| {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_TTL, ttl);
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, "orders");
        Part::new(headers, body)
    };
    let (kept, expired) = (Uuid::now_v7(), Uuid::now_v7());
    let mut binary = (0..=255u8).collect::<Vec<_>>();
    binary.extend_from_slice(b"\r\n\r\nContent-Length: 0\r\n\r\n");
    submit(vec![
        event(kept, "null", binary),
        event(expired, "PT0.001S", b"expires".to_vec()),
    ])
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (_, leader) = on_leader(&members, |leader| async move {
                TtlManager::new(leader.node.clone()).run_once().await
            })
            .await
            .expect("ttl pass");
            if leader
                .node
                .read_event_by_id(&expired.to_string())
                .await
                .expect("read")
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the event never expired");

    let widgets = common::sorted_ids(3);
    submit(vec![
        common::upserted(&widgets[0], 1, "kept"),
        common::upserted(&widgets[1], 1, "deleted later"),
    ])
    .await;
    submit(vec![common::deleted(&widgets[1], 2)]).await;
    let mut bypassed = common::upserted(&widgets[2], 1, "bypassed");
    bypassed
        .headers
        .push(bundle::ES_CONSENSUS, bundle::ES_CONSENSUS_BYPASS);
    let bypassed = [bypassed];
    let ((status, body), _) = retry_on_leader(
        &members,
        |leader| post_parts(&leader.addr, &[], &bypassed),
        |(status, _): &(reqwest::StatusCode, String)| {
            *status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        },
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    for node in &members {
        wait_for_widget(node, &widgets[2], b"bypassed").await;
    }

    let mut ack = Headers::new();
    ack.push(bundle::ES_EVENT_KIND, "ack");
    ack.push(bundle::ES_TTL, "null");
    ack.push(bundle::ES_ID, Uuid::now_v7().to_string());
    ack.push(bundle::ES_TOPIC, "es.acks");
    ack.push(bundle::ES_LINKS, format!(r#"{{"acks":"{kept}"}}"#));
    ack.push(bundle::ES_CONSUMER, common::CONSUMER);
    submit(vec![Part::new(ack, Vec::new())]).await;

    let chain_root = Uuid::now_v7();
    submit(vec![
        linked_event(chain_root, b"root", "unrelated", chain_root),
        linked_event(Uuid::now_v7(), b"member", "physical", chain_root),
    ])
    .await;
    submit_on_leader(
        &members,
        evict::request_bundle(
            Uuid::now_v7().to_string(),
            &evict::EvictRequestBody::new(chain_root.to_string(), "physical"),
        ),
    )
    .await
    .expect("request a purge");
    submit(vec![control(
        topic::TOPIC_CHANGED,
        serde_json::json!({
            "name": "orders",
            "ttl": null,
            "recalculateExisting": { "mode": "absolute", "deleteAfter": 4_000_000_000_000i64 },
        }),
    )])
    .await;
    submit(vec![group_configured(
        GROUP,
        group_config::GOVERNING_TTL_KEY,
        "P3650D",
    )])
    .await;

    // Every entry that made the state above is at or before this index. Write until every voter
    // has purged its log through it, so that whichever of them leads cannot send those entries.
    let state_index = agreed_leader(&members)
        .await
        .node
        .metrics()
        .last_applied
        .expect("applied")
        .index;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !members
            .iter()
            .all(|n| n.node.metrics().purged.map(|id| id.index) >= Some(state_index))
        {
            submit(one_event(b"filler").parts).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the voters never purged their logs through the state");

    // The learner keeps the default checkpoint policy, which takes no checkpoint of its own in a
    // log this short. A checkpoint that it reports therefore came from the leader.
    let learner = spawn_node(ports[3], &roots[3], "/raft").await;
    assert_eq!(learner.node.metrics().last_log_index, None);
    assert_eq!(learner.node.read_events().await.expect("read"), vec![]);

    on_leader(&members, |leader| {
        leader
            .node
            .add_learner(learner.id, learner.base_url.clone())
    })
    .await
    .expect("add the learner");
    // An entry written after the learner joined.
    submit(vec![event(Uuid::now_v7(), "null", b"after".to_vec())]).await;

    let leader = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let leader = agreed_leader(&members).await;
            if learner.node.metrics().last_applied == leader.node.metrics().last_applied {
                break leader;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the learner never applied what the leader has");
    assert!(learners(leader).contains(&learner.id));

    // The checkpoint path: the learner holds a checkpoint that covers the purged entries.
    let installed = learner.node.metrics().snapshot.map(|id| id.index);
    assert!(
        installed >= Some(state_index),
        "{installed:?} {state_index}"
    );
    assert_eq!(
        learner.node.staged_checkpoint().await.expect("staged"),
        None
    );

    // The fixture holds the state that it is meant to, and the learner answers reads with it.
    let events = leader.node.read_events().await.expect("read leader");
    assert_eq!(learner.node.read_events().await.expect("read"), events);
    let purges = leader.node.ongoing_purges().await.expect("purges");
    assert_eq!(purges.len(), 1);
    assert_eq!(learner.node.ongoing_purges().await.expect("purges"), purges);
    let recalcs = leader.node.ongoing_ttl_recalcs().await.expect("recalcs");
    assert_eq!(recalcs.len(), 1);
    assert_eq!(
        learner.node.ongoing_ttl_recalcs().await.expect("recalcs"),
        recalcs
    );
    let config = leader.node.group_config().await.expect("config");
    assert!(config.contains_key(group_config::GOVERNING_TTL_KEY));
    assert!(config.contains_key(group_config::UNSTORED_PART_RETENTION_KEY));
    assert_eq!(learner.node.group_config().await.expect("config"), config);
    let types = leader.node.projection_types().await.expect("types");
    let gadgets = topic::ProjectionType::new("gadgets").expect("a valid name");
    assert!(types.contains(&gadgets), "{types:?}");
    assert_eq!(learner.node.projection_types().await.expect("types"), types);
    // Link edges are not in the stream: the install rebuilds them from the events.
    let chain_root = chain_root.to_string();
    let links = leader
        .node
        .links_to("cluster-test", &chain_root, None)
        .await
        .expect("links");
    assert!(links.as_ref().is_some_and(|links| !links.is_empty()));
    assert_eq!(
        learner
            .node
            .links_to("cluster-test", &chain_root, None)
            .await
            .expect("links"),
        links
    );

    // Compare everything that a checkpoint stream carries. Link edges, the log and the vote are
    // not in the stream. The followers stop first: a leader without a quorum commits nothing more.
    let (leader_id, learner_id) = (leader.id, learner.id);
    let leader_at = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("the leader is a voter");
    let leader_root = &roots[leader_at];
    let leader = nodes.remove(leader_at);
    for n in nodes.into_iter().chain([learner, leader]) {
        n.kill().await;
        let _ = n.server.await;
    }

    let (mut log, _, _) = event_sorcerer_sdk::storage::open(&storage(&roots[3]), GROUP, learner_id)
        .expect("reopen the learner");
    let logged = openraft::RaftLogReader::try_get_log_entries(&mut log, ..=state_index)
        .await
        .expect("read the learner's log");
    assert!(
        logged.is_empty(),
        "the learner got purged entries from a log: {logged:?}"
    );
    drop(log);

    let (leader_meta, leader_state) = stopped_member_checkpoint(leader_root, leader_id).await;
    let (learner_meta, learner_state) = stopped_member_checkpoint(&roots[3], learner_id).await;
    let contains = |needle: &str| {
        leader_state
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    };
    for needle in [
        "es-meta-event-deleted-by: ",
        "es-meta-projection-deleted-by: ",
        "es-meta-projection-type: es.consumers",
        "es-meta-projection-type: es.topics",
        "es-meta-projection-type: widgets",
        "es-meta-unstored-delete-after: ",
        "es-meta-unstored-ranges: ",
    ] {
        assert!(contains(needle), "the checkpoint has no {needle}");
    }
    assert_eq!(learner_meta, leader_meta);
    assert!(
        learner_state == leader_state,
        "the stored state differs:\nleader:\n{}\nlearner:\n{}",
        String::from_utf8_lossy(&leader_state),
        String::from_utf8_lossy(&learner_state)
    );
}

/// Three nodes on `ports`, each with `checkpoints`, bootstrapped into one group. The third is the
/// follower that `gate` holds behind: while the gate is closed, its RAFT routes answer 503, and
/// a long election timeout keeps it from standing for election while it hears nothing from the
/// leader. Returns the nodes and the leader's index, once the follower has applied what the
/// leader has. The gate must be open when this is called, and this does not change it.
async fn spawn_with_gated_follower(
    root: &Path,
    ports: [u16; 3],
    checkpoints: CheckpointPolicy,
    gate: &Arc<AtomicBool>,
) -> (Vec<TestNode>, usize) {
    let mut nodes = Vec::new();
    for (i, port) in ports.into_iter().enumerate() {
        let mut options = NodeOptions {
            checkpoints,
            ..NodeOptions::default()
        };
        if i == 2 {
            options.raft_timeouts = RaftTimeouts {
                heartbeat_interval: Duration::from_millis(100),
                election_timeout_min: Duration::from_secs(60),
                election_timeout_max: Duration::from_secs(120),
            };
            options.raft_gate = Some(gate.clone());
        }
        nodes.push(
            spawn_node_with_options(
                Uuid::now_v7(),
                port,
                &root.join(port.to_string()),
                "/raft",
                options,
            )
            .await
            .expect("open node"),
        );
    }
    let leader_id = bootstrap_group(&nodes.iter().collect::<Vec<_>>()).await.id;
    let leader = nodes
        .iter()
        .position(|node| node.id == leader_id)
        .expect("leader");
    assert_ne!(
        leader, 2,
        "the node with the long election timeout never stands for election"
    );
    // Until the leader has committed the first entry of its term, what it has applied can be
    // behind the bootstrap, and the comparison below would pass on a follower that has nothing.
    nodes[leader]
        .node
        .prepare_read(
            event_sorcerer_sdk::bundle::read::ReadMode::LinearCatchup,
            Duration::from_secs(10),
        )
        .await
        .expect("the leader never applied the first entry of its term");
    let applied = |node: &TestNode| node.node.metrics().last_applied.map(|id| id.index);
    tokio::time::timeout(Duration::from_secs(10), async {
        while applied(&nodes[2]) < applied(&nodes[leader]) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the follower never applied the bootstrap entries");
    (nodes, leader)
}

/// A follower that has not applied a projection type's `topic.created` takes a `projections`
/// subscribe to the type. It sends `current-rows` and `caught-up` with no rows between them,
/// and then the type's rows once it catches up (ADR 0017).
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_follower_sends_the_rows_of_a_type_created_after_the_subscribe() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let (nodes, leader) = spawn_with_gated_follower(
        dir.path(),
        [19991, 19992, 19993],
        CheckpointPolicy::default(),
        &gate,
    )
    .await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);

    gate.store(true, Ordering::SeqCst);
    common::declare_projection_type(&leader.addr, GROUP, common::WIDGETS).await;
    assert_eq!(
        follower
            .node
            .lookup_topic(common::WIDGETS)
            .await
            .expect("lookup"),
        None,
        "the gated follower has not applied the type's topic.created"
    );

    let mut socket = common::connect(&follower.addr).await;
    let group = GROUP.to_string();
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", &group),
            ("es-meta-topic", common::WIDGETS),
        ],
    )
    .await;
    let current_rows = common::receive(&mut socket).await;
    assert_eq!(
        common::op(&current_rows),
        "current-rows",
        "{:?}",
        current_rows.headers
    );
    let caught_up = common::receive(&mut socket).await;
    assert_eq!(
        common::op(&caught_up),
        "caught-up",
        "{:?}",
        caught_up.headers
    );

    let id = Uuid::now_v7().to_string();
    common::post_applied(&leader.addr, GROUP, &[common::upserted(&id, 1, "a")]).await;
    gate.store(false, Ordering::SeqCst);
    let row = common::receive(&mut socket).await;
    assert_eq!(common::op(&row), "event", "{:?}", row.headers);
    assert_eq!(row.headers.get("es-meta-sub"), Some("rows"));
    assert_eq!(
        row.headers.get(bundle::ES_EVENT_KIND),
        Some(event_sorcerer_sdk::topic::PROJECTION_ENTRY_UPSERTED)
    );
    assert_eq!(row.headers.get(bundle::ES_ID), Some(id.as_str()));
    assert_eq!(&row.body[..], b"a");
    for node in &nodes {
        node.kill().await;
    }
}

/// A gated follower takes an `events` subscribe to a topic that it does not know. While it is
/// gated, the leader creates the topic as a projection type and purges the log behind a
/// checkpoint, so the follower can only catch up by installing that checkpoint. The install
/// carries the `topic.created` without a registry write on the feed, so only the lookup that
/// follows the install can end the subscription with `wrong-kind` (ADR 0017).
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_install_ends_a_subscription_whose_kind_it_contradicts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let checkpoints = CheckpointPolicy {
        every_entries: 5,
        keep_entries: 0,
    };
    let (nodes, leader) =
        spawn_with_gated_follower(dir.path(), [19994, 19995, 19996], checkpoints, &gate).await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);

    gate.store(true, Ordering::SeqCst);
    let behind = follower.node.metrics().last_log_index.expect("a log");
    let mut socket = common::connect(&follower.addr).await;
    let group = GROUP.to_string();
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", common::CONSUMER),
            ("es-meta-group", &group),
            ("es-meta-topic", common::WIDGETS),
        ],
    )
    .await;
    let caught_up = common::receive(&mut socket).await;
    assert_eq!(
        common::op(&caught_up),
        "caught-up",
        "{:?}",
        caught_up.headers
    );

    common::declare_projection_type(&leader.addr, GROUP, common::WIDGETS).await;
    for n in 0..12u8 {
        leader
            .node
            .submit_bundle(one_event(&[n]))
            .await
            .expect("submit while the follower is gated");
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while leader.node.metrics().purged.map(|id| id.index) <= Some(behind + 1) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the leader never purged the entries the gated follower needs");

    gate.store(false, Ordering::SeqCst);
    let error = common::receive(&mut socket).await;
    assert_eq!(common::op(&error), "error", "{:?}", error.headers);
    assert_eq!(error.headers.get("es-meta-code"), Some("wrong-kind"));
    assert_eq!(error.headers.get("es-meta-sub"), Some("s1"));
    for node in &nodes {
        node.kill().await;
    }
}

/// A part with an `es-links` header naming one target.
fn linked_event(id: Uuid, body: &[u8], key: &str, target: Uuid) -> Part<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, id.to_string());
    headers.push(bundle::ES_TOPIC, "cluster-test");
    headers.push(bundle::ES_LINKS, format!(r#"{{"{key}":"{target}"}}"#));
    Part::new(headers, body.to_vec())
}

/// A chain purge, end to end across three members.
///
/// The request records its purge on every member in the request's own `apply()`. The leader's
/// purge loop then proposes chunks until one leaves the chain empty, and every member, the
/// followers included, ends with the same store: the chain gone, the distractor kept, the
/// request, progress and completion events identical, and no ongoing purge left.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_purge_is_driven_by_the_log_and_converges_across_members() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = vec![
        spawn_node(19811, &dir.path().join("a"), "/raft").await,
        spawn_node(19812, &dir.path().join("b"), "/raft").await,
        spawn_node(19813, &dir.path().join("c"), "/raft").await,
    ];
    let members = nodes.iter().collect::<Vec<_>>();
    bootstrap_group(&members).await;

    // R <- A <- B under `physical`, and X linking to A under `logical` only. R's self-link is
    // under a key the purge does not follow.
    let (r, a, b, x) = (
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
    );
    submit_on_leader(
        &members,
        Bundle::single(linked_event(r, b"R", "unrelated", r)),
    )
    .await
    .expect("submit root");
    submit_on_leader(
        &members,
        Bundle::single(linked_event(a, b"A", "physical", r)),
    )
    .await
    .expect("submit A");
    submit_on_leader(
        &members,
        Bundle::new(
            Headers::new(),
            vec![
                linked_event(b, b"B", "physical", a),
                linked_event(x, b"X", "logical", a),
            ],
        ),
    )
    .await
    .expect("submit B and X");

    let request = Uuid::now_v7().to_string();
    let (response, _) = submit_on_leader(
        &members,
        evict::request_bundle(
            request.clone(),
            &evict::EvictRequestBody::new(r.to_string(), "physical"),
        ),
    )
    .await
    .expect("submit the request");
    assert_eq!(response.parts[0].outcome, Outcome::Applied);

    // Every member records the purge from the request's own entry, before any chunk exists.
    wait_for_purge_on_every_member(&nodes).await;

    // The pass proposes two chunks. If the leader changes between them, the repeat proposes only
    // the chunk that remains, so the pass's count is not checked here; the tallies below show
    // both chunks.
    let (_, leader) = on_leader(&members, |leader| async move {
        PurgeManager::new(leader.node.clone())
            .with_max_events(2)
            .run_once()
            .await
    })
    .await
    .expect("purge pass");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let applied = read_all(&nodes).await;
            let mut quiet = true;
            for n in &nodes {
                quiet &= n.node.ongoing_purges().await.expect("purges").is_empty();
            }
            if quiet && applied.iter().all(|events| events == &applied[0]) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the purge did not converge across all 3 nodes");

    let converged = read_all(&nodes).await;
    let summary: Vec<(String, Vec<u8>)> = converged[0]
        .iter()
        .map(|e| (e.event_kind.clone(), e.body.clone()))
        .collect();
    let tally = |deleted: u64| evict::EvictTallyBody::new(&request, deleted).encode();
    assert_eq!(
        summary,
        vec![
            ("test.happened".to_string(), b"X".to_vec()),
            (
                evict::EVENTS_EVICT_IMMEDIATELY.to_string(),
                evict::EvictRequestBody::new(r.to_string(), "physical").encode()
            ),
            (evict::EVENTS_EVICT_PROGRESS.to_string(), tally(2)),
            (evict::EVENTS_EVICT_PROGRESS.to_string(), tally(1)),
            (evict::EVENTS_EVICT_COMPLETED.to_string(), tally(3)),
        ]
    );

    // Nothing left to do: an idle pass proposes nothing.
    let idle = PurgeManager::new(leader.node.clone())
        .run_once()
        .await
        .expect("idle purge pass");
    assert_eq!(idle, 0);
}

/// Purges run one at a time in request order, and a pass stops at its per-pass bound.
///
/// The request ids are chosen so that id order is the reverse of log order: a loop that picked
/// purges by request id, rather than by the request's position, would start on the wrong chain.
#[tokio::test(flavor = "multi_thread")]
async fn purges_run_in_request_order_and_a_pass_is_bounded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19708, &dir.path().join("a"), None).await;

    // Two chains under `physical`: R1 <- A1 and R2 <- A2.
    let (r1, a1, r2, a2) = (
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
    );
    for (event, body, target) in [
        (r1, b"R1", None),
        (a1, b"A1", Some(r1)),
        (r2, b"R2", None),
        (a2, b"A2", Some(r2)),
    ] {
        let part = match target {
            Some(target) => linked_event(event, body, "physical", target),
            None => linked_event(event, body, "unrelated", event),
        };
        node.node
            .submit_bundle(Bundle::single(part))
            .await
            .expect("submit chain member");
    }

    let (lower_id, higher_id) = (Uuid::now_v7().to_string(), Uuid::now_v7().to_string());
    for (request, root) in [(&higher_id, r1), (&lower_id, r2)] {
        node.node
            .submit_bundle(evict::request_bundle(
                request.clone(),
                &evict::EvictRequestBody::new(root.to_string(), "physical"),
            ))
            .await
            .expect("submit the request");
    }
    let bodies = || async {
        node.node
            .read_events()
            .await
            .expect("read")
            .into_iter()
            .filter(|e| e.event_kind == "test.happened")
            .map(|e| String::from_utf8(e.body).expect("utf8"))
            .collect::<Vec<_>>()
    };
    let one_at_a_time = || {
        PurgeManager::new(node.node.clone())
            .with_max_events(1)
            .with_max_chunks_per_pass(1)
    };

    assert_eq!(one_at_a_time().run_once().await.expect("first pass"), 1);
    assert_eq!(
        bodies().await,
        vec!["R1", "R2", "A2"],
        "the older request's chain goes first, newest member first"
    );

    assert_eq!(one_at_a_time().run_once().await.expect("second pass"), 1);
    assert_eq!(bodies().await, vec!["R2", "A2"]);
    let remaining = node.node.ongoing_purges().await.expect("purges");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].request_id, lower_id);

    let proposed = PurgeManager::new(node.node.clone())
        .with_max_events(1)
        .run_once()
        .await
        .expect("third pass");
    assert_eq!(proposed, 2, "an unbounded pass finishes the second purge");
    assert!(bodies().await.is_empty());

    let completions: Vec<evict::EvictTallyBody> = node
        .node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .filter(|e| e.event_kind == evict::EVENTS_EVICT_COMPLETED)
        .map(|e| evict::EvictTallyBody::decode(&e.body).expect("a tally body"))
        .collect();
    assert_eq!(
        completions,
        vec![
            evict::EvictTallyBody::new(&higher_id, 2),
            evict::EvictTallyBody::new(&lower_id, 2),
        ]
    );
}

/// What `addr` reports through `/cluster/{group}/eviction-cleanup`.
async fn eviction_cleanup_over_http(addr: &str) -> serde_json::Value {
    reqwest::get(format!("http://{addr}/cluster/{GROUP}/eviction-cleanup"))
        .await
        .expect("http eviction-cleanup")
        .json()
        .await
        .expect("decode eviction-cleanup")
}

/// After a chain purge completes, every member, the followers included, compacts its log through
/// the entry that completed it, so no member's log still holds a bundle that carried an evicted
/// event, and each member's eviction-cleanup route reports a `purged_through` at or past that
/// entry's log index.
#[tokio::test(flavor = "multi_thread")]
async fn every_member_compacts_its_log_past_a_completed_purge() {
    let dir = tempfile::tempdir().expect("tempdir");
    let roots = ["a", "b", "c"].map(|name| dir.path().join(name));
    let mut nodes = Vec::new();
    for (port, root) in [19831, 19832, 19833].iter().zip(&roots) {
        nodes.push(spawn_node(*port, root, "/raft").await);
    }
    let members = nodes.iter().collect::<Vec<_>>();
    bootstrap_group(&members).await;

    let (r, a) = (Uuid::now_v7(), Uuid::now_v7());
    submit_on_leader(
        &members,
        Bundle::single(linked_event(r, b"R", "unrelated", r)),
    )
    .await
    .expect("submit root");
    submit_on_leader(
        &members,
        Bundle::single(linked_event(a, b"A", "physical", r)),
    )
    .await
    .expect("submit A");
    submit_on_leader(
        &members,
        evict::request_bundle(
            Uuid::now_v7().to_string(),
            &evict::EvictRequestBody::new(r.to_string(), "physical"),
        ),
    )
    .await
    .expect("submit the request");
    // Wait until every member records the purge, so that a leader elected from here on has it.
    wait_for_purge_on_every_member(&nodes).await;
    let (proposed, leader) = on_leader(&members, |leader| async move {
        PurgeManager::new(leader.node.clone()).run_once().await
    })
    .await
    .expect("purge pass");
    assert_eq!(proposed, 1, "one chunk empties the chain");

    let completed_at = leader
        .node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .find(|e| e.event_kind == evict::EVENTS_EVICT_COMPLETED)
        .expect("a completion")
        .log_index;
    for n in &nodes {
        assert!(
            n.node.metrics().purged.map(|id| id.index) < Some(completed_at),
            "nothing has compacted the log yet"
        );
    }
    // Only the leader that ran the pass is sure to have applied the completion; a follower may
    // still report none.
    let report = eviction_cleanup_over_http(&leader.addr).await;
    assert!(
        report["purged_through"].as_u64() < Some(completed_at),
        "{report}"
    );
    assert_eq!(report["compact_through"], completed_at, "{report}");
    assert_eq!(report["staging_stale"], false, "{report}");
    assert_eq!(
        report["cleanup_enabled"], false,
        "no purge loop runs yet: {report}"
    );

    // The purge loop, as `api` runs it, takes the cleanup step on every member.
    let loops = nodes
        .iter()
        .map(|n| tokio::spawn(PurgeManager::new(n.node.clone()).run(Duration::from_millis(50))))
        .collect::<Vec<_>>();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let mut done = true;
            for n in &nodes {
                let report = eviction_cleanup_over_http(&n.addr).await;
                done &= report["purged_through"].as_u64() >= Some(completed_at)
                    && report["staging_stale"] == false
                    && report["cleanup_enabled"] == true;
            }
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("not every member compacted its log through the completed purge");
    for task in loops {
        task.abort();
    }

    for n in &nodes {
        let report = eviction_cleanup_over_http(&n.addr).await;
        assert!(
            report["purged_through"].as_u64() >= Some(completed_at),
            "{report}"
        );
        assert_eq!(report["staged_checkpoint"], serde_json::Value::Null);
    }

    // The log itself, read back from each member's storage once it has stopped.
    let ids = nodes.iter().map(|n| n.id).collect::<Vec<_>>();
    for n in nodes {
        n.kill().await;
        let _ = n.server.await;
    }
    for (id, root) in ids.into_iter().zip(&roots) {
        let (mut log, _, _) =
            event_sorcerer_sdk::storage::open(&storage(root), GROUP, id).expect("reopen");
        let left = openraft::RaftLogReader::try_get_log_entries(&mut log, ..=completed_at)
            .await
            .expect("read the log");
        assert_eq!(
            left.iter()
                .map(|entry| entry.log_id.index)
                .collect::<Vec<_>>(),
            Vec::<u64>::new(),
            "member {id} still logs entries up to the completion"
        );
    }
}

/// The value of response header `name`, or `None` when the response has none.
fn meta_header(response: &reqwest::Response, name: &str) -> Option<String> {
    response
        .headers()
        .get(name)
        .map(|v| v.to_str().expect("ascii header").to_string())
}

/// Every route of a group says where the group's leader is, and who its voters are, on the
/// leader and on a follower alike, including the responses that axum produces itself.
#[tokio::test(flavor = "multi_thread")]
async fn group_routes_report_the_leader_and_the_voters_on_every_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let roots = ["a", "b", "c"].map(|name| dir.path().join(name));
    let mut nodes = Vec::new();
    for (port, root) in [19841, 19842, 19843].iter().zip(&roots) {
        nodes.push(spawn_node(*port, root, "/raft").await);
    }
    let members = nodes.iter().collect::<Vec<_>>();
    let leader = bootstrap_group(&members).await;
    let leader_url = leader.base_url.origin().ascii_serialization();
    let expected_voters: std::collections::BTreeSet<String> = nodes
        .iter()
        .map(|n| n.base_url.origin().ascii_serialization())
        .collect();
    let http = reqwest::Client::new();

    for node in &nodes {
        let response = http
            .get(format!("http://{}/cluster/{GROUP}/metrics", node.addr))
            .send()
            .await
            .expect("metrics");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(
            meta_header(&response, "es-meta-group"),
            Some(GROUP.to_string())
        );
        assert_eq!(
            meta_header(&response, "es-meta-leader"),
            Some(leader_url.clone()),
            "leader as seen by {}",
            node.addr
        );
        let voters = meta_header(&response, "es-meta-voters").expect("es-meta-voters");
        assert_eq!(
            voters
                .split(", ")
                .map(str::to_string)
                .collect::<std::collections::BTreeSet<_>>(),
            expected_voters
        );

        let missing = http
            .get(format!("{}/{GROUP}/no-such-route", node.raft_base))
            .send()
            .await
            .expect("missing raft route");
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
        assert_eq!(
            meta_header(&missing, "es-meta-leader"),
            Some(leader_url.clone())
        );

        let wrong_method = http
            .delete(format!("http://{}/cluster/{GROUP}/metrics", node.addr))
            .send()
            .await
            .expect("wrong method");
        assert_eq!(
            wrong_method.status(),
            reqwest::StatusCode::METHOD_NOT_ALLOWED
        );
        assert_eq!(
            meta_header(&wrong_method, "es-meta-leader"),
            Some(leader_url.clone())
        );
    }

    let other = Uuid::from_u128(0x019f6760_0000_7000_8000_0000000000c2);
    let unknown = http
        .get(format!("http://{}/cluster/{other}/metrics", nodes[0].addr))
        .send()
        .await
        .expect("unknown group");
    assert_eq!(unknown.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(
        meta_header(&unknown, "es-meta-group"),
        Some(other.to_string())
    );
    assert_eq!(meta_header(&unknown, "es-meta-leader"), None);
    assert_eq!(meta_header(&unknown, "es-meta-voters"), None);

    let not_a_uuid = http
        .get(format!("http://{}/cluster/nope/metrics", nodes[0].addr))
        .send()
        .await
        .expect("not a uuid");
    assert_eq!(not_a_uuid.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(meta_header(&not_a_uuid, "es-meta-group"), None);

    for node in &nodes {
        node.kill().await;
    }
}

/// A member of a group that has not been bootstrapped knows no leader and no voters, so its
/// responses carry `es-meta-group` alone.
#[tokio::test(flavor = "multi_thread")]
async fn group_routes_omit_the_leader_and_voters_when_none_are_known() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19844, dir.path(), "/raft").await;
    let response = reqwest::Client::new()
        .get(format!("http://{}/cluster/{GROUP}/metrics", node.addr))
        .send()
        .await
        .expect("metrics");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        meta_header(&response, "es-meta-group"),
        Some(GROUP.to_string())
    );
    assert_eq!(meta_header(&response, "es-meta-leader"), None);
    assert_eq!(meta_header(&response, "es-meta-voters"), None);
    node.kill().await;
}

/// Bootstraps `nodes` as one group and returns its leader once every node names the same one.
async fn bootstrap_group<'a>(nodes: &[&'a TestNode]) -> &'a TestNode {
    nodes[0]
        .node
        .bootstrap(nodes.iter().map(|n| n.node.self_as_member()).collect())
        .await
        .expect("bootstrap");
    agreed_leader(nodes).await
}

/// Waits until every node in `nodes` records exactly one ongoing purge.
async fn wait_for_purge_on_every_member(nodes: &[TestNode]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut every = true;
            for n in nodes {
                every &= n.node.ongoing_purges().await.expect("purges").len() == 1;
            }
            if every {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the purge was not recorded on every member");
}

/// Waits until every node in `nodes` names the same leader, and that leader is one of them.
async fn agreed_leader<'a>(nodes: &[&'a TestNode]) -> &'a TestNode {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let leader = nodes[0].node.metrics().current_leader;
            if let Some(found) = leader.and_then(|id| nodes.iter().find(|n| n.id == id)) {
                if nodes
                    .iter()
                    .all(|n| n.node.metrics().current_leader == leader)
                {
                    break *found;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the nodes never agreed on a leader among themselves")
}

/// How long the `*_on_leader` helpers keep repeating a request that reached a node that was no
/// longer the leader. Each attempt can also wait up to 15 s in [`agreed_leader`], which panics on
/// its own, so this is not an upper bound on the whole call.
const LEADER_RETRY_DEADLINE: Duration = Duration::from_secs(30);

/// Whether `error` is openraft's refusal of a write because this node is not the leader. openraft
/// commits nothing for such a write, so it is safe to repeat it on the current leader.
fn is_forward_to_leader(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<RaftError<Uuid, ClientWriteError<Uuid, EsNode>>>(),
        Some(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
    )
}

/// Runs `request` on the leader that every node in `nodes` names, and returns its result together
/// with that leader.
///
/// On a loaded CI runner a follower can miss enough heartbeats to start an election at any time,
/// so the leader that a test found earlier may have stepped down by the time it sends a write.
/// While `not_the_leader` says that the result is such a refusal, this waits until the nodes agree
/// on a leader again and repeats `request` there, until `LEADER_RETRY_DEADLINE` runs out.
///
/// When `request` makes more than one write and a later one is refused, the earlier ones stay
/// committed, and the repeat starts from the state that they left; a caller that does this must
/// not depend on what the repeat returns.
async fn retry_on_leader<'a, R, Fut>(
    nodes: &[&'a TestNode],
    mut request: impl FnMut(&'a TestNode) -> Fut,
    not_the_leader: impl Fn(&R) -> bool,
) -> (R, &'a TestNode)
where
    Fut: std::future::Future<Output = R>,
{
    let deadline = tokio::time::Instant::now() + LEADER_RETRY_DEADLINE;
    loop {
        let leader = agreed_leader(nodes).await;
        let result = request(leader).await;
        if !not_the_leader(&result) || tokio::time::Instant::now() >= deadline {
            return (result, leader);
        }
        eprintln!(
            "node {} refused the request as not the leader; retrying",
            leader.id
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// [`retry_on_leader`] for a request that fails with openraft's `ForwardToLeader` when the node
/// is not the leader.
async fn on_leader<'a, T, Fut>(
    nodes: &[&'a TestNode],
    request: impl FnMut(&'a TestNode) -> Fut,
) -> anyhow::Result<(T, &'a TestNode)>
where
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let (result, leader) = retry_on_leader(
        nodes,
        request,
        |result: &anyhow::Result<T>| matches!(result, Err(e) if is_forward_to_leader(e)),
    )
    .await;
    result.map(|value| (value, leader))
}

/// Submits `bundle` on the current leader of `nodes`; see [`retry_on_leader`].
async fn submit_on_leader<'a>(
    nodes: &[&'a TestNode],
    bundle: Bundle<'static>,
) -> anyhow::Result<(event_sorcerer_sdk::types::AppResponse, &'a TestNode)> {
    on_leader(nodes, |leader| leader.node.submit_bundle(bundle.clone())).await
}

/// [`post_admin`] on the leader that every node in `nodes` names, repeated by
/// [`retry_on_leader`] while the node that it reaches answers that it is not the leader (a 307, or
/// a 503 when it knows no leader address). Returns the status, the response text, and the node
/// that answered.
async fn post_admin_on_leader<'a>(
    nodes: &[&'a TestNode],
    op: &str,
    body: &impl serde::Serialize,
) -> (reqwest::StatusCode, String, &'a TestNode) {
    let ((status, text), leader) = retry_on_leader(
        nodes,
        |leader| post_admin(&leader.addr, op, body),
        |(status, text): &(reqwest::StatusCode, String)| {
            matches!(
                *status,
                reqwest::StatusCode::TEMPORARY_REDIRECT | reqwest::StatusCode::SERVICE_UNAVAILABLE
            ) && text.contains("has to forward request to")
        },
    )
    .await;
    (status, text, leader)
}

/// POSTs a JSON body to one of `addr`'s admin routes for `GROUP`, `/cluster/{GROUP}/{op}`, and
/// returns the status and response text.
async fn post_admin(
    addr: &str,
    op: &str,
    body: &impl serde::Serialize,
) -> (reqwest::StatusCode, String) {
    let resp = post_admin_response(addr, op, body).await;
    let status = resp.status();
    (status, resp.text().await.expect("response text"))
}

/// Posts to `/cluster/{GROUP}/{op}` on `addr` without following redirects, so a test sees a
/// follower's 307 itself rather than the leader's answer to the repeated request.
async fn post_admin_response(
    addr: &str,
    op: &str,
    body: &impl serde::Serialize,
) -> reqwest::Response {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("http client")
        .post(format!("http://{addr}/cluster/{GROUP}/{op}"))
        .json(body)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .unwrap_or_else(|e| panic!("POST {op}: {e}"))
}

/// The member sets that `addr` reports through `/cluster/{group}/metrics`: one set while the
/// membership is uniform, two while a change is in its joint phase. The JSON path follows
/// openraft 0.9's serde layout of `RaftMetrics`.
async fn configs_over_http(addr: &str) -> Vec<std::collections::BTreeSet<Uuid>> {
    let metrics: serde_json::Value = reqwest::get(format!("http://{addr}/cluster/{GROUP}/metrics"))
        .await
        .expect("http metrics")
        .json()
        .await
        .expect("decode metrics");
    serde_json::from_value(metrics["membership_config"]["membership"]["configs"].clone())
        .expect("membership configs in /cluster/{group}/metrics")
}

/// POSTs `ids` to one of `addr`'s voter routes for `GROUP` (`remove-voters` or
/// `promote-learners`), asserts a 200, and returns the voter set from the response.
async fn post_voter_change(addr: &str, op: &str, ids: &[Uuid]) -> std::collections::BTreeSet<Uuid> {
    let (status, body) = post_admin(addr, op, &ids).await;
    assert_eq!(status, reqwest::StatusCode::OK, "{op}: {body}");
    serde_json::from_str(&body).unwrap_or_else(|e| panic!("{op}: decode {body}: {e}"))
}

/// The learner ids in `node`'s current membership.
fn learners(node: &TestNode) -> std::collections::BTreeSet<Uuid> {
    node.node
        .metrics()
        .membership_config
        .membership()
        .learner_ids()
        .collect()
}

/// Waits until `node` reports exactly `expected` as its one, uniform voter set.
async fn wait_for_voters(node: &TestNode, expected: &std::collections::BTreeSet<Uuid>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if configs_over_http(&node.addr).await == vec![expected.clone()] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} never reported voters {expected:?}", node.id));
}

/// The recovery that ADR 0007 prescribes for a member whose storage was wiped
/// (`docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery`), with every
/// membership change made the way an operator makes it: through the admin HTTP routes, naming
/// only the id that changes each time.
///
/// 1. `remove-voters` with the dead id.
/// 2. Restart the node on its wiped storage, at the same URL. It mints a new id.
/// 3. `add-learner` with the new id, then `promote-learners` with the new id.
///
/// The recovered member must hold the events written before the wipe and while it was out, must
/// serve them over `/ws/v1`, and must count toward the quorum.
#[tokio::test(flavor = "multi_thread")]
async fn a_wiped_member_is_recovered_under_a_new_id_through_the_admin_routes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ports = [19161, 19162, 19163];
    let roots = ports.map(|port| dir.path().join(port.to_string()));
    let mut nodes = Vec::new();
    for (port, root) in ports.iter().zip(&roots) {
        nodes.push(spawn_node(*port, root, "/raft").await);
    }
    let leader_id = bootstrap_group(&nodes.iter().collect::<Vec<_>>()).await.id;

    // Wipe a follower, so that the leader stays put and the admin requests have a stable target.
    let victim_idx = nodes
        .iter()
        .position(|n| n.id != leader_id)
        .expect("a follower");
    let leader = nodes.iter().find(|n| n.id == leader_id).expect("leader");
    leader
        .node
        .submit_bundle(one_event(b"before the wipe"))
        .await
        .expect("submit before the wipe");

    let victim = nodes.remove(victim_idx);
    let old_id = victim.id;
    victim.kill().await;
    if let Err(e) = victim.server.await {
        assert!(e.is_cancelled(), "the server task failed: {e}");
    }
    drop(victim.node);
    std::fs::remove_dir_all(&roots[victim_idx]).expect("wipe the follower's storage");

    let survivors: Vec<&TestNode> = nodes.iter().collect();
    let leader = agreed_leader(&survivors).await;

    // Step 1: drop the dead id.
    let without_old: std::collections::BTreeSet<Uuid> = survivors.iter().map(|n| n.id).collect();
    let voters_after = post_voter_change(&leader.addr, "remove-voters", &[old_id]).await;
    assert_eq!(voters_after, without_old);
    wait_for_voters(leader, &without_old).await;
    assert_eq!(
        learners(leader),
        std::collections::BTreeSet::new(),
        "the removed id must not stay on as a learner"
    );

    leader
        .node
        .submit_bundle(one_event(b"while it was out"))
        .await
        .expect("submit while the member is out");

    // Step 2: the node restarts on its wiped storage at the same URL. The reference server's
    // identity policy mints a new id, because the storage records none.
    let fresh_id = api::member_id(&storage(&roots[victim_idx])).expect("mint");
    assert_ne!(fresh_id, old_id, "a wiped member gets a new id");
    let fresh = spawn_node_as(fresh_id, ports[victim_idx], &roots[victim_idx], "/raft")
        .await
        .expect("restart the wiped member");

    // Step 3: add the new id as a learner, then promote it.
    let (status, body) = post_admin(
        &leader.addr,
        "add-learner",
        &serde_json::json!({ "id": fresh.id, "base_url": fresh.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    let learner_ids = learners(leader);
    assert!(
        learner_ids.contains(&fresh.id),
        "add-learner must record the new id as a learner: {learner_ids:?}"
    );

    let mut with_fresh = without_old;
    with_fresh.insert(fresh.id);
    let voters_after = post_voter_change(&leader.addr, "promote-learners", &[fresh.id]).await;
    assert_eq!(voters_after, with_fresh);
    wait_for_voters(leader, &with_fresh).await;
    wait_for_voters(&fresh, &with_fresh).await;
    assert_eq!(fresh.node.metrics().current_leader, Some(leader.id));

    leader
        .node
        .submit_bundle(one_event(b"after the promotion"))
        .await
        .expect("submit after the promotion");

    // The recovered member serves every event over `/ws/v1`, including the ones written before
    // it existed.
    let expected: Vec<&[u8]> = vec![
        b"before the wipe",
        b"while it was out",
        b"after the promotion",
    ];
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let served = common::read_group(&fresh.addr, GROUP)
                .await
                .expect("ws read");
            if served.iter().map(|e| e.body.as_slice()).collect::<Vec<_>>() == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the recovered member never served every event");

    // The recovered member counts toward the quorum: with the other follower gone, the leader
    // can reach a majority of the three voters only through it.
    let other_follower = nodes
        .iter()
        .find(|n| n.id != leader.id)
        .expect("the other follower");
    other_follower.kill().await;
    tokio::time::timeout(
        Duration::from_secs(10),
        leader
            .node
            .submit_bundle(one_event(b"quorum through the new member")),
    )
    .await
    .expect("a write that needs the recovered member's vote did not commit in time")
    .expect("submit with the recovered member as the second voter");
}

/// `promote-learners` refuses an id that is neither a learner nor a voter, and `remove-voters`
/// refuses to remove every voter. openraft refuses both, and the route answers each with a 400.
/// Neither changes anything: a request that names a learner and a stranger promotes neither. An
/// empty array is refused by the route itself, also with a 400, before openraft sees it.
///
/// The texts matched here, in the follower test and in the no-leader test come from openraft
/// 0.9's error messages, so an openraft upgrade that rewords them fails these assertions without
/// a change in behaviour.
#[tokio::test(flavor = "multi_thread")]
async fn voter_routes_refuse_a_stranger_every_voter_and_an_empty_array() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19171, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19172, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19173, &dir.path().join("c"), "/raft").await;
    let d = spawn_node(19170, &dir.path().join("d"), "/raft").await;
    let leader = bootstrap_group(&[&a, &b, &c]).await;
    let before = voters(leader);

    let learner = d.id;
    let (status, body) = post_admin(
        &leader.addr,
        "add-learner",
        &serde_json::json!({ "id": learner, "base_url": d.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");

    let metrics = reqwest::get(format!("http://{}/cluster/{GROUP}/metrics", leader.addr))
        .await
        .expect("metrics");
    let listed = meta_header(&metrics, "es-meta-voters").expect("es-meta-voters");
    assert_eq!(
        listed
            .split(", ")
            .map(str::to_string)
            .collect::<std::collections::BTreeSet<_>>(),
        [&a, &b, &c]
            .iter()
            .map(|n| n.base_url.origin().ascii_serialization())
            .collect::<std::collections::BTreeSet<_>>(),
        "a learner is not listed as a voter"
    );

    let stranger = Uuid::now_v7();
    for ids in [vec![stranger], vec![learner, stranger]] {
        let (status, body) = post_admin(&leader.addr, "promote-learners", &ids).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body.contains(&stranger.to_string()) && body.contains("add it as learner"),
            "{body}"
        );
        assert_eq!(voters(leader), before, "{ids:?}");
        assert_eq!(learners(leader), [learner].into_iter().collect(), "{ids:?}");
    }

    let (status, body) = post_admin(&leader.addr, "remove-voters", &before).await;
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("can not be empty"), "{body}");

    for op in ["remove-voters", "promote-learners"] {
        let (status, body) = post_admin(&leader.addr, op, &Vec::<Uuid>::new()).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{op}: {body}");
        assert!(body.contains("at least one member id"), "{op}: {body}");
    }

    assert_eq!(configs_over_http(&leader.addr).await, vec![before]);
}

/// Both voter routes skip an id that is already in the state they ask for, so a retry after a
/// lost reply gets a 200 and the same voter set. `remove-voters` with an id that was never a
/// member, such as a typo, also gets a 200, and the response still lists every voter.
///
/// Promotion is tested on a fresh node `d`, before any voter is removed. A removed node that is
/// still running can depose the leader when it is re-added, so the test never re-adds one.
#[tokio::test(flavor = "multi_thread")]
async fn voter_routes_are_idempotent_and_show_a_mistyped_id_as_still_a_voter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19184, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19185, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19186, &dir.path().join("c"), "/raft").await;
    let d = spawn_node(19187, &dir.path().join("d"), "/raft").await;
    let leader = bootstrap_group(&[&a, &b, &c]).await;
    let all = voters(leader);

    let typo = Uuid::now_v7();
    let after_typo = post_voter_change(&leader.addr, "remove-voters", &[typo]).await;
    assert_eq!(
        after_typo, all,
        "a mistyped id must leave every voter listed"
    );

    let (status, body) = post_admin(
        &leader.addr,
        "add-learner",
        &serde_json::json!({ "id": d.id, "base_url": d.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    let mut with_d = all.clone();
    with_d.insert(d.id);
    for attempt in 1..=2 {
        let after = post_voter_change(&leader.addr, "promote-learners", &[d.id]).await;
        assert_eq!(after, with_d, "promote-learners attempt {attempt}");
    }
    wait_for_voters(leader, &with_d).await;

    let follower = [&a, &b, &c]
        .into_iter()
        .find(|n| n.id != leader.id)
        .expect("a follower");
    let mut without_follower = with_d.clone();
    without_follower.remove(&follower.id);
    // The first attempt also names the typo, which is skipped while the real voter is removed.
    for (attempt, ids) in [vec![follower.id, typo], vec![follower.id]]
        .iter()
        .enumerate()
    {
        let after = post_voter_change(&leader.addr, "remove-voters", ids).await;
        assert_eq!(
            after,
            without_follower,
            "remove-voters attempt {}",
            attempt + 1
        );
    }
    wait_for_voters(leader, &without_follower).await;
}

/// Only the leader can change the membership. A follower answers `add-learner`, `remove-voters`
/// and `promote-learners` with a 307 whose `Location` is the same route on the leader and whose
/// text names the leader. It changes nothing itself.
#[tokio::test(flavor = "multi_thread")]
async fn membership_routes_at_a_follower_redirect_to_the_leader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19191, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19192, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19193, &dir.path().join("c"), "/raft").await;
    let leader = bootstrap_group(&[&a, &b, &c]).await;
    let follower = [&a, &b, &c]
        .into_iter()
        .find(|n| n.id != leader.id)
        .expect("a follower");
    let before = voters(leader);

    // openraft checks the change against this node's view of the membership before it checks for
    // leadership, so each voter request names a change that the leader would accept. Otherwise
    // the follower would answer 400 instead of redirecting.
    let requests = [
        ("remove-voters", serde_json::json!([follower.id])),
        ("promote-learners", serde_json::json!([leader.id])),
        (
            "add-learner",
            serde_json::json!({ "id": Uuid::now_v7(), "base_url": "http://127.0.0.1:19194/raft" }),
        ),
    ];
    for (op, body) in requests {
        let resp = post_admin_response(&follower.addr, op, &body).await;
        let status = resp.status();
        let location = resp
            .headers()
            .get(reqwest::header::LOCATION)
            .map(|l| l.to_str().expect("Location is text").to_owned());
        let leader_header = meta_header(&resp, "es-meta-leader");
        let group_header = meta_header(&resp, "es-meta-group");
        let voters_header = meta_header(&resp, "es-meta-voters");
        let body = resp.text().await.expect("response text");
        assert_eq!(
            status,
            reqwest::StatusCode::TEMPORARY_REDIRECT,
            "{op}: {body}"
        );
        assert_eq!(group_header, Some(GROUP.to_string()), "{op}");
        assert_eq!(
            leader_header,
            Some(leader.base_url.origin().ascii_serialization()),
            "{op}"
        );
        assert!(voters_header.is_some(), "{op}: es-meta-voters");
        assert_eq!(
            location,
            Some(format!("http://{}/cluster/{GROUP}/{op}", leader.addr)),
            "{op}"
        );
        assert!(
            body.contains("forward") && body.contains(&leader.id.to_string()),
            "{op}: {body}"
        );
    }

    assert_eq!(voters(leader), before);
    assert_eq!(learners(leader), std::collections::BTreeSet::new());
}

/// A node that knows no leader cannot say where to send a membership change, so it answers 503
/// rather than a redirect. A node that has not joined a group is the simplest such node.
///
/// Only `add-learner` reaches that case here. openraft checks a voter change against this node's
/// membership before it checks for a leader, and such a node has no voters and no learners, so
/// `promote-learners` and `remove-voters` fail that check first and answer 400.
#[tokio::test(flavor = "multi_thread")]
async fn add_learner_without_a_known_leader_is_unavailable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let lone = spawn_node(19195, &dir.path().join("lone"), "/raft").await;

    let resp = post_admin_response(
        &lone.addr,
        "add-learner",
        &serde_json::json!({ "id": Uuid::now_v7(), "base_url": "http://127.0.0.1:19196/raft" }),
    )
    .await;
    let status = resp.status();
    let has_location = resp.headers().contains_key(reqwest::header::LOCATION);
    let body = resp.text().await.expect("response text");
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(!has_location, "{body}");
    assert!(body.contains("forward"), "{body}");

    for op in ["remove-voters", "promote-learners"] {
        let (status, body) = post_admin(&lone.addr, op, &[Uuid::now_v7()]).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{op}: {body}");
    }
}

/// `add-learner` checks a learner before and after it records it:
///
/// - A `base_url` that is not http(s), or that carries a query or fragment, is refused by the
///   handler with a 400. A `base_url` that does not parse never reaches the handler: axum's
///   `Json` extractor refuses it with a 422.
/// - Nothing listening at `base_url` is a 502, a listener that never answers is a 502 once the
///   preflight's time limit runs out, and a node there that answers under a different id is a
///   409. None of them records the learner.
/// - A node whose `/cluster/{group}/metrics` answers with the right id, but whose RAFT routes are
///   not at `base_url` (a mistyped RAFT prefix), passes that check, so the learner is recorded.
///   The leader never manages to replicate to it, and after the route's wait the answer is a
///   504 that says the learner stays recorded. The test checks that it is still a learner.
/// - Repeating the request with the right `base_url` does not replace the recorded one, so it
///   gets another 504, which names the recorded URL and the one that was asked for.
/// - The id refused with 409 can then be added with a node that answers under it.
#[tokio::test(flavor = "multi_thread")]
async fn add_learner_checks_that_it_can_reach_the_learner() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19174, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19175, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19176, &dir.path().join("c"), "/raft").await;
    let group = [&a, &b, &c];
    bootstrap_group(&group).await;

    for (base_url, expected) in [
        (
            "ftp://127.0.0.1:19179/raft",
            reqwest::StatusCode::BAD_REQUEST,
        ),
        (
            "http://127.0.0.1:19179/raft?x=1",
            reqwest::StatusCode::BAD_REQUEST,
        ),
        (
            "http://127.0.0.1:19179/raft#x",
            reqwest::StatusCode::BAD_REQUEST,
        ),
        ("not a url", reqwest::StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let (status, body, leader) = post_admin_on_leader(
            &group,
            "add-learner",
            &serde_json::json!({ "id": Uuid::now_v7(), "base_url": base_url }),
        )
        .await;
        assert_eq!(status, expected, "{base_url}: {body}");
        assert_eq!(learners(leader), std::collections::BTreeSet::new());
    }

    // Nothing listens at this URL.
    let nobody = Uuid::now_v7();
    let (status, body, _) = post_admin_on_leader(
        &group,
        "add-learner",
        &serde_json::json!({ "id": nobody, "base_url": "http://127.0.0.1:19177/raft" }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY, "{body}");
    assert!(
        body.contains(&format!("http://127.0.0.1:19177/cluster/{GROUP}/metrics"))
            && body.contains("nothing was changed"),
        "{body}"
    );

    // This listener accepts connections (the kernel completes them into its backlog) but never
    // answers, so only the preflight's time limit ends the request.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let silent_url = format!("http://{}/raft", silent.local_addr().expect("addr"));
    // Wait for the leader first, so that the time limit below measures only the request.
    agreed_leader(&group).await;
    let started = std::time::Instant::now();
    let (status, body, _) = tokio::time::timeout(
        Duration::from_secs(8),
        post_admin_on_leader(
            &group,
            "add-learner",
            &serde_json::json!({ "id": Uuid::now_v7(), "base_url": silent_url }),
        ),
    )
    .await
    .expect("the preflight's time limit ends the request");
    assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY, "{body}");
    assert!(body.contains("timed out"), "{body}");
    assert!(started.elapsed() >= Duration::from_secs(2), "{body}");
    drop(silent);

    // A live node listens at this URL, but under a different id, so it would refuse every RAFT
    // request for `mismatched` with 421 (covered by
    // `a_wiped_member_at_the_same_url_refuses_requests_for_its_old_id`).
    let other = spawn_node(19178, &dir.path().join("other"), "/raft").await;
    let mismatched = Uuid::now_v7();
    let (status, body, leader) = post_admin_on_leader(
        &group,
        "add-learner",
        &serde_json::json!({ "id": mismatched, "base_url": other.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::CONFLICT, "{body}");
    assert!(
        body.contains(&format!("answered as node {}, not {mismatched}", other.id)),
        "{body}"
    );

    assert_eq!(
        learners(leader),
        std::collections::BTreeSet::new(),
        "a refused learner must not be recorded"
    );

    // `other` answers its metrics under its own id, but its RAFT routes are under `/raft`, not
    // `/rafts`, so every RAFT request from the leader gets a 404.
    let mut wrong_prefix = other.base_url.clone();
    wrong_prefix.set_path(&format!("/rafts/{GROUP}"));
    let (status, body, leader) = post_admin_on_leader(
        &group,
        "add-learner",
        &serde_json::json!({ "id": other.id, "base_url": wrong_prefix }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert!(
        body.contains(&other.id.to_string())
            && body.contains("stays recorded")
            && !body.contains("This request asked for"),
        "{body}"
    );
    assert_eq!(learners(leader), [other.id].into_iter().collect());

    // The right base_url does not replace the one recorded first.
    let (status, body, leader) = post_admin_on_leader(
        &group,
        "add-learner",
        &serde_json::json!({ "id": other.id, "base_url": other.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert!(
        body.contains(&format!("added at {wrong_prefix}"))
            && body.contains(&format!("This request asked for {}", other.base_url)),
        "{body}"
    );
    let recorded = leader
        .node
        .metrics()
        .membership_config
        .membership()
        .get_node(&other.id)
        .map(|node| node.base_url().clone());
    assert_eq!(recorded, Some(wrong_prefix));

    // The 409 left nothing behind: a node that does answer as `mismatched` can be added.
    let right = spawn_node_as(mismatched, 19140, &dir.path().join("right"), "/raft")
        .await
        .expect("spawn a node as the refused id");
    let (status, body, leader) = post_admin_on_leader(
        &group,
        "add-learner",
        &serde_json::json!({ "id": mismatched, "base_url": right.base_url }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    assert_eq!(
        learners(leader),
        [other.id, mismatched].into_iter().collect()
    );
}

/// `promote-learners` refuses a learner that has fallen behind the leader, here because its node
/// has stopped. The learner was added while it was running, so the leader had replicated to it.
/// After it stops, the leader commits more entries, and the learner cannot reach the leader's
/// last log index within the route's wait. The route answers 504, names the learner and how far
/// it got, and promotes nothing, even though the voters could commit the change without it. A
/// second learner in the same request that has caught up is not named, and is not promoted
/// either.
#[tokio::test(flavor = "multi_thread")]
async fn promote_learners_refuses_a_learner_that_has_gone_away() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19141, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19142, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19143, &dir.path().join("c"), "/raft").await;
    let d = spawn_node(19144, &dir.path().join("d"), "/raft").await;
    let e = spawn_node(19145, &dir.path().join("e"), "/raft").await;
    let leader = bootstrap_group(&[&a, &b, &c]).await;
    let before = voters(leader);

    for learner in [&d, &e] {
        let (status, body) = post_admin(
            &leader.addr,
            "add-learner",
            &serde_json::json!({ "id": learner.id, "base_url": learner.base_url }),
        )
        .await;
        assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    }

    d.kill().await;
    for n in 0..3 {
        leader
            .node
            .submit_bundle(one_event(format!("after the learner left {n}").as_bytes()))
            .await
            .expect("the voters commit without the learner");
    }

    let (status, body) = post_admin(&leader.addr, "promote-learners", &[d.id, e.id]).await;
    assert_eq!(status, reqwest::StatusCode::GATEWAY_TIMEOUT, "{body}");
    // The leader had replicated to `d` before it stopped, so its matched index is a number.
    assert!(
        body.contains(&format!("{} (matched index ", d.id))
            && !body.contains(&format!("{} (matched index none)", d.id))
            && body.contains("no learner was promoted"),
        "{body}"
    );
    assert!(!body.contains(&e.id.to_string()), "{body}");
    assert_eq!(voters(leader), before);
    assert_eq!(learners(leader), [d.id, e.id].into_iter().collect());
    assert_eq!(configs_over_http(&leader.addr).await, vec![before]);
}

/// `add-learner` stops waiting for replication when its node stops being the leader. The
/// learner's RAFT prefix is wrong, so the route would otherwise wait the full 10 s and answer 504.
/// Meanwhile the leader removes itself, and the route answers 307 or 503 well before its 10 s
/// wait runs out, so the operator repeats the request on the new leader. The learner stays
/// recorded.
#[tokio::test(flavor = "multi_thread")]
async fn add_learner_stops_waiting_when_its_node_stops_being_the_leader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19146, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19147, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19148, &dir.path().join("c"), "/raft").await;
    let d = spawn_node(19149, &dir.path().join("d"), "/raft").await;
    let leader = bootstrap_group(&[&a, &b, &c]).await;
    let rest: Vec<&TestNode> = [&a, &b, &c]
        .into_iter()
        .filter(|n| n.id != leader.id)
        .collect();

    let mut wrong_prefix = d.base_url.clone();
    wrong_prefix.set_path(&format!("/rafts/{GROUP}"));
    let request = serde_json::json!({ "id": d.id, "base_url": wrong_prefix });
    let started = std::time::Instant::now();
    let adding = post_admin_response(&leader.addr, "add-learner", &request);
    // The membership shows the learner once the leader appends its entry, before that entry is
    // committed. Until then openraft refuses another change with a 500, so retry, as the
    // runbook tells operators to.
    let removing = tokio::time::timeout(Duration::from_secs(5), async {
        while !learners(leader).contains(&d.id) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        loop {
            let (status, body) = post_admin(&leader.addr, "remove-voters", &[leader.id]).await;
            match status {
                reqwest::StatusCode::OK => break,
                reqwest::StatusCode::INTERNAL_SERVER_ERROR => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                _ => panic!("remove-voters: {status}: {body}"),
            }
        }
    });
    let (resp, removed) = tokio::join!(adding, removing);
    removed.expect("the leader did not remove itself");
    let status = resp.status();
    let body = resp.text().await.expect("body");
    assert!(
        status == reqwest::StatusCode::TEMPORARY_REDIRECT
            || status == reqwest::StatusCode::SERVICE_UNAVAILABLE,
        "{status}: {body}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "the route waited out its timer: {body}"
    );

    let new_leader = agreed_leader(&rest).await;
    assert!(learners(new_leader).contains(&d.id));
}

/// `remove-voters` accepts the current leader's own id. The leader commits the change, steps
/// down, and is removed from the membership: the route passes `retain = false`, so it is not kept
/// as a learner. It reports `ServerState::Learner`, which openraft uses for any node that is not a
/// voter, and it has no leader. The remaining members elect a leader between themselves and keep
/// committing.
#[tokio::test(flavor = "multi_thread")]
async fn remove_voters_can_remove_the_leader_itself() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = spawn_node(19181, &dir.path().join("a"), "/raft").await;
    let b = spawn_node(19182, &dir.path().join("b"), "/raft").await;
    let c = spawn_node(19183, &dir.path().join("c"), "/raft").await;
    let old_leader = bootstrap_group(&[&a, &b, &c]).await;
    let rest: Vec<&TestNode> = [&a, &b, &c]
        .into_iter()
        .filter(|n| n.id != old_leader.id)
        .collect();
    let without_leader: std::collections::BTreeSet<Uuid> = rest.iter().map(|n| n.id).collect();

    let after = post_voter_change(&old_leader.addr, "remove-voters", &[old_leader.id]).await;
    assert_eq!(after, without_leader);

    let new_leader = agreed_leader(&rest).await;
    for n in &rest {
        wait_for_voters(n, &without_leader).await;
    }
    assert_eq!(learners(new_leader), std::collections::BTreeSet::new());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let metrics = old_leader.node.metrics();
            if metrics.state == openraft::ServerState::Learner && metrics.current_leader.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the removed leader never stepped down");

    new_leader
        .node
        .submit_bundle(one_event(b"after the leader left"))
        .await
        .expect("the remaining two members commit");
}

/// A bootstrap bundle for `group`, as the complete `multipart/x-es-bundle` document an operator
/// keeps in a file: `group.created` with `created_id` as its `es-id`, and the group's name.
fn bootstrap_document(group: Uuid, created_id: &str, name: &str) -> Vec<u8> {
    let mut created = Headers::new();
    created.push(bundle::ES_EVENT_KIND, group_config::GROUP_CREATED);
    created.push(bundle::ES_TTL, "null");
    created.push(bundle::ES_ID, created_id.to_string());
    created.push(bundle::ES_TOPIC, group.to_string());
    created.push(bundle::CONTENT_TYPE, "application/json");
    let mut named = Headers::new();
    named.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
    named.push(bundle::ES_TTL, "null");
    named.push(bundle::ES_ID, Uuid::now_v7().to_string());
    named.push(bundle::ES_TOPIC, group.to_string());
    named.push(bundle::CONTENT_TYPE, "application/json");
    bundle::encode(&Bundle::new(
        Headers::new(),
        vec![
            Part::new(created, b"{}".to_vec()),
            Part::new(
                named,
                group_config::GroupConfiguredBody::new(group_config::NAME_KEY, name).encode(),
            ),
        ],
    ))
}

/// Splits a complete MIME document into the `Content-Type` and body an HTTP request carries.
fn as_request(document: &[u8]) -> (String, Vec<u8>) {
    let end = document
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("a header block");
    let header = std::str::from_utf8(&document[..end]).expect("ascii headers");
    let content_type = header
        .split("\r\n")
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-type")
                .then(|| value.trim().to_string())
        })
        .expect("a content-type");
    (content_type, document[end + 4..].to_vec())
}

async fn post_init_bundle(
    addr: &str,
    group: Uuid,
    document: &[u8],
) -> (reqwest::StatusCode, String) {
    let (content_type, body) = as_request(document);
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/cluster/{group}/init"))
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(body)
        .send()
        .await
        .expect("http init");
    let status = resp.status();
    (status, resp.text().await.expect("body"))
}

/// `/cluster/{group}/init` with a bootstrap bundle creates the group and submits the bundle, and
/// the bundle's `group.configured` lands in the group configuration. Calling it again on the
/// created group does nothing, so the bundle is never announced twice.
#[tokio::test(flavor = "multi_thread")]
async fn init_with_a_bootstrap_bundle_submits_it_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19950, &dir.path().join("a"), "/raft").await;
    let document = bootstrap_document(GROUP, &GROUP.to_string(), "orders");

    let (status, body) = post_init_bundle(&node.addr, GROUP, &document).await;
    assert_eq!(status, 200, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(response["initialized"], true, "{response}");
    assert!(response["bundle"]["index"].is_u64(), "{response}");
    let outcomes: Vec<_> = response["bundle"]["parts"]
        .as_array()
        .expect("bundle outcomes")
        .iter()
        .map(|p| p["outcome"].clone())
        .collect();
    assert_eq!(outcomes, ["applied", "applied"], "{response}");

    let kinds = |events: Vec<StoredEvent>| -> Vec<String> {
        events.into_iter().map(|e| e.event_kind).collect()
    };
    assert_eq!(
        kinds(node.node.read_events().await.expect("read")),
        [group_config::GROUP_CREATED, group_config::GROUP_CONFIGURED]
    );
    // The bootstrap bundle is the group's first application entry, so its index is the fact.
    let index = response["bundle"]["index"].as_u64().expect("index");
    assert_eq!(
        node.node.group_config().await.expect("config"),
        std::collections::BTreeMap::from([
            (
                group_config::BOOTSTRAPPED_KEY.to_string(),
                index.to_string()
            ),
            (group_config::NAME_KEY.to_string(), "orders".to_string()),
        ])
    );

    let again = bootstrap_document(GROUP, &GROUP.to_string(), "renamed");
    let (status, body) = post_init_bundle(&node.addr, GROUP, &again).await;
    assert_eq!(status, 200, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(response["initialized"], false, "{response}");
    assert!(response["bundle"].is_null(), "{response}");
    assert_eq!(node.node.read_events().await.expect("read").len(), 2);
    assert_eq!(
        node.node
            .group_config()
            .await
            .expect("config")
            .get(group_config::NAME_KEY)
            .map(String::as_str),
        Some("orders")
    );
}

/// A bootstrap bundle whose `group.created` names another group is refused with a 400 before
/// anything is initialized, so a copied file cannot create a group with no recorded name.
#[tokio::test(flavor = "multi_thread")]
async fn init_refuses_a_bundle_that_creates_another_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19951, &dir.path().join("a"), "/raft").await;
    let elsewhere = Uuid::now_v7().to_string();

    for created_id in [elsewhere.as_str(), &GROUP.to_string().to_uppercase()] {
        let document = bootstrap_document(GROUP, created_id, "orders");
        let (status, body) = post_init_bundle(&node.addr, GROUP, &document).await;
        assert_eq!(status, 400, "{body}");
        assert!(body.contains(group_config::GROUP_CREATED), "{body}");
    }

    assert!(!node.node.is_initialized().await.expect("is_initialized"));
    assert_uninitialized(&node);
}

/// `--bootstrap-group <group>=<bundle-path>`: bootstrap reads the file, creates the group and
/// submits it. Run again, as on a restart with the flag still set, it does nothing, even with the
/// file gone.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_submits_the_bundle_file_only_when_it_creates_the_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19952, &dir.path().join("a"), "/raft").await;
    let path = dir.path().join("bootstrap.bundle");
    std::fs::write(
        &path,
        bootstrap_document(GROUP, &GROUP.to_string(), "orders"),
    )
    .expect("write bundle");

    let run = || {
        api::spawn_bootstrap(
            node.groups.clone(),
            node.node.clone(),
            Vec::new(),
            Some(path.clone()),
        )
    };
    tokio::time::timeout(Duration::from_secs(10), run())
        .await
        .expect("bootstrap finished")
        .expect("bootstrap task")
        .expect("bootstrap succeeds");
    assert_eq!(node.node.read_events().await.expect("read").len(), 2);
    assert_eq!(
        node.node
            .group_config()
            .await
            .expect("config")
            .get(group_config::NAME_KEY)
            .map(String::as_str),
        Some("orders")
    );

    std::fs::remove_file(&path).expect("remove bundle");
    tokio::time::timeout(Duration::from_secs(10), run())
        .await
        .expect("bootstrap finished")
        .expect("bootstrap task")
        .expect("a restart needs no bundle file");
    assert_eq!(node.node.read_events().await.expect("read").len(), 2);
}

/// A bundle file copied from another deployment stops bootstrap before it creates the group.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_refuses_a_bundle_file_for_another_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19953, &dir.path().join("a"), "/raft").await;
    let path = dir.path().join("bootstrap.bundle");
    let other = Uuid::now_v7();
    std::fs::write(
        &path,
        bootstrap_document(other, &other.to_string(), "orders"),
    )
    .expect("write bundle");

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        api::spawn_bootstrap(
            node.groups.clone(),
            node.node.clone(),
            Vec::new(),
            Some(path),
        ),
    )
    .await
    .expect("bootstrap finished")
    .expect("bootstrap task")
    .expect_err("bootstrap must refuse the bundle");

    assert!(
        format!("{err:#}").contains(group_config::GROUP_CREATED),
        "{err:#}"
    );
    assert_uninitialized(&node);
}

/// A bundle file whose `group.configured` part Gate 2 would reject stops bootstrap before it
/// creates the group, rather than creating a group whose bundle is then rejected as a whole.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_bootstrap_refuses_a_bundle_file_that_gate_2_would_reject() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19959, &dir.path().join("a"), "/raft").await;
    let mut created = Headers::new();
    created.push(bundle::ES_EVENT_KIND, group_config::GROUP_CREATED);
    created.push(bundle::ES_TTL, "null");
    created.push(bundle::ES_ID, GROUP.to_string());
    created.push(bundle::ES_TOPIC, GROUP.to_string());
    let mut ttl = Headers::new();
    ttl.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
    ttl.push(bundle::ES_TTL, "null");
    ttl.push(bundle::ES_ID, Uuid::now_v7().to_string());
    ttl.push(bundle::ES_TOPIC, GROUP.to_string());
    let path = dir.path().join("bootstrap.bundle");
    std::fs::write(
        &path,
        bundle::encode(&Bundle::new(
            Headers::new(),
            vec![
                Part::new(created, b"{}".to_vec()),
                Part::new(
                    ttl,
                    group_config::GroupConfiguredBody::new(
                        group_config::GOVERNING_TTL_KEY,
                        "an hour",
                    )
                    .encode(),
                ),
            ],
        )),
    )
    .expect("write bundle");

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        api::spawn_bootstrap(
            node.groups.clone(),
            node.node.clone(),
            Vec::new(),
            Some(path),
        ),
    )
    .await
    .expect("bootstrap finished")
    .expect("bootstrap task")
    .expect_err("bootstrap must refuse the bundle");

    let err = format!("{err:#}");
    assert!(
        err.contains("part 1")
            && err.contains(group_config::GOVERNING_TTL_KEY)
            && err.contains("restart this node"),
        "{err}"
    );
    assert_uninitialized(&node);
}

/// A group refused before the router is built still gets its RAFT mount, so a peer is told why
/// with a 503 rather than getting a 404.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_refused_before_the_router_is_built_answers_503_on_its_raft_routes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let addr = "127.0.0.1:19960";
    let base_url = url::Url::parse(&format!(
        "http://{addr}{}",
        api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, GROUP)
    ))
    .expect("url");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: GROUP,
            instance_id: Uuid::now_v7(),
            base_url: EsNode::new(base_url).expect("valid RAFT URL"),
            storage: storage(dir.path()),
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node"),
    );
    let groups = Groups::new([node.clone()]);
    groups.refuse(GROUP, "refused for this test");
    let app = api::routes::router(
        groups,
        api::routes::DEFAULT_RAFT_PREFIX,
        None,
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    let (_server, _stop) = serve(listener, app);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let vote = reqwest::Client::new()
        .post(format!("http://{addr}/raft/{GROUP}/vote"))
        .header(
            event_sorcerer_sdk::routes::ES_TARGET_MEMBER,
            node.id.to_string(),
        )
        .json(&openraft::raft::VoteRequest {
            vote: openraft::Vote::new(1, Uuid::now_v7()),
            last_log_id: None,
        })
        .send()
        .await
        .expect("http vote");

    assert_eq!(vote.status(), 503);
    assert!(vote
        .text()
        .await
        .expect("body")
        .contains("refused for this test"));
}

/// One instance, one server, two independent groups: each group's routes reach its own node, an
/// event written to one is not in the other, and a group the instance does not run is a 404.
#[tokio::test(flavor = "multi_thread")]
async fn two_groups_on_one_server_are_routed_independently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (one, two) = (Uuid::now_v7(), Uuid::now_v7());
    let addr = "127.0.0.1:19954";
    let mut nodes = Vec::new();
    for group in [one, two] {
        let base_url = url::Url::parse(&format!(
            "http://{addr}{}",
            api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, group)
        ))
        .expect("url");
        nodes.push(Arc::new(
            EventSorcererNode::new(NodeConfig {
                group_id: group,
                instance_id: Uuid::now_v7(),
                base_url: EsNode::new(base_url).expect("valid RAFT URL"),
                storage: api::platform_storage(dir.path(), group).expect("storage"),
                raft_timeouts: RaftTimeouts::default(),
                checkpoints: Default::default(),
            })
            .await
            .expect("open node"),
        ));
    }
    let groups = Groups::new(nodes.clone());
    let app = api::routes::router(
        groups,
        api::routes::DEFAULT_RAFT_PREFIX,
        None,
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    let (_server, _stop) = serve(listener, app);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let http = reqwest::Client::new();

    for group in [one, two] {
        let (status, body) = post_init_bundle(
            addr,
            group,
            &bootstrap_document(group, &group.to_string(), &format!("group {group}")),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        assert!(
            dir.path().join(group.to_string()).join("group.db").exists(),
            "each group has its own storage"
        );
    }

    let id = Uuid::now_v7().to_string();
    let write = common::publish(
        addr,
        one,
        &[
            (bundle::ES_EVENT_KIND, "test.happened"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, &id),
            (bundle::ES_TOPIC, "orders"),
        ],
        "x",
    )
    .await
    .expect("ws publish");
    assert_eq!(write.outcome(0), "applied");

    let status_of = |path: String| {
        let http = http.clone();
        async move {
            http.get(format!("http://{addr}{path}"))
                .send()
                .await
                .expect("http")
                .status()
        }
    };
    assert_eq!(
        status_of(format!("/topics/v1/{one}/orders/entry/{id}")).await,
        200
    );
    assert_eq!(
        status_of(format!("/topics/v1/{two}/orders/entry/{id}")).await,
        404
    );
    for node in &nodes {
        let names = node.group_config().await.expect("config");
        assert_eq!(
            names.get(group_config::NAME_KEY),
            Some(&format!("group {}", node.group_id)),
            "each group holds only its own configuration"
        );
    }
    assert_eq!(nodes[0].read_events().await.expect("read").len(), 3);
    assert_eq!(nodes[1].read_events().await.expect("read").len(), 2);

    let metrics: serde_json::Value = http
        .get(format!("http://{addr}/cluster/{two}/metrics"))
        .send()
        .await
        .expect("http metrics")
        .json()
        .await
        .expect("decode metrics");
    assert_eq!(metrics["id"], nodes[1].id.to_string());

    let unknown = Uuid::now_v7();
    for path in [
        format!("/cluster/{unknown}/metrics"),
        format!("/topics/v1/{unknown}/orders"),
        "/cluster/not-a-group/metrics".to_string(),
    ] {
        assert_eq!(status_of(path.clone()).await, 404, "{path}");
    }
    let unknown_read = common::read_group(addr, unknown)
        .await
        .expect_err("an unknown group has nothing to read");
    assert_eq!(unknown_read.code, "unknown-group", "{unknown_read:?}");
    let vote = http
        .post(format!("http://{addr}/raft/{unknown}/vote"))
        .send()
        .await
        .expect("http vote");
    assert_eq!(vote.status(), 404);
}

/// One server running a node for each of `groups`, all under `raft_prefix`.
struct MultiGroupServer {
    raft_base: url::Url,
    nodes: Vec<Arc<EventSorcererNode>>,
    groups: Groups,
    _server: tokio::task::JoinHandle<()>,
    _stop: Arc<tokio::sync::Notify>,
}

async fn spawn_multi_group_server(
    port: u16,
    storage_root: &Path,
    raft_prefix: &str,
    groups: &[Uuid],
) -> MultiGroupServer {
    let addr = format!("127.0.0.1:{port}");
    let mut nodes = Vec::new();
    for &group in groups {
        let base_url = url::Url::parse(&format!(
            "http://{addr}{}",
            api::routes::raft_mount(raft_prefix, group)
        ))
        .expect("url");
        nodes.push(Arc::new(
            EventSorcererNode::new(NodeConfig {
                group_id: group,
                instance_id: Uuid::now_v7(),
                base_url: EsNode::new(base_url).expect("valid RAFT URL"),
                storage: api::platform_storage(storage_root, group).expect("storage"),
                raft_timeouts: RaftTimeouts::default(),
                checkpoints: Default::default(),
            })
            .await
            .expect("open node"),
        ));
    }
    let table = Groups::new(nodes.clone());
    let app = api::routes::router(
        table.clone(),
        raft_prefix,
        None,
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    let (server, stop) = serve(listener, app);
    tokio::time::sleep(Duration::from_millis(50)).await;
    MultiGroupServer {
        raft_base: url::Url::parse(&format!("http://{addr}{raft_prefix}")).expect("url"),
        nodes,
        groups: table,
        _server: server,
        _stop: stop,
    }
}

/// Two servers that both run two groups: each group replicates over its own RAFT mount, between
/// that group's own nodes. One server creates both groups from `--group`-style peer entries, and
/// the bootstrap bundle it submits for the first group reaches the other member too.
#[tokio::test(flavor = "multi_thread")]
async fn two_groups_replicate_independently_between_two_servers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (one, two) = (Uuid::now_v7(), Uuid::now_v7());
    let a = spawn_multi_group_server(19957, &dir.path().join("a"), "/raft", &[one, two]).await;
    let b =
        spawn_multi_group_server(19958, &dir.path().join("b"), "/internal/raft", &[one, two]).await;
    let path = dir.path().join("bootstrap.bundle");
    std::fs::write(&path, bootstrap_document(one, &one.to_string(), "orders"))
        .expect("write bundle");

    for (index, group) in [one, two].into_iter().enumerate() {
        let spec = GroupSpec::from_str(&format!("{group}:{}", b.raft_base)).expect("group spec");
        let bundle = (group == one).then(|| path.clone());
        tokio::time::timeout(
            Duration::from_secs(20),
            api::spawn_bootstrap(a.groups.clone(), a.nodes[index].clone(), spec.peers, bundle),
        )
        .await
        .expect("bootstrap finished")
        .expect("bootstrap task")
        .expect("bootstrap succeeds");
    }

    for index in 0..2 {
        let pair = [&a.nodes[index], &b.nodes[index]];
        let leader = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let leaders: Vec<_> = pair.iter().map(|n| n.metrics().current_leader).collect();
                if leaders[0].is_some() && leaders[0] == leaders[1] {
                    break leaders[0].expect("a leader");
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("both members agree on a leader");
        let voters: std::collections::BTreeSet<Uuid> = pair[0]
            .metrics()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        assert_eq!(voters, pair.iter().map(|n| n.id).collect());

        let leader = pair
            .iter()
            .find(|n| n.id == leader)
            .expect("the leader is a member");
        let response = leader
            .submit_bundle(one_event(leader.group_id.as_bytes()))
            .await
            .expect("write");
        assert_eq!(response.parts[0].outcome, Outcome::Applied);
    }

    // The first group holds its bootstrap bundle's two events and the write; the second holds
    // only its write. Each event carries its own group's id as its body.
    for (index, (group, expected)) in [(one, 3), (two, 1)].into_iter().enumerate() {
        let follower = &b.nodes[index];
        let events = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let events = follower.read_events().await.expect("read");
                if events.len() >= expected {
                    break events;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the write replicates");
        assert_eq!(events.len(), expected, "group {group}");
        assert_eq!(
            events.last().expect("an event").body,
            group.as_bytes(),
            "group {group} holds only its own write"
        );
    }
    assert_eq!(
        b.nodes[0]
            .group_config()
            .await
            .expect("config")
            .get(group_config::NAME_KEY)
            .map(String::as_str),
        Some("orders"),
        "the bootstrap bundle's configuration replicates"
    );
}

/// A node with no state for a group that a peer already runs has lost its storage. Bootstrap must
/// refuse that group rather than create a second one with the same id, and stop serving it, while
/// the node's other group keeps running.
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_refuses_a_group_that_a_peer_reports_initialized() {
    let dir = tempfile::tempdir().expect("tempdir");
    let other = Uuid::now_v7();

    // The peer already runs `GROUP`.
    let peer = spawn_single_member(19955, &dir.path().join("peer"), None).await;

    // The wiped node runs `GROUP` and `other` on one server.
    let addr = "127.0.0.1:19956";
    let mut nodes = Vec::new();
    for group in [GROUP, other] {
        let base_url = url::Url::parse(&format!(
            "http://{addr}{}",
            api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, group)
        ))
        .expect("url");
        nodes.push(Arc::new(
            EventSorcererNode::new(NodeConfig {
                group_id: group,
                instance_id: Uuid::now_v7(),
                base_url: EsNode::new(base_url).expect("valid RAFT URL"),
                storage: api::platform_storage(&dir.path().join("wiped"), group).expect("storage"),
                raft_timeouts: RaftTimeouts::default(),
                checkpoints: Default::default(),
            })
            .await
            .expect("open node"),
        ));
    }
    let groups = Groups::new(nodes.clone());
    let app = api::routes::router(
        groups.clone(),
        api::routes::DEFAULT_RAFT_PREFIX,
        None,
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    let (_server, _stop) = serve(listener, app);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let refused = tokio::time::timeout(
        Duration::from_secs(10),
        api::spawn_bootstrap(
            groups.clone(),
            nodes[0].clone(),
            peers(&[peer.raft_base.as_str()]),
            None,
        ),
    )
    .await
    .expect("bootstrap finished")
    .expect("bootstrap task")
    .expect_err("bootstrap must refuse the group");
    let refused = refused.to_string();
    for remedy in [
        "already report it".to_string(),
        format!("without --bootstrap-group {GROUP}"),
        format!("new id {}", nodes[0].id),
        nodes[0].self_as_member().1.base_url().to_string(),
    ] {
        assert!(refused.contains(&remedy), "{remedy:?} in {refused}");
    }
    assert!(!nodes[0].is_initialized().await.expect("is_initialized"));

    tokio::time::timeout(
        Duration::from_secs(10),
        api::spawn_bootstrap(groups.clone(), nodes[1].clone(), Vec::new(), None),
    )
    .await
    .expect("bootstrap finished")
    .expect("bootstrap task")
    .expect("the other group is unaffected");

    let http = reqwest::Client::new();
    let get = |path: String| {
        let http = http.clone();
        async move {
            http.get(format!("http://{addr}{path}"))
                .send()
                .await
                .expect("http")
        }
    };
    let metrics = get(format!("/cluster/{GROUP}/metrics")).await;
    assert_eq!(metrics.status(), 503);
    assert!(
        metrics.text().await.expect("body").contains("refused"),
        "the refusal says why"
    );
    let refused_read = common::read_group(addr, GROUP)
        .await
        .expect_err("a refused group serves no reads");
    assert_eq!(refused_read.code, "unavailable", "{refused_read:?}");
    let vote = http
        .post(format!("http://{addr}/raft/{GROUP}/vote"))
        .header(
            event_sorcerer_sdk::routes::ES_TARGET_MEMBER,
            nodes[0].id.to_string(),
        )
        .json(&openraft::raft::VoteRequest {
            vote: openraft::Vote::new(1, peer.id),
            last_log_id: None,
        })
        .send()
        .await
        .expect("http vote");
    assert_eq!(
        vote.status(),
        503,
        "the refused group's RAFT routes are closed too"
    );
    assert_eq!(get(format!("/cluster/{other}/metrics")).await.status(), 200);
    common::read_group(addr, other)
        .await
        .expect("the other group still serves reads");
}

/// Publishes one event to `GROUP` through `/ws/v1`, with `extra` beside its `es-*` headers.
async fn post_event(
    addr: &str,
    kind: &str,
    topic: &str,
    body: Vec<u8>,
    extra: &[(&str, &str)],
) -> Result<common::Published, common::WsError> {
    let id = Uuid::now_v7().to_string();
    let mut headers = vec![
        (bundle::ES_EVENT_KIND, kind),
        (bundle::ES_ID, id.as_str()),
        (bundle::ES_TOPIC, topic),
    ];
    if !extra.iter().any(|(name, _)| *name == bundle::ES_TTL) {
        headers.push((bundle::ES_TTL, "null"));
    }
    headers.extend_from_slice(extra);
    common::publish(addr, GROUP, &headers, body).await
}

/// A narrowed allow-list refuses a bundle with a kind it does not match, whole, before anything
/// is proposed: a single event, and a multipart bundle where only one part is disallowed.
#[tokio::test(flavor = "multi_thread")]
async fn a_narrowed_kind_allow_list_refuses_a_disallowed_kind() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member_with(
        19721,
        &dir.path().join("a"),
        None,
        Some(EventKindAllowList::new(["order.*"])),
    )
    .await;

    let allowed = post_event(&node.addr, "order.placed", "orders", b"x".to_vec(), &[])
        .await
        .expect("publish");
    assert_eq!(allowed.outcome(0), "applied");
    let last_log_before = node.node.metrics().last_log_index;

    let refused = post_event(
        &node.addr,
        evict::EVENTS_EVICT_PROGRESS,
        evict::EVICT_TOPIC,
        b"{}".to_vec(),
        &[],
    )
    .await
    .expect_err("the allow-list must refuse it");
    assert_eq!(refused.code, "rejected", "{refused:?}");
    assert!(
        refused
            .message
            .contains(r#"event kind "events.evict_progress" is not allowed"#),
        "{refused:?}"
    );

    let body = format!(
        "--{b}\r\n{kind}: order.placed\r\n{ttl}: null\r\n{id}: {id0}\r\n{topic}: orders\r\n\r\nfirst\r\n\
--{b}\r\n{kind}: user.signed_up\r\n{ttl}: null\r\n{id}: {id1}\r\n{topic}: users\r\n\r\nsecond\r\n--{b}--\r\n",
        b = "BOUNDARY",
        kind = bundle::ES_EVENT_KIND,
        ttl = bundle::ES_TTL,
        id = bundle::ES_ID,
        topic = bundle::ES_TOPIC,
        id0 = Uuid::now_v7(),
        id1 = Uuid::now_v7(),
    );
    let content_type = ("content-type", "multipart/x-es-bundle; boundary=BOUNDARY");
    let refused = common::publish(&node.addr, GROUP, &[content_type], body)
        .await
        .expect_err("the allow-list must refuse the whole bundle");
    assert_eq!(refused.code, "rejected", "{refused:?}");
    assert!(
        refused
            .message
            .contains(r#"part 1: event kind "user.signed_up" is not allowed"#),
        "{refused:?}"
    );

    // A body that does not decode is still `rejected` with the list installed, not `internal`.
    let malformed = common::publish(&node.addr, GROUP, &[content_type], "no boundary here")
        .await
        .expect_err("a body that does not decode must be refused");
    assert_eq!(malformed.code, "rejected", "{malformed:?}");
    assert!(
        malformed.message.contains("malformed bundle"),
        "{malformed:?}"
    );

    assert_eq!(
        node.node.metrics().last_log_index,
        last_log_before,
        "a refused bundle must not reach the log"
    );
    assert_eq!(
        stored_kinds(&node).await,
        ["order.placed"],
        "only the allowed event may be stored"
    );
}

/// The allow-list skips a part with no kind and leaves it to Gate 1, which refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_with_no_kind_passes_the_allow_list_and_is_refused_by_gate_1() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member_with(
        19724,
        &dir.path().join("a"),
        None,
        Some(EventKindAllowList::new(["order.*"])),
    )
    .await;

    let id = Uuid::now_v7().to_string();
    let refused = common::publish(
        &node.addr,
        GROUP,
        &[(bundle::ES_ID, &id), (bundle::ES_TOPIC, "orders")],
        "x",
    )
    .await
    .expect_err("Gate 1 must refuse it");
    assert_eq!(refused.code, "rejected", "{refused:?}");
    assert!(
        refused
            .message
            .contains(&format!("missing required {}", bundle::ES_EVENT_KIND)),
        "{refused:?}"
    );
    assert!(stored_kinds(&node).await.is_empty());
}

/// A list holding only `*` lets through an ordinary kind and `events.evict_immediately`, a
/// client-facing kind on the reserved `es.evict` topic. The `api` binary installs no list at
/// all for `*` (see `Cli::event_kind_allow_list`); this covers an embedder that installs one.
#[tokio::test(flavor = "multi_thread")]
async fn an_allow_all_kind_list_allows_everything() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member_with(
        19722,
        &dir.path().join("a"),
        None,
        Some(EventKindAllowList::new([api::routes::ALLOW_ALL])),
    )
    .await;

    let ordinary = post_event(&node.addr, "order.placed", "orders", b"x".to_vec(), &[])
        .await
        .expect("publish");
    assert_eq!(ordinary.outcome(0), "applied");

    let request = evict::EvictRequestBody::new(Uuid::now_v7().to_string(), "physical");
    post_event(
        &node.addr,
        evict::EVENTS_EVICT_IMMEDIATELY,
        evict::EVICT_TOPIC,
        request.encode(),
        &[("content-type", "application/json")],
    )
    .await
    .expect("publish");

    assert_eq!(
        stored_kinds(&node).await,
        ["order.placed", evict::EVENTS_EVICT_IMMEDIATELY]
    );
}

/// The `es-event-kind` of every stored event, in store order.
async fn stored_kinds(node: &TestNode) -> Vec<String> {
    node.node
        .read_events()
        .await
        .expect("read")
        .into_iter()
        .map(|e| e.event_kind)
        .collect()
}

/// The TTL and purge loops propose their chunks through `submit_bundle`, not through
/// `POST /events/v1/{group}` or `/ws/v1`, and `apply()` writes the purge's progress and completion
/// events itself. So a list that refuses the internal kinds from clients leaves both loops working.
#[tokio::test(flavor = "multi_thread")]
async fn the_ttl_and_purge_loops_bypass_a_narrowed_kind_allow_list() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member_with(
        19723,
        &dir.path().join("a"),
        None,
        Some(EventKindAllowList::new([
            "test.*",
            evict::EVENTS_EVICT_IMMEDIATELY,
        ])),
    )
    .await;

    let refused = post_event(
        &node.addr,
        event_sorcerer_sdk::ttl::EVENTS_TTL_CHUNK,
        &GROUP.to_string(),
        b"{}".to_vec(),
        &[],
    )
    .await
    .expect_err("the allow-list should refuse events.ttl_chunk from a client");
    assert_eq!(refused.code, "rejected", "{refused:?}");
    assert!(
        refused
            .message
            .contains(r#"event kind "events.ttl_chunk" is not allowed"#),
        "{refused:?}"
    );

    post_event(
        &node.addr,
        "test.happened",
        "ttl-test",
        b"x".to_vec(),
        &[(bundle::ES_TTL, "PT0.001S")],
    )
    .await
    .expect("publish");
    tokio::time::sleep(Duration::from_millis(5)).await;
    let proposed = TtlManager::new(node.node.clone())
        .run_once()
        .await
        .expect("ttl pass");
    assert_eq!(proposed, 1);
    assert!(node.node.read_events().await.expect("read").is_empty());

    let root = Uuid::now_v7();
    node.node
        .submit_bundle(Bundle::single(linked_event(root, b"R", "unrelated", root)))
        .await
        .expect("submit root");
    let request = evict::EvictRequestBody::new(root.to_string(), "physical");
    post_event(
        &node.addr,
        evict::EVENTS_EVICT_IMMEDIATELY,
        evict::EVICT_TOPIC,
        request.encode(),
        &[("content-type", "application/json")],
    )
    .await
    .expect("publish");

    PurgeManager::new(node.node.clone())
        .run_once()
        .await
        .expect("purge pass");
    assert_eq!(
        stored_kinds(&node).await,
        [
            evict::EVENTS_EVICT_IMMEDIATELY,
            evict::EVENTS_EVICT_PROGRESS,
            evict::EVENTS_EVICT_COMPLETED,
        ],
        "the root is purged, and the loop records its progress and completion"
    );
}

/// `api::metrics::start` on every member of a three-node group, as `main` runs it with the
/// default `--health-projector when-leader`: each follower's samples reach the leader over the
/// real `POST /events/v1/{group}` route, and the leader's health projector declares the
/// `metrics.health` projection type and keeps a row for every member in it.
/// `a_followers_health_projector_writes_through_the_leader` covers a follower run with `on`.
#[tokio::test(flavor = "multi_thread")]
async fn every_member_reports_metrics_and_the_leader_projects_their_health() {
    use event_sorcerer_sdk::storage::projection::ProjectionWrite;
    use event_sorcerer_sdk::topic;
    use event_sorcerer_sdk::topic::ProjectionType;
    use event_sorcerer_sdk_metrics::HealthRecord;
    use event_sorcerer_sdk_metrics::NodeHealth;
    use event_sorcerer_sdk_metrics::Sample;
    use event_sorcerer_sdk_metrics::Status;
    use event_sorcerer_sdk_metrics::HEALTH_TOPIC;
    use event_sorcerer_sdk_metrics::METRICS_SAMPLED;
    use event_sorcerer_sdk_metrics::METRICS_TOPIC;

    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = [
        spawn_node(19401, &dir.path().join("a"), "/raft").await,
        spawn_node(19402, &dir.path().join("b"), "/internal/raft").await,
        spawn_node(19403, &dir.path().join("c"), "/x").await,
    ];
    nodes[0]
        .node
        .bootstrap(
            nodes
                .iter()
                .map(|n| {
                    (
                        n.id,
                        EsNode::new(n.base_url.clone()).expect("valid RAFT URL"),
                    )
                })
                .collect(),
        )
        .await
        .expect("bootstrap");

    let start_metrics = || -> Vec<_> {
        nodes
            .iter()
            .map(|n| {
                api::metrics::start(
                    n.node.clone(),
                    Duration::from_millis(500),
                    Some(event_sorcerer_sdk_metrics::DEFAULT_SAMPLE_TTL),
                    HealthProjector::default(),
                )
                .expect("start")
            })
            .collect()
    };
    let metrics = start_metrics();
    let members: std::collections::BTreeSet<Uuid> = nodes.iter().map(|n| n.id).collect();
    // Metrics wait until the group is bootstrapped. The bootstrap bundle declares the topic
    // registry, which the `metrics.health` projection type needs.
    let group_id = nodes[0].node.group_id;
    let part = |kind: &'static str, id: String, body: &str| {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, id);
        headers.push(bundle::ES_TOPIC, group_id.to_string());
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(headers, body.as_bytes().to_vec())
    };
    let response = agreed_leader(&nodes.iter().collect::<Vec<_>>())
        .await
        .node
        .submit_bundle(Bundle::new(
            Headers::new(),
            vec![
                part(group_config::GROUP_CREATED, group_id.to_string(), "{}"),
                part(
                    topic::TOPIC_CREATED,
                    Uuid::now_v7().to_string(),
                    r#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
                ),
            ],
        ))
        .await
        .expect("the group's first entry");
    let outcomes: Vec<_> = response.parts.iter().map(|p| p.outcome.clone()).collect();
    assert_eq!(outcomes, [Outcome::Applied, Outcome::Applied]);

    let health_type = ProjectionType::new(HEALTH_TOPIC).expect("a projection type name");
    let leader = || {
        let leader = nodes[0].node.metrics().current_leader;
        nodes.iter().find(|n| Some(n.id) == leader)
    };
    let health_rows = |node: Arc<EventSorcererNode>| {
        let health_type = health_type.clone();
        async move {
            node.read_projection_page(&health_type, None, 100)
                .await
                .expect("read the health projection")
                .into_iter()
                .map(|row| {
                    let health = HealthRecord::decode(&row.body)
                        .expect("health row decodes")
                        .health;
                    assert_eq!(row.id, health.node_id.to_string(), "a row's id is its node");
                    (health.node_id, health)
                })
                .collect::<std::collections::BTreeMap<Uuid, NodeHealth>>()
        }
    };

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(leader) = leader() {
                let events = leader.node.read_events().await.expect("read_events");
                let reporters: std::collections::BTreeSet<Uuid> = events
                    .iter()
                    .filter(|e| e.topic == METRICS_TOPIC && e.event_kind == METRICS_SAMPLED)
                    .map(|e| Sample::decode(&e.body).expect("sample decodes").node_id)
                    .collect();
                let declared = leader
                    .node
                    .projection_type_of(HEALTH_TOPIC)
                    .await
                    .expect("lookup");
                if declared.is_some() {
                    let projected = health_rows(leader.node.clone()).await;
                    // Up, and with the node's own sample folded in, so that the row is final.
                    let all_up = projected.len() == members.len()
                        && members.iter().all(|member| {
                            projected.get(member).is_some_and(|health| {
                                health.status == Status::Up && health.role.is_some()
                            })
                        });
                    if reporters == members && all_up {
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("every member's samples reach the leader, and every member is projected up");
    let entry = leader()
        .expect("a leader")
        .node
        .lookup_topic(HEALTH_TOPIC)
        .await
        .expect("lookup")
        .expect("the registry has a row for health");
    assert_eq!(
        (entry.ttl, entry.tombstone_ttl),
        (None, None),
        "health is declared with rows and tombstones that are never evicted"
    );
    assert!(
        !leader()
            .expect("a leader")
            .node
            .read_events()
            .await
            .expect("read_events")
            .iter()
            .any(|e| e.topic == HEALTH_TOPIC),
        "health is written only as projection rows, never as events"
    );

    // A restarted projector reads the rows back, so it does not rewrite a row that has not
    // changed. A real change in health during the window may still be written, so each write is
    // compared with the row before it rather than counted.
    // The health upserts queued on `writes`, without waiting for more.
    let queued_health_upserts =
        |writes: &mut tokio::sync::broadcast::Receiver<Arc<ProjectionWrite>>| {
            let mut upserts: Vec<NodeHealth> = Vec::new();
            loop {
                let write = match writes.try_recv() {
                    Ok(write) => write,
                    Err(tokio::sync::broadcast::error::TryRecvError::Empty) => return upserts,
                    Err(e) => panic!("the projection writes channel failed: {e}"),
                };
                if let ProjectionWrite::Upserted {
                    projection_type,
                    row,
                } = write.as_ref()
                {
                    if *projection_type == health_type {
                        upserts.push(
                            HealthRecord::decode(&row.body)
                                .expect("health row decodes")
                                .health,
                        );
                    }
                }
            }
        };
    let leader_node = leader().expect("a leader").node.clone();
    let mut writes = leader_node.projection_writes();
    let mut previous = health_rows(leader_node.clone()).await;
    // The old projector may have written a row between the subscription and the read. The
    // channel delivers writes in commit order, so applying the queued ones brings `previous` up
    // to date, and only the writes after this point are checked.
    for health in queued_health_upserts(&mut writes) {
        previous.insert(health.node_id, health);
    }
    drop(metrics);
    let _metrics = start_metrics();
    tokio::time::sleep(Duration::from_secs(3)).await;
    for health in queued_health_upserts(&mut writes) {
        assert_ne!(
            previous.get(&health.node_id),
            Some(&health),
            "a restarted health projector rewrote a row that had not changed"
        );
        previous.insert(health.node_id, health);
    }

    // And the restarted projector is live: a follower that stops is reported down.
    let leader_id = nodes[0].node.metrics().current_leader;
    let stopped = nodes
        .iter()
        // Not `nodes[0]`: `leader()` asks it who the leader is.
        .find(|n| Some(n.id) != leader_id && n.id != nodes[0].id)
        .expect("a follower");
    stopped.kill().await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let leader = leader().expect("a leader");
            let row = leader
                .node
                .read_projection_row(&health_type, &stopped.id.to_string())
                .await
                .expect("read the stopped follower's row");
            let status = row.map(|row| {
                HealthRecord::decode(&row.body)
                    .expect("health row decodes")
                    .health
                    .status
            });
            if status == Some(Status::Down) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the restarted projector reports a stopped follower down");
}

/// `api::metrics::start` on every member, with `--health-projector on` for one follower and
/// `off` for the other members: the follower's declaration of the `metrics.health` projection type and
/// its health rows reach the leader over the real `POST /events/v1/{group}` route.
#[tokio::test(flavor = "multi_thread")]
async fn a_followers_health_projector_writes_through_the_leader() {
    use event_sorcerer_sdk::topic::ProjectionType;
    use event_sorcerer_sdk_metrics::HealthRecord;
    use event_sorcerer_sdk_metrics::Status;
    use event_sorcerer_sdk_metrics::HEALTH_TOPIC;

    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = [
        spawn_node(19406, &dir.path().join("a"), "/raft").await,
        spawn_node(19407, &dir.path().join("b"), "/raft").await,
        spawn_node(19408, &dir.path().join("c"), "/raft").await,
    ];
    nodes[0]
        .node
        .bootstrap(
            nodes
                .iter()
                .map(|n| {
                    (
                        n.id,
                        EsNode::new(n.base_url.clone()).expect("valid RAFT URL"),
                    )
                })
                .collect(),
        )
        .await
        .expect("bootstrap");
    let leader = agreed_leader(&nodes.iter().collect::<Vec<_>>()).await;
    let term = leader.node.metrics().current_term;
    let follower = nodes
        .iter()
        .find(|n| n.id != leader.id)
        .expect("a follower");

    let group_id = leader.node.group_id;
    let part = |kind: &'static str, id: String, body: &str| {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, id);
        headers.push(bundle::ES_TOPIC, group_id.to_string());
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(headers, body.as_bytes().to_vec())
    };
    let response = leader
        .node
        .submit_bundle(Bundle::new(
            Headers::new(),
            vec![
                part(group_config::GROUP_CREATED, group_id.to_string(), "{}"),
                part(
                    topic::TOPIC_CREATED,
                    Uuid::now_v7().to_string(),
                    r#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
                ),
            ],
        ))
        .await
        .expect("the group's first entry");
    let outcomes: Vec<_> = response.parts.iter().map(|p| p.outcome.clone()).collect();
    assert_eq!(outcomes, [Outcome::Applied, Outcome::Applied]);

    let _metrics: Vec<_> = nodes
        .iter()
        .map(|n| {
            let health = if n.id == follower.id {
                HealthProjector::On
            } else {
                HealthProjector::Off
            };
            api::metrics::start(n.node.clone(), Duration::from_millis(500), None, health)
                .expect("start")
        })
        .collect();

    let health_type = ProjectionType::new(HEALTH_TOPIC).expect("a projection type name");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let declared = leader
                .node
                .projection_type_of(HEALTH_TOPIC)
                .await
                .expect("lookup");
            if declared.is_some() {
                let rows = leader
                    .node
                    .read_projection_page(&health_type, None, 100)
                    .await
                    .expect("read the health projection");
                let up = rows
                    .iter()
                    .map(|row| HealthRecord::decode(&row.body).expect("health row decodes"))
                    .filter(|record| {
                        record.health.status == Status::Up && record.health.role.is_some()
                    })
                    .count();
                if up == nodes.len() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the follower's projector declares health and writes a row for every member");

    // The rows came through the leader's publish route only if the follower never led.
    assert_eq!(leader.node.metrics().current_term, term, "the term changed");
    assert_eq!(
        follower.node.metrics().current_leader,
        Some(leader.id),
        "the follower stayed a follower"
    );
}

/// Metrics run from the moment a group has a leader, but write nothing until the group is
/// bootstrapped, so a bootstrap bundle that arrives several sampling intervals later is still the
/// group's first application entry and may declare the topic registry (ADR 0013).
#[tokio::test(flavor = "multi_thread")]
async fn metrics_wait_for_the_bootstrap_bundle_so_it_can_declare_the_registry() {
    use event_sorcerer_sdk::topic;
    use event_sorcerer_sdk_metrics::METRICS_SAMPLED;
    use event_sorcerer_sdk_metrics::METRICS_TOPIC;

    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19404, &dir.path().join("a"), None).await;
    let _metrics = api::metrics::start(
        node.node.clone(),
        Duration::from_millis(100),
        None,
        HealthProjector::default(),
    )
    .expect("start metrics");

    // Ten sampling intervals with a leader and no entry: before the gate, the first sample
    // became the group's first entry here.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(node.node.read_events().await.expect("read").is_empty());
    assert!(!node
        .node
        .group_config()
        .await
        .expect("config")
        .contains_key(group_config::BOOTSTRAPPED_KEY));

    let part = |kind: &'static str, id: String, body: &str| {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, id);
        headers.push(bundle::ES_TOPIC, node.node.group_id.to_string());
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(headers, body.as_bytes().to_vec())
    };
    let response = node
        .node
        .submit_bundle(Bundle::new(
            Headers::new(),
            vec![
                part(
                    group_config::GROUP_CREATED,
                    node.node.group_id.to_string(),
                    "{}",
                ),
                part(
                    topic::TOPIC_CREATED,
                    Uuid::now_v7().to_string(),
                    r#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
                ),
            ],
        ))
        .await
        .expect("submit the bootstrap bundle");
    let outcomes: Vec<_> = response.parts.iter().map(|p| p.outcome.clone()).collect();
    assert_eq!(outcomes, [Outcome::Applied, Outcome::Applied]);
    assert!(
        node.node
            .lookup_topic(topic::REGISTRY_TYPE)
            .await
            .expect("lookup")
            .is_some(),
        "the group has a topic registry"
    );
    assert_eq!(
        node.node
            .group_config()
            .await
            .expect("config")
            .get(group_config::BOOTSTRAPPED_KEY),
        Some(&response.index.to_string()),
        "the bootstrap bundle is the group's first application entry"
    );

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let events = node.node.read_events().await.expect("read");
            if events
                .iter()
                .any(|e| e.topic == METRICS_TOPIC && e.event_kind == METRICS_SAMPLED)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("metrics samples appear once the group is bootstrapped");
}

/// In a group whose first entry did not declare the topic registry, the health projector stays
/// idle: it declares nothing, writes nothing, and does not keep submitting entries to the log.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_topic_registry_the_health_projector_stays_idle() {
    use event_sorcerer_sdk::topic;
    use event_sorcerer_sdk_metrics::HEALTH_TOPIC;
    use event_sorcerer_sdk_metrics::METRICS_SAMPLED;
    use event_sorcerer_sdk_metrics::METRICS_TOPIC;

    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19405, &dir.path().join("a"), None).await;
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, group_config::GROUP_CREATED);
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, node.node.group_id.to_string());
    headers.push(bundle::ES_TOPIC, node.node.group_id.to_string());
    headers.push(bundle::CONTENT_TYPE, "application/json");
    let response = node
        .node
        .submit_bundle(Bundle::single(Part::new(headers, b"{}".to_vec())))
        .await
        .expect("submit the bootstrap bundle");
    let outcomes: Vec<_> = response.parts.iter().map(|p| p.outcome.clone()).collect();
    assert_eq!(outcomes, [Outcome::Applied]);
    let _metrics = api::metrics::start(
        node.node.clone(),
        Duration::from_millis(100),
        None,
        HealthProjector::default(),
    )
    .expect("start metrics");

    let samples = |events: &[StoredEvent]| {
        events
            .iter()
            .filter(|e| e.topic == METRICS_TOPIC && e.event_kind == METRICS_SAMPLED)
            .count() as u64
    };
    let applied = || {
        node.node
            .metrics()
            .last_applied
            .map_or(0, |log_id| log_id.index)
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while samples(&node.node.read_events().await.expect("read")) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("metrics samples appear once the group is bootstrapped");

    // Every new entry in the window should be a sample. A projector that kept re-submitting its
    // declaration would add entries of its own, each of which wakes it again.
    let applied_before = applied();
    let samples_before = samples(&node.node.read_events().await.expect("read"));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let events = node.node.read_events().await.expect("read");
    let new_samples = samples(&events) - samples_before;
    let new_entries = applied() - applied_before;
    assert!(
        new_entries <= new_samples + 5,
        "{new_entries} entries were applied in the window, but only {new_samples} samples were stored"
    );

    assert!(
        node.node
            .lookup_topic(HEALTH_TOPIC)
            .await
            .expect("lookup")
            .is_none(),
        "health has no registry row"
    );
    assert!(
        !events
            .iter()
            .any(|e| e.topic == HEALTH_TOPIC || e.event_kind == topic::TOPIC_CREATED),
        "the projector wrote nothing"
    );
}

/// Declares the registry and `widgets` as a projection type with `consensus`, as the group's
/// first entry.
async fn declare_widgets_with_consensus(addr: &str, consensus: &str) {
    let created = |body: serde_json::Value| {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, topic::TOPIC_CREATED);
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, GROUP.to_string());
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(headers, body.to_string().into_bytes())
    };
    common::post_applied(
        addr,
        GROUP,
        &[
            created(serde_json::json!({
                "name": topic::REGISTRY_TYPE,
                "asProjection": true,
                "ttl": "PT0S",
                "tombstoneTtl": "PT0S",
            })),
            created(serde_json::json!({
                "name": common::WIDGETS,
                "asProjection": true,
                "ttl": null,
                "tombstoneTtl": null,
                "consensus": consensus,
            })),
        ],
    )
    .await;
}

/// POSTs `parts` as one bundle to `GROUP` on `addr`, with `outer` as request headers, and
/// returns the status and body, whatever the status.
async fn post_parts(
    addr: &str,
    outer: &[(&str, &str)],
    parts: &[Part<'_>],
) -> (reqwest::StatusCode, String) {
    let (content_type, body) = bundle::encode_mixed(parts);
    let content_type =
        content_type.replacen(bundle::MIXED_MEDIA_TYPE, bundle::ENVELOPE_MEDIA_TYPE, 1);
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}/events/v1/{GROUP}"))
        .header(bundle::CONTENT_TYPE, content_type)
        .body(body);
    for (name, value) in outer {
        request = request.header(*name, *value);
    }
    let response = request.send().await.expect("post the bundle");
    let status = response.status();
    (status, response.text().await.expect("response body"))
}

/// Waits until `node` holds row `id` of `widgets` with `body`.
async fn wait_for_widget(
    node: &TestNode,
    id: &str,
    body: &[u8],
) -> event_sorcerer_sdk::storage::projection::ProjectionRow {
    let widgets = topic::ProjectionType::new(common::WIDGETS).expect("name");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(row) = node
                .node
                .read_projection_row(&widgets, id)
                .await
                .expect("read row")
            {
                if row.body == body {
                    break row;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("member {} never stored widget {id}", node.id))
}

fn stored_consensus(
    row: &event_sorcerer_sdk::storage::projection::ProjectionRow,
) -> Option<String> {
    let headers: Headers = serde_json::from_slice(&row.headers).expect("headers");
    headers.get(bundle::ES_CONSENSUS).map(str::to_string)
}

/// Bypassed writes end to end on three members (ADR 0020): the leader stores a write to a
/// `consensus: bypass` type without proposing it and pushes the row to each follower, where a
/// `/ws/v1` subscription hears the upsert and the delete with `es-consensus: bypass`. A follower
/// answers 503 to a bypassed write, and a bundle that mixes a bypass part with another part is
/// refused with 400 even when it is not atomic. A bundle of only bypass parts lands whole on
/// every member.
#[tokio::test(flavor = "multi_thread")]
async fn a_bypassed_write_skips_the_log_and_reaches_every_member() {
    bypassed_writes_reach_every_member([19621, 19622, 19623], "bypass").await;
}

/// As [`a_bypassed_write_skips_the_log_and_reaches_every_member`], for a `consensus: optional`
/// type whose writes each carry `es-consensus: bypass`
/// (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`).
#[tokio::test]
async fn a_write_that_asks_to_bypass_an_optional_type_reaches_every_member() {
    bypassed_writes_reach_every_member([19624, 19625, 19626], "optional").await;
}

/// The scenario of [`a_bypassed_write_skips_the_log_and_reaches_every_member`] on three members
/// at `ports`, with `widgets` declared with `consensus`. When `consensus` is `optional`, each
/// write to `widgets` asks to bypass with `es-consensus: bypass`.
async fn bypassed_writes_reach_every_member(ports: [u16; 3], consensus: &str) {
    let bypassing = |mut part: Part<'static>| {
        if consensus == "optional" {
            part.headers
                .push(bundle::ES_CONSENSUS, bundle::ES_CONSENSUS_BYPASS);
        }
        part
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = Vec::new();
    for port in ports {
        nodes.push(spawn_node(port, &dir.path().join(port.to_string()), "/raft").await);
    }
    let leader_id = bootstrap_group(&nodes.iter().collect::<Vec<_>>()).await.id;
    let leader = nodes.iter().find(|n| n.id == leader_id).expect("leader");
    let followers: Vec<&TestNode> = nodes.iter().filter(|n| n.id != leader_id).collect();
    declare_widgets_with_consensus(&leader.addr, consensus).await;
    let applied = |node: &TestNode| node.node.metrics().last_applied.map(|id| id.index);
    tokio::time::timeout(Duration::from_secs(10), async {
        while followers.iter().any(|f| applied(f) < applied(leader)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the followers never applied the declaration");

    let mut socket = common::connect(&followers[0].addr).await;
    let group = GROUP.to_string();
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", &group),
            ("es-meta-topic", common::WIDGETS),
        ],
    )
    .await;
    for expected in ["current-rows", "caught-up"] {
        let document = common::receive(&mut socket).await;
        assert_eq!(common::op(&document), expected, "{:?}", document.headers);
    }

    let log_before = leader.node.metrics().last_log_index;
    let id = Uuid::now_v7().to_string();
    common::post_applied(
        &leader.addr,
        GROUP,
        &[bypassing(common::upserted(&id, 1, "a"))],
    )
    .await;
    assert_eq!(
        leader.node.metrics().last_log_index,
        log_before,
        "a bypassed write was proposed"
    );
    let row = wait_for_widget(leader, &id, b"a").await;
    assert_eq!(stored_consensus(&row).as_deref(), Some("bypass"));
    for follower in &followers {
        assert_eq!(wait_for_widget(follower, &id, b"a").await, row);
    }
    let upserted = common::receive(&mut socket).await;
    assert_eq!(common::op(&upserted), "event", "{:?}", upserted.headers);
    assert_eq!(upserted.headers.get(bundle::ES_ID), Some(id.as_str()));
    assert_eq!(upserted.headers.get(bundle::ES_CONSENSUS), Some("bypass"));
    assert_eq!(&upserted.body[..], b"a");

    common::post_applied(&leader.addr, GROUP, &[bypassing(common::deleted(&id, 2))]).await;
    let deleted = common::receive(&mut socket).await;
    assert_eq!(
        deleted.headers.get(bundle::ES_EVENT_KIND),
        Some(topic::PROJECTION_ENTRY_DELETED),
        "{:?}",
        deleted.headers
    );
    assert_eq!(deleted.headers.get(bundle::ES_ID), Some(id.as_str()));
    assert_eq!(deleted.headers.get(bundle::ES_CONSENSUS), Some("bypass"));

    let (status, body) = post_parts(
        &followers[0].addr,
        &[],
        &[bypassing(common::upserted(
            &Uuid::now_v7().to_string(),
            1,
            "b",
        ))],
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let mut ordinary = Headers::new();
    ordinary.push(bundle::ES_EVENT_KIND, "test.happened");
    ordinary.push(bundle::ES_TTL, "null");
    ordinary.push(bundle::ES_ID, Uuid::now_v7().to_string());
    ordinary.push(bundle::ES_TOPIC, "cluster-test");
    let mixed = [
        Part::new(ordinary, b"x".to_vec()),
        bypassing(common::upserted(&Uuid::now_v7().to_string(), 1, "c")),
    ];
    // A follower's registry may be behind the leader's, so it does not refuse a mixed bundle.
    let (status, body) =
        post_parts(&followers[0].addr, &[(bundle::ES_ATOMIC, "false")], &mixed).await;
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let (status, body) = post_parts(&leader.addr, &[(bundle::ES_ATOMIC, "false")], &mixed).await;
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.contains("part 1") && body.contains("cannot share a bundle"),
        "{body}"
    );
    assert!(!body.contains("part 0"), "{body}");

    let ids = common::sorted_ids(2);
    common::post_applied(
        &leader.addr,
        GROUP,
        &[
            bypassing(common::upserted(&ids[0], 1, "first")),
            bypassing(common::upserted(&ids[1], 1, "second")),
        ],
    )
    .await;
    for node in &nodes {
        wait_for_widget(node, &ids[0], b"first").await;
        wait_for_widget(node, &ids[1], b"second").await;
    }
    for node in &nodes {
        node.kill().await;
    }
}

/// `GET url` with `es-read-mode: mode` and `headers`, without following a redirect.
async fn get_in_mode(url: &str, mode: &str, headers: &[(&str, &str)]) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("client");
    let mut request = client.get(url).header(bundle::ES_READ_MODE, mode);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.send().await.expect("get")
}

/// A follower that is up to date serves every mode but `linear-redirect` itself. While it is
/// behind, `local` still answers from its own state, `near-linear-redirect` redirects,
/// `linear-catchup` gives up with a 503, and a redirect that is followed reaches the leader.
#[tokio::test(flavor = "multi_thread")]
async fn a_follower_serves_redirects_or_refuses_as_the_read_mode_says() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let (nodes, leader) = spawn_with_gated_follower(
        dir.path(),
        [19931, 19932, 19933],
        CheckpointPolicy::default(),
        &gate,
    )
    .await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);
    let path = format!("/topics/v1/{GROUP}/reads?length=10");
    let url = format!("http://{}{path}", follower.addr);
    let on_leader = format!("http://{}{path}", leader.addr);

    for mode in ["local", "linear-catchup"] {
        assert_eq!(get_in_mode(&url, mode, &[]).await.status(), 200, "{mode}");
    }
    let redirected = get_in_mode(&url, "linear-redirect", &[]).await;
    assert_eq!(redirected.status(), 307);
    assert_eq!(redirected.headers()["location"], on_leader.as_str());

    gate.store(true, Ordering::SeqCst);
    post_event(&leader.addr, "test.happened", "reads", b"new".to_vec(), &[])
        .await
        .expect("publish");

    assert_eq!(get_in_mode(&url, "local", &[]).await.status(), 200);
    let redirected = get_in_mode(&url, "near-linear-redirect", &[]).await;
    assert_eq!(redirected.status(), 307);
    assert_eq!(redirected.headers()["location"], on_leader.as_str());
    let behind = get_in_mode(
        &url,
        "linear-catchup",
        &[(bundle::ES_READ_CATCHUP_TIMEOUT, "PT1S")],
    )
    .await;
    assert_eq!(behind.status(), 503);
    assert!(behind.headers().contains_key("es-meta-leader"));
    let followed = reqwest::Client::new()
        .get(&url)
        .header(bundle::ES_READ_MODE, "near-linear-redirect")
        .send()
        .await
        .expect("get");
    assert_eq!(followed.status(), 200);
    assert!(followed.text().await.expect("body").contains("new"));

    let mut socket = common::connect(&follower.addr).await;
    let group = GROUP.to_string();
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &Uuid::now_v7().to_string()),
            ("es-meta-group", &group),
            ("es-meta-topic", "reads"),
            (bundle::ES_READ_MODE, "near-linear-redirect"),
        ],
    )
    .await;
    let redirect = common::receive(&mut socket).await;
    assert_eq!(common::op(&redirect), "redirect", "{:?}", redirect.headers);
    assert_eq!(redirect.headers.get("es-meta-sub"), Some("s"));
    let websocket = format!("http://{}/ws/v1", leader.addr);
    assert_eq!(redirect.headers.get("location"), Some(websocket.as_str()));
    gate.store(false, Ordering::SeqCst);
    for node in &nodes {
        node.kill().await;
    }
}

/// A leader that has lost its quorum still thinks that it leads. It refuses a read in any mode
/// but `local`, and the idle check ends each open subscription, to events and to rows, while a
/// `local` read still answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_without_a_quorum_refuses_linear_reads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = Vec::new();
    for port in [19941, 19942, 19943] {
        nodes.push(spawn_node(port, &dir.path().join(port.to_string()), "/raft").await);
    }
    let leader_id = bootstrap_group(&nodes.iter().collect::<Vec<_>>()).await.id;
    let (leaders, followers): (Vec<_>, Vec<_>) =
        nodes.iter().partition(|node| node.id == leader_id);
    let leader = leaders[0];

    let mut socket = common::connect(&leader.addr).await;
    let group = GROUP.to_string();
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &Uuid::now_v7().to_string()),
            ("es-meta-group", &group),
            ("es-meta-topic", "quiet"),
            (bundle::ES_READ_MODE, "linear-redirect"),
            (bundle::ES_READ_IDLE_CHECK, "PT1S"),
        ],
    )
    .await;
    for expected in ["subscribed", "caught-up"] {
        let document = common::receive(&mut socket).await;
        assert_eq!(common::op(&document), expected, "{:?}", document.headers);
    }

    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", &group),
            ("es-meta-topic", common::WIDGETS),
            (bundle::ES_READ_MODE, "linear-redirect"),
            (bundle::ES_READ_IDLE_CHECK, "PT1S"),
        ],
    )
    .await;
    for expected in ["subscribed", "current-rows", "caught-up"] {
        let document = common::receive(&mut socket).await;
        assert_eq!(common::op(&document), expected, "{:?}", document.headers);
    }

    for follower in followers {
        follower.kill().await;
    }

    // The two subscriptions end in either order.
    let mut subs = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let ended = common::receive(&mut socket).await;
        assert_eq!(common::op(&ended), "error", "{:?}", ended.headers);
        assert_eq!(ended.headers.get("es-meta-code"), Some("unavailable"));
        assert!(ended.headers.contains("es-meta-leader"));
        subs.insert(ended.headers.get("es-meta-sub").map(str::to_string));
    }
    assert_eq!(subs, ["rows", "s"].map(|sub| Some(sub.to_string())).into());

    let url = format!("http://{}/topics/v1/{GROUP}/quiet", leader.addr);
    assert_eq!(get_in_mode(&url, "local", &[]).await.status(), 200);
    for mode in ["near-linear-redirect", "linear-redirect", "linear-catchup"] {
        assert_eq!(get_in_mode(&url, mode, &[]).await.status(), 503, "{mode}");
    }
    leader.kill().await;
}

/// A follower that is behind holds a `linear-catchup` read until it has applied the leader's read
/// position, and then answers it.
#[tokio::test(flavor = "multi_thread")]
async fn a_linear_catchup_read_waits_for_a_follower_to_catch_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let (nodes, leader) = spawn_with_gated_follower(
        dir.path(),
        [19911, 19912, 19913],
        CheckpointPolicy::default(),
        &gate,
    )
    .await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);

    gate.store(true, Ordering::SeqCst);
    post_event(&leader.addr, "test.happened", "waits", b"new".to_vec(), &[])
        .await
        .expect("publish");
    let url = format!("http://{}/topics/v1/{GROUP}/waits?length=10", follower.addr);
    let read = tokio::spawn(async move {
        get_in_mode(
            &url,
            "linear-catchup",
            &[(bundle::ES_READ_CATCHUP_TIMEOUT, "PT30S")],
        )
        .await
    });
    // Time for the read to reach its wait. The follower cannot answer before the gate opens.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!read.is_finished(), "the read did not wait");
    gate.store(false, Ordering::SeqCst);

    let response = read.await.expect("the read task");
    assert_eq!(response.status(), 200);
    assert!(response.text().await.expect("body").contains("new"));
    for node in &nodes {
        node.kill().await;
    }
}

/// Subscribes `sub` to the events of `topic`, as a new consumer, in `mode`.
async fn subscribe_in_mode(
    socket: &mut common::Socket,
    sub: &str,
    topic: &str,
    mode: &str,
    headers: &[(&str, &str)],
) {
    let group = GROUP.to_string();
    let consumer = Uuid::now_v7().to_string();
    let mut meta = vec![
        ("es-meta-sub", sub),
        ("es-meta-kind", "events"),
        ("es-meta-consumer", consumer.as_str()),
        ("es-meta-group", group.as_str()),
        ("es-meta-topic", topic),
        (bundle::ES_READ_MODE, mode),
    ];
    meta.extend_from_slice(headers);
    common::subscribe(socket, &meta).await;
}

/// A subscribe that waits for its follower to catch up can be unsubscribed. It then delivers
/// nothing, and the one that still waits delivers once the follower has caught up.
#[tokio::test(flavor = "multi_thread")]
async fn a_pending_subscribe_can_be_unsubscribed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let (nodes, leader) = spawn_with_gated_follower(
        dir.path(),
        [19921, 19922, 19923],
        CheckpointPolicy::default(),
        &gate,
    )
    .await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);

    gate.store(true, Ordering::SeqCst);
    post_event(
        &leader.addr,
        "test.happened",
        "held",
        b"first".to_vec(),
        &[],
    )
    .await
    .expect("publish");
    let mut socket = common::connect(&follower.addr).await;
    let timeout = [(bundle::ES_READ_CATCHUP_TIMEOUT, "PT30S")];
    for sub in ["dropped", "kept"] {
        subscribe_in_mode(&mut socket, sub, "held", "linear-catchup", &timeout).await;
    }
    let mut headers = Headers::new();
    headers.push("es-meta-op", "unsubscribe");
    headers.push("es-meta-sub", "dropped");
    let mut unsubscribe = Vec::new();
    bundle::document::write_document(&mut unsubscribe, &Headers::new(), &headers, &[]);
    socket
        .send(tokio_tungstenite::tungstenite::Message::Binary(unsubscribe))
        .await
        .expect("send unsubscribe");

    // Neither has been served yet, so the `end` is the first document.
    let ended = common::receive(&mut socket).await;
    assert_eq!(common::op(&ended), "end", "{:?}", ended.headers);
    assert_eq!(ended.headers.get("es-meta-sub"), Some("dropped"));
    gate.store(false, Ordering::SeqCst);

    for expected in ["subscribed", "event", "caught-up"] {
        let document = common::receive(&mut socket).await;
        assert_eq!(common::op(&document), expected, "{:?}", document.headers);
        assert_eq!(document.headers.get("es-meta-sub"), Some("kept"));
    }
    post_event(
        &leader.addr,
        "test.happened",
        "held",
        b"second".to_vec(),
        &[],
    )
    .await
    .expect("publish");
    let live = common::receive(&mut socket).await;
    assert_eq!(live.headers.get("es-meta-sub"), Some("kept"));
    assert_eq!(&live.body[..], b"second");
    for node in &nodes {
        node.kill().await;
    }
}

/// An idle check on a follower that has fallen behind redirects a `near-linear-redirect`
/// subscription to the leader.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_check_on_a_follower_that_is_behind_redirects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = Arc::new(AtomicBool::new(false));
    let (nodes, leader) = spawn_with_gated_follower(
        dir.path(),
        [19981, 19982, 19983],
        CheckpointPolicy::default(),
        &gate,
    )
    .await;
    let (leader, follower) = (&nodes[leader], &nodes[2]);

    let mut socket = common::connect(&follower.addr).await;
    let idle = [(bundle::ES_READ_IDLE_CHECK, "PT1S")];
    subscribe_in_mode(&mut socket, "s", "quiet", "near-linear-redirect", &idle).await;
    for expected in ["subscribed", "caught-up"] {
        let document = common::receive(&mut socket).await;
        assert_eq!(common::op(&document), expected, "{:?}", document.headers);
    }

    // The follower does not get this entry, so it is behind at its next check.
    gate.store(true, Ordering::SeqCst);
    post_event(&leader.addr, "test.happened", "quiet", b"new".to_vec(), &[])
        .await
        .expect("publish");

    let redirect = common::receive(&mut socket).await;
    assert_eq!(common::op(&redirect), "redirect", "{:?}", redirect.headers);
    assert_eq!(redirect.headers.get("es-meta-sub"), Some("s"));
    let websocket = format!("http://{}/ws/v1", leader.addr);
    assert_eq!(redirect.headers.get("location"), Some(websocket.as_str()));
    for node in &nodes {
        node.kill().await;
    }
}

/// `GET /cluster/{group}/pending-scrub` answers for the member asked, and refuses a `length` or an
/// `after` that does not parse, and a parameter that it does not know. The table is empty here, so
/// this does not show that `length` and `after` select rows.
#[tokio::test(flavor = "multi_thread")]
async fn the_pending_scrub_route_answers_and_refuses_bad_queries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_single_member(19975, dir.path(), None).await;
    let url = format!("http://{}/cluster/{GROUP}/pending-scrub", node.addr);

    for query in ["", "?length=3&after=1:1"] {
        let report: serde_json::Value = reqwest::get(format!("{url}{query}"))
            .await
            .expect("http pending-scrub")
            .json()
            .await
            .expect("decode pending-scrub");
        assert_eq!(
            report,
            serde_json::json!({"total_rows": 0, "bytes_owed": 0, "rows": [], "next": null}),
            "{query}"
        );
    }
    for query in ["?length=-1", "?length=many", "?after=here", "?limit=5"] {
        let status = reqwest::get(format!("{url}{query}"))
            .await
            .expect("http pending-scrub")
            .status();
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{query}");
    }
    node.kill().await;
}
