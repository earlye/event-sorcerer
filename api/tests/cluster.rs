//! Automated proof of this milestone's success criteria (see the issue's Success criteria
//! section): a 3-member RAFT group converges and survives a leader kill, and single-member
//! mode commits immediately with no peers. Each node runs a real axum HTTP server so RAFT's
//! peer traffic (AppendEntries/Vote/InstallSnapshot) exercises the actual network layer, not
//! just in-process Rust calls. The single-member test additionally drives bootstrap/write/read
//! through real HTTP requests (not just in-process node method calls), and the 3-node test
//! does the same for one of its writes, so the actual JSON request/response handlers in
//! `api/src/routes/` get exercised end to end, not only the node methods they delegate to.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use embedded_sdk::EventSorcererNode;
use openraft::BasicNode;
use uuid::Uuid;

struct TestNode {
    id: Uuid,
    addr: String,
    node: Arc<EventSorcererNode>,
    server: tokio::task::JoinHandle<()>,
}

impl TestNode {
    /// Simulates a process kill: shuts down this node's own Raft core (so it stops sending
    /// heartbeats/AppendEntries to peers over its *outbound* client — the previous version of
    /// this test only aborted the HTTP *server* task, which left the "dead" leader still able
    /// to dial out and keep acting like a leader, so no election ever triggered) and aborts its
    /// HTTP server task (so peers can't reach it either).
    async fn kill(&self) {
        let _ = self.node.shutdown().await;
        self.server.abort();
    }
}

async fn spawn_node(port: u16, storage_root: &Path) -> TestNode {
    let id = Uuid::now_v7();
    let addr = format!("127.0.0.1:{port}");
    let node = Arc::new(
        EventSorcererNode::new(id, addr.clone(), storage_root)
            .await
            .expect("open node"),
    );
    let app = api::routes::router(node.clone());
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    // Give the listener a moment to actually start accepting before any peer dials it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    TestNode {
        id,
        addr,
        node,
        server,
    }
}

#[tokio::test]
async fn three_node_convergence_and_leader_failover() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = vec![
        spawn_node(19101, &dir.path().join("a")).await,
        spawn_node(19102, &dir.path().join("b")).await,
        spawn_node(19103, &dir.path().join("c")).await,
    ];

    let mut members = BTreeMap::new();
    for n in &nodes {
        members.insert(
            n.id,
            BasicNode {
                addr: n.addr.clone(),
            },
        );
    }
    nodes[0].node.bootstrap(members).await.expect("bootstrap");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if nodes[0].node.metrics().current_leader.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no leader elected within timeout");

    let leader_id = nodes[0].node.metrics().current_leader.expect("leader");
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
            .submit(b"should be rejected".to_vec())
            .await
            .is_err(),
        "a write to a non-leader node should be rejected, not silently accepted"
    );

    let resp = nodes[leader_idx]
        .node
        .submit(b"hello".to_vec())
        .await
        .expect("submit");
    assert!(resp.log_index > 0);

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
    assert_eq!(converged[0], vec![(resp.log_index, b"hello".to_vec())]);

    // Exercise the real HTTP `/client/write` handler too (not just the in-process node method
    // used above) — this is the one place a broken route path, JSON shape, or panicking
    // handler would otherwise ship completely untested.
    let http_client = reqwest::Client::new();
    let write_resp: serde_json::Value = http_client
        .post(format!("http://{}/client/write", nodes[leader_idx].addr))
        .json(&serde_json::json!({ "payload": [1, 2, 3] }))
        .send()
        .await
        .expect("http write")
        .json()
        .await
        .expect("decode write response");
    let http_write_log_index = write_resp["log_index"]
        .as_u64()
        .expect("log_index in response");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let read_resp: serde_json::Value = http_client
                .get(format!("http://{}/client/read", nodes[0].addr))
                .send()
                .await
                .expect("http read")
                .json()
                .await
                .expect("decode read response");
            if read_resp.as_array().map(|a| a.len()) == Some(2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("http-submitted write did not converge");

    let converged = read_all(&nodes).await;
    assert_eq!(converged[0][1], (http_write_log_index, vec![1u8, 2, 3]));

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
        .submit(b"after failover".to_vec())
        .await
        .expect("submit after failover");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let a = survivors[0].node.read_applied().await.unwrap();
            let b = survivors[1].node.read_applied().await.unwrap();
            if a == b && a.len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("survivors did not converge on the post-failover write");

    let final_applied = survivors[0].node.read_applied().await.unwrap();
    assert_eq!(
        final_applied[2],
        (post_failover_resp.log_index, b"after failover".to_vec())
    );
}

async fn read_all(nodes: &[TestNode]) -> Vec<Vec<(u64, Vec<u8>)>> {
    let mut out = Vec::with_capacity(nodes.len());
    for n in nodes {
        out.push(n.node.read_applied().await.expect("read_applied"));
    }
    out
}

#[tokio::test]
async fn single_member_mode_commits_immediately() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = spawn_node(19201, &dir.path().join("single")).await;
    let http_client = reqwest::Client::new();

    // Bootstrap via the real HTTP admin route (empty body = single-node cluster), not the
    // in-process `bootstrap()` method — this is the path an operator's `curl` would actually
    // take, and `POST /cluster/init` had no test coverage before this.
    let init_status = http_client
        .post(format!("http://{}/cluster/init", node.addr))
        .json(&Vec::<(Uuid, String)>::new())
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

    let write_resp: serde_json::Value = http_client
        .post(format!("http://{}/client/write", node.addr))
        .json(&serde_json::json!({ "payload": b"solo".to_vec() }))
        .send()
        .await
        .expect("http write")
        .json()
        .await
        .expect("decode write response");
    let log_index = write_resp["log_index"]
        .as_u64()
        .expect("log_index in response");

    let read_resp: serde_json::Value = http_client
        .get(format!("http://{}/client/read", node.addr))
        .send()
        .await
        .expect("http read")
        .json()
        .await
        .expect("decode read response");
    let applied = read_resp.as_array().expect("read response is an array");
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0][0].as_u64().unwrap(), log_index);
    let payload: Vec<u8> =
        serde_json::from_value(applied[0][1].clone()).expect("decode payload bytes");
    assert_eq!(payload, b"solo".to_vec());

    // Cross-check against the in-process view too, since that's what the rest of this
    // codebase (and the 3-node test) relies on for convergence assertions.
    let applied = node.node.read_applied().await.expect("read_applied");
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0], (log_index, b"solo".to_vec()));
}
