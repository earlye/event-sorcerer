//! Baseline throughput of projection writes on a three-member cluster, under
//! `consensus: required` and under `consensus: bypass`
//! (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`).
//!
//! Ignored, so that `just test` does not run it. Run it with `just bench`. Two
//! environment variables change its shape:
//!
//! - `ES_BENCH_WRITERS`: concurrent writers per mode (default 16);
//! - `ES_BENCH_SECS`: how long each mode runs, in seconds (default 10).
//!
//! Each member serves `raft_router` on a local port and keeps its db on disk
//! through turso's `PlatformIO`, so a consensus write pays for the network hop
//! to the followers and for the log fsync. Writers call `submit` on the leader
//! in-process, so no client HTTP hop is measured. A bypassed write returns once
//! the leader has stored it; its pushes to the followers run afterwards and are
//! not part of its latency.
//!
//! Each writer owns one entity and upserts it with a rising `es-source-index`,
//! so every write wins the ordering guard. A type's `consensus` cannot change
//! after `topic.created`, so the two modes write to two types that are declared
//! together.

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::Storage;
use event_sorcerer_sdk::topic;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::CheckpointPolicy;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk::NodeConfig;
use event_sorcerer_sdk::RaftTimeouts;

const DEFAULT_WRITERS: usize = 16;
const DEFAULT_SECS: u64 = 10;
const REQUIRED_TYPE: &str = "bench_required";
const BYPASS_TYPE: &str = "bench_bypass";

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name}={value:?} is not a valid value")),
        Err(_) => default,
    }
}

/// Opens a member whose db lives under `dir`, and serves its RAFT routes on a
/// local port.
async fn spawn_member(group: GroupId, dir: &std::path::Path) -> Arc<EventSorcererNode> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base_url = url::Url::parse(&format!(
        "http://{}",
        listener.local_addr().expect("local addr")
    ))
    .expect("valid URL");
    let io: Arc<dyn event_sorcerer_sdk::turso_core::IO> =
        Arc::new(event_sorcerer_sdk::turso_core::PlatformIO::new().expect("platform IO"));
    let name = dir
        .join("group.db")
        .into_os_string()
        .into_string()
        .expect("UTF-8 path");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: group,
            instance_id: NodeId::now_v7(),
            base_url: Node::new(base_url).expect("valid RAFT URL"),
            storage: Storage::new(io, name),
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: CheckpointPolicy::default(),
        })
        .await
        .expect("open member"),
    );
    let app = event_sorcerer_sdk::raft_router(node.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    node
}

/// Bootstraps `members` as one group and returns the leader they agree on.
async fn bootstrap(members: &[Arc<EventSorcererNode>]) -> Arc<EventSorcererNode> {
    members[0]
        .bootstrap(members.iter().map(|m| m.self_as_member()).collect())
        .await
        .expect("bootstrap");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let leader = members[0].metrics().current_leader;
            if let Some(found) = leader.and_then(|id| members.iter().find(|m| m.id == id)) {
                if members.iter().all(|m| m.metrics().current_leader == leader) {
                    break found.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the members never agreed on a leader")
}

fn message(parts: Vec<Part<'static>>) -> Vec<u8> {
    bundle::encode(&Bundle {
        headers: Headers::new(),
        parts,
    })
}

/// A `topic.created` part for projection type `name`.
fn declared(group: GroupId, name: &str, bypass: bool) -> Part<'static> {
    let mut body = serde_json::json!({ "name": name, "asProjection": true });
    if bypass {
        body["consensus"] = "bypass".into();
    }
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, topic::TOPIC_CREATED);
    headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, group.to_string());
    headers.push(bundle::CONTENT_TYPE, "application/json");
    Part::new(headers, body.to_string().into_bytes())
}

/// A `projection-entry.upserted` of entity `id` of `projection_type`.
fn upserted(projection_type: &str, id: &str, source_index: u64) -> Part<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, topic::PROJECTION_ENTRY_UPSERTED);
    headers.push(bundle::ES_ID, id.to_string());
    headers.push(bundle::ES_TOPIC, projection_type.to_string());
    headers.push(bundle::ES_SOURCE_INDEX, source_index.to_string());
    headers.push(bundle::CONTENT_TYPE, "text/plain");
    Part::new(headers, format!("write {source_index}").into_bytes())
}

/// What one mode measured.
struct Run {
    mode: &'static str,
    elapsed: Duration,
    /// The latency of each write whose part was applied.
    latencies: Vec<Duration>,
    failed: usize,
}

/// The `p`th percentile of sorted `values`, by the nearest-rank method.
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Runs `writers` writers against `projection_type` on `leader` for `duration`.
async fn drive(
    leader: &Arc<EventSorcererNode>,
    mode: &'static str,
    projection_type: &'static str,
    writers: usize,
    duration: Duration,
) -> Run {
    let started = Instant::now();
    let deadline = started + duration;
    let tasks: Vec<_> = (0..writers)
        .map(|_| {
            let leader = leader.clone();
            tokio::spawn(async move {
                let id = uuid::Uuid::now_v7().to_string();
                let mut latencies = Vec::new();
                let mut failed = 0;
                let mut source_index = 0;
                while Instant::now() < deadline {
                    source_index += 1;
                    let sent = Instant::now();
                    let result = leader
                        .submit(message(vec![upserted(projection_type, &id, source_index)]))
                        .await;
                    match result {
                        Ok(response)
                            if response
                                .parts
                                .iter()
                                .all(|p| matches!(p.outcome, Outcome::Applied)) =>
                        {
                            latencies.push(sent.elapsed())
                        }
                        _ => failed += 1,
                    }
                }
                (latencies, failed)
            })
        })
        .collect();
    let mut latencies = Vec::new();
    let mut failed = 0;
    for task in tasks {
        let (mine, my_failed) = task.await.expect("writer task");
        latencies.extend(mine);
        failed += my_failed;
    }
    latencies.sort();
    Run {
        mode,
        elapsed: started.elapsed(),
        latencies,
        failed,
    }
}

fn millis(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark; run it with `just bench`"]
async fn projection_write_throughput_required_vs_bypass() {
    let writers = env_or("ES_BENCH_WRITERS", DEFAULT_WRITERS);
    let duration = Duration::from_secs(env_or("ES_BENCH_SECS", DEFAULT_SECS));

    let dir = tempfile::tempdir().expect("tempdir");
    let group = GroupId::now_v7();
    let mut members = Vec::new();
    for n in 0..3 {
        let member_dir = dir.path().join(n.to_string());
        std::fs::create_dir_all(&member_dir).expect("member dir");
        members.push(spawn_member(group, &member_dir).await);
    }
    let leader = bootstrap(&members).await;
    leader
        .submit(message(vec![
            declared(group, topic::REGISTRY_TYPE, false),
            declared(group, REQUIRED_TYPE, false),
            declared(group, BYPASS_TYPE, true),
        ]))
        .await
        .expect("declare the projection types");

    let runs = [
        drive(&leader, "required", REQUIRED_TYPE, writers, duration).await,
        drive(&leader, "bypass", BYPASS_TYPE, writers, duration).await,
    ];

    println!();
    println!(
        "projection writes: 3 members, {writers} writers, {}s per mode",
        duration.as_secs()
    );
    println!(
        "{:<10} {:>10} {:>12} {:>10} {:>10} {:>8}",
        "mode", "writes", "writes/s", "p50 ms", "p99 ms", "failed"
    );
    for run in &runs {
        println!(
            "{:<10} {:>10} {:>12.1} {:>10.2} {:>10.2} {:>8}",
            run.mode,
            run.latencies.len(),
            run.latencies.len() as f64 / run.elapsed.as_secs_f64(),
            millis(percentile(&run.latencies, 50.0)),
            millis(percentile(&run.latencies, 99.0)),
            run.failed,
        );
    }
    println!();

    for member in &members {
        let _ = member.shutdown().await;
    }
}
