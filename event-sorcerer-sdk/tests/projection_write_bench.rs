//! Baseline throughput of projection writes on a three-member cluster, under
//! `consensus: required` and under `consensus: bypass`
//! (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`).
//!
//! Ignored, so that `just test` does not run it. Run it with `just bench`. Two
//! environment variables configure it:
//!
//! - `ES_BENCH_WRITERS`: concurrent writers per mode (default 16);
//! - `ES_BENCH_DURATION`: how long each mode runs, as an ISO 8601 duration (default `PT10S`).
//!
//! Each member serves `raft_router` on a local port and keeps its db on disk
//! through turso's `PlatformIO`, so a consensus write pays for the network hop
//! to the followers and for the log fsync. Writers call `submit` on the leader
//! in-process, so no client HTTP hop is measured. A bypassed write returns once
//! the leader has stored it; its pushes to the followers run afterwards and are
//! not part of its latency.
//!
//! The run prints warnings to stderr, so it shows when the leader drops a push
//! to a follower because `MAX_PUSHES_IN_FLIGHT` pushes are already waiting.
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
const DEFAULT_DURATION: Duration = Duration::from_secs(10);
const REQUIRED_TYPE: &str = "bench_required";
const BYPASS_TYPE: &str = "bench_bypass";

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name}={value:?} is not a valid value")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
    }
}

/// The ISO 8601 duration in the environment variable `name`, or `default` when it is not set.
fn env_duration_or(name: &str, default: Duration) -> Duration {
    match std::env::var(name) {
        Ok(value) => event_sorcerer_sdk::bundle::duration::parse(&value)
            .unwrap_or_else(|e| panic!("{name}={value:?} is not a valid duration: {e}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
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
        if let Err(e) = axum::serve(listener, app).await {
            eprintln!("member RAFT server exited: {e}");
        }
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
    let mut body = serde_json::json!({
        "name": name,
        "asProjection": true,
        "ttl": null,
        "tombstoneTtl": null,
    });
    if bypass {
        body["consensus"] = "bypass".into();
    }
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, topic::TOPIC_CREATED);
    headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, group.to_string());
    headers.push(bundle::ES_TTL, "null");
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
    /// The writes whose `submit` returned an error, such as a lost leader.
    failed: usize,
    /// The first error of each writer that had one.
    first_errors: Vec<String>,
}

/// The `p`th percentile of `sorted`, which must be sorted and non-empty, by
/// the nearest-rank method.
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Runs `writers` writers against `projection_type` on `leader` for `duration`.
///
/// Every writer owns its own entity, so a part that is not `Applied` means that
/// the benchmark itself is wrong, and the writer panics. An error from `submit`
/// is a cluster problem: it is counted, and the writer's first one is kept.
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
                let mut first_error = None;
                let mut source_index = 0;
                while Instant::now() < deadline {
                    source_index += 1;
                    let sent = Instant::now();
                    let result = leader
                        .submit(message(vec![upserted(projection_type, &id, source_index)]))
                        .await;
                    match result {
                        Ok(response) => {
                            let outcomes: Vec<_> =
                                response.parts.iter().map(|p| &p.outcome).collect();
                            assert!(
                                outcomes.iter().all(|o| matches!(o, Outcome::Applied)),
                                "{mode}: a write to the writer's own entity was not applied: \
                                 {outcomes:?}"
                            );
                            latencies.push(sent.elapsed());
                        }
                        Err(e) => {
                            failed += 1;
                            first_error.get_or_insert_with(|| format!("{e:#}"));
                        }
                    }
                }
                (latencies, failed, first_error)
            })
        })
        .collect();
    let mut latencies = Vec::new();
    let mut failed = 0;
    let mut first_errors = Vec::new();
    for task in tasks {
        let (mine, my_failed, my_first_error) = task.await.expect("writer task");
        latencies.extend(mine);
        failed += my_failed;
        first_errors.extend(my_first_error);
    }
    latencies.sort();
    assert!(
        !latencies.is_empty(),
        "{mode}: no write was applied; first errors: {first_errors:?}"
    );
    Run {
        mode,
        elapsed: started.elapsed(),
        latencies,
        failed,
        first_errors,
    }
}

fn millis(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark; run it with `just bench`"]
async fn projection_write_throughput_required_vs_bypass() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn")
        .with_writer(std::io::stderr)
        .try_init();
    let writers = env_or("ES_BENCH_WRITERS", DEFAULT_WRITERS);
    let duration = env_duration_or("ES_BENCH_DURATION", DEFAULT_DURATION);

    let dir = tempfile::tempdir().expect("tempdir");
    let group = GroupId::now_v7();
    let mut members = Vec::new();
    for n in 0..3 {
        let member_dir = dir.path().join(n.to_string());
        std::fs::create_dir_all(&member_dir).expect("member dir");
        members.push(spawn_member(group, &member_dir).await);
    }
    let leader = bootstrap(&members).await;
    let declarations = leader
        .submit(message(vec![
            declared(group, topic::REGISTRY_TYPE, false),
            declared(group, REQUIRED_TYPE, false),
            declared(group, BYPASS_TYPE, true),
        ]))
        .await
        .expect("declare the projection types");
    let outcomes: Vec<_> = declarations.parts.iter().map(|p| &p.outcome).collect();
    assert!(
        outcomes.iter().all(|o| matches!(o, Outcome::Applied)),
        "the projection types were not all declared: {outcomes:?}"
    );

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
    for run in &runs {
        for error in &run.first_errors {
            println!("{} failure: {error}", run.mode);
        }
    }
    println!();

    for member in &members {
        let _ = member.shutdown().await;
    }
}
