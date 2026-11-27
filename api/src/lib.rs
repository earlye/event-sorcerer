pub mod cli;
pub mod routes;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;

use event_sorcerer_sdk::storage::recorded_instance_id;
use event_sorcerer_sdk::storage::Storage;
use event_sorcerer_sdk::turso_core;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;

/// The reference server's layout: `PlatformIO` at `{root}/group.db`, creating `root` if it is
/// missing. The SDK makes no directories and names no files, so this is where both happen.
/// Reused by both the `api` binary and the cluster integration tests.
pub fn platform_storage(root: &Path) -> anyhow::Result<Storage> {
    std::fs::create_dir_all(root)
        .with_context(|| format!("creating storage directory {}", root.display()))?;
    let name = root
        .join("group.db")
        .into_os_string()
        .into_string()
        .map_err(|path| anyhow::anyhow!("non-UTF8 storage path {path:?}"))?;
    let io: Arc<dyn turso_core::IO> = Arc::new(
        turso_core::PlatformIO::new().context("creating turso PlatformIO for group storage")?,
    );
    Ok(Storage::new(io, name))
}

/// The reference server's identity policy: the member id `storage` records, or a new one when
/// the storage is fresh. A wiped disk therefore comes back as a new member, never as the old one
/// with its vote forgotten.
pub fn member_id(storage: &Storage) -> anyhow::Result<NodeId> {
    Ok(recorded_instance_id(storage)?.unwrap_or_else(uuid::Uuid::now_v7))
}

/// The one field of a peer's `/cluster/metrics` body that bootstrap reads: openraft's
/// `RaftMetrics::id`, that peer's own member identity.
#[derive(serde::Deserialize)]
struct PeerMetrics {
    id: NodeId,
}

/// Makes `just run` self-sufficient: waits for every peer to become reachable, reads each
/// peer's id from its `/cluster/metrics`, then initializes the cluster with the full member set
/// in one `initialize()` call — no manual `/cluster/init` step needed. In single-member mode
/// (`peers` empty) this bootstraps immediately. Reused by both the `api` binary and the
/// cluster integration tests.
///
/// The task ends with an error when a peer's metrics carry no `id`, when two entries reach the
/// same member, or when `initialize()` fails. `main` exits on that error, so a misconfigured
/// `--rafts` stops the process instead of leaving it serving with no cluster.
pub fn spawn_bootstrap(
    node: Arc<EventSorcererNode>,
    peers: Vec<cli::PeerSpec>,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    tokio::spawn(async move {
        let (self_id, self_node) = node.self_as_member();
        let mut members = BTreeMap::from([(self_id, self_node)]);
        let client = reqwest::Client::new();
        for peer in &peers {
            let peer_url = peer.node.base_url();
            let mut attempts: u32 = 0;
            // `/cluster/metrics` is an `api`-level admin route, mounted unprefixed alongside
            // the peer's RAFT routes on the same shared router (per this milestone's scope) —
            // same scheme/host/port as the peer's RAFT base URL, different path.
            let mut metrics_url = peer_url.clone();
            metrics_url.set_path("/cluster/metrics");
            let id = loop {
                match client.get(metrics_url.clone()).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<PeerMetrics>().await {
                            Ok(metrics) => break metrics.id,
                            // The body arrived but has no member `id`: not an event-sorcerer
                            // api, or an incompatible one. Waiting will not change that.
                            Err(e) if e.is_decode() => anyhow::bail!(
                                "{metrics_url} answered, but its body has no member `id` field \
                                 (is `{peer_url}` an event-sorcerer api?): {e}"
                            ),
                            Err(e) => {
                                tracing::debug!(peer = %peer_url, error = %e, attempts, "reading peer metrics failed, retrying");
                            }
                        }
                    }
                    Ok(resp) => {
                        tracing::debug!(peer = %peer_url, status = %resp.status(), attempts, "peer not ready yet");
                    }
                    Err(e) => {
                        tracing::debug!(peer = %peer_url, error = %e, attempts, "peer unreachable, retrying");
                    }
                }
                attempts += 1;
                // Not a retry cap — bootstrap should keep waiting as long as it takes for a
                // slow peer to come up — just an escalating log level so a genuinely stuck
                // bootstrap (misconfigured `--rafts` address, peer that never starts) is
                // visible to an operator instead of retrying silently forever.
                if attempts.is_multiple_of(25) {
                    tracing::warn!(peer = %peer_url, attempts, "still waiting for peer to become reachable");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            // `Cli::validate` compares URLs exactly, so two spellings of one address
            // (`localhost` and `127.0.0.1`, or a trailing `/`) get this far. Both report the same
            // id, and inserting the second would silently drop a member.
            anyhow::ensure!(
                id != self_id,
                "--rafts entry {peer_url} is this instance: it reports this instance's own id \
                 {id}; remove it"
            );
            if let Some(earlier) = members.insert(id, peer.node.clone()) {
                anyhow::bail!(
                    "--rafts entries {} and {peer_url} reach the same member {id}; list each \
                     member once",
                    earlier.base_url()
                );
            }
            tracing::info!(peer = %peer_url, %id, "discovered peer");
        }

        node.bootstrap(members)
            .await
            .context("cluster bootstrap failed")?;
        tracing::info!("cluster bootstrap complete");
        Ok(())
    })
}
