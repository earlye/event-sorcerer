pub mod cli;
pub mod routes;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;

use event_sorcerer_sdk::storage::Storage;
use event_sorcerer_sdk::turso_core;
use event_sorcerer_sdk::types::Node;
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

/// The one field of a peer's `/cluster/metrics` body that bootstrap reads: openraft's
/// `RaftMetrics::id`, that peer's own member identity.
#[derive(serde::Deserialize)]
struct PeerMetrics {
    id: uuid::Uuid,
}

/// Makes `just run` self-sufficient: waits for every peer to become reachable, reads each
/// peer's id from its `/cluster/metrics`, then initializes the cluster with the full member set
/// in one `initialize()` call — no manual `/cluster/init` step needed. In single-member mode
/// (`peers` empty) this bootstraps immediately. Reused by both the `api` binary and the
/// cluster integration tests.
pub fn spawn_bootstrap(
    node: Arc<EventSorcererNode>,
    self_id: uuid::Uuid,
    self_base_url: url::Url,
    peers: Vec<cli::PeerSpec>,
) {
    tokio::spawn(async move {
        let self_node = match Node::new(self_base_url) {
            Ok(n) => n,
            Err(e) => {
                tracing::error!("invalid self RAFT base URL, cluster bootstrap aborted: {e}");
                return;
            }
        };
        let mut members = BTreeMap::from([(self_id, self_node)]);
        let client = reqwest::Client::new();
        for peer in &peers {
            let mut attempts: u32 = 0;
            // `/cluster/metrics` is an `api`-level admin route, mounted unprefixed alongside
            // the peer's RAFT routes on the same shared router (per this milestone's scope) —
            // same scheme/host/port as the peer's RAFT base URL, different path.
            let mut metrics_url = peer.base_url.clone();
            metrics_url.set_path("/cluster/metrics");
            let resp = loop {
                match client.get(metrics_url.clone()).send().await {
                    Ok(resp) if resp.status().is_success() => break resp,
                    Ok(resp) => {
                        tracing::debug!(peer = %peer.base_url, status = %resp.status(), attempts, "peer not ready yet");
                    }
                    Err(e) => {
                        tracing::debug!(peer = %peer.base_url, error = %e, attempts, "peer unreachable, retrying");
                    }
                }
                attempts += 1;
                // Not a retry cap — bootstrap should keep waiting as long as it takes for a
                // slow peer to come up — just an escalating log level so a genuinely stuck
                // bootstrap (misconfigured `--rafts` address, peer that never starts) is
                // visible to an operator instead of retrying silently forever.
                if attempts.is_multiple_of(25) {
                    tracing::warn!(peer = %peer.base_url, attempts, "still waiting for peer to become reachable");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            let id = match resp.json::<PeerMetrics>().await {
                Ok(metrics) => metrics.id,
                Err(e) => {
                    tracing::error!(peer = %peer.base_url, "peer metrics carry no member id, cluster bootstrap aborted: {e}");
                    return;
                }
            };
            let peer_node = match Node::new(peer.base_url.clone()) {
                Ok(n) => n,
                Err(e) => {
                    tracing::error!(peer = %peer.base_url, "invalid peer RAFT base URL, cluster bootstrap aborted: {e}");
                    return;
                }
            };
            // Two URLs that reach the same node (`localhost` and `127.0.0.1`, say) report the
            // same id, and the second insert would silently drop a member.
            if let Some(earlier) = members.insert(id, peer_node) {
                tracing::error!(peer = %peer.base_url, %id, earlier = %earlier.base_url(), "peer reports a member id that another URL already reported, cluster bootstrap aborted");
                return;
            }
            tracing::info!(peer = %peer.base_url, %id, "discovered peer");
        }

        if let Err(e) = node.bootstrap(members).await {
            tracing::error!("cluster bootstrap failed: {e}");
        } else {
            tracing::info!("cluster bootstrap complete");
        }
    });
}
