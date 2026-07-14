pub mod cli;
pub mod routes;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use embedded_sdk::EventSorcererNode;
use openraft::BasicNode;

/// Makes `just run` self-sufficient: waits for every peer to become reachable, then
/// initializes the cluster with the full member set in one `initialize()` call — no manual
/// `/cluster/init` step needed. In single-member mode (`peers` empty) this bootstraps
/// immediately. Reused by both the `api` binary and the cluster integration tests.
pub fn spawn_bootstrap(
    node: Arc<EventSorcererNode>,
    self_id: uuid::Uuid,
    self_addr: String,
    peers: Vec<cli::PeerSpec>,
) {
    tokio::spawn(async move {
        let client = reqwest::Client::new();
        for peer in &peers {
            let mut attempts: u32 = 0;
            loop {
                let url = format!("http://{}/cluster/metrics", peer.addr);
                match client.get(&url).send().await {
                    Ok(resp) if resp.status().is_success() => break,
                    Ok(resp) => {
                        tracing::debug!(peer = %peer.addr, status = %resp.status(), attempts, "peer not ready yet");
                    }
                    Err(e) => {
                        tracing::debug!(peer = %peer.addr, error = %e, attempts, "peer unreachable, retrying");
                    }
                }
                attempts += 1;
                // Not a retry cap — bootstrap should keep waiting as long as it takes for a
                // slow peer to come up — just an escalating log level so a genuinely stuck
                // bootstrap (misconfigured `--rafts` address, peer that never starts) is
                // visible to an operator instead of retrying silently forever.
                if attempts.is_multiple_of(25) {
                    tracing::warn!(peer = %peer.addr, attempts, "still waiting for peer to become reachable");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        let mut members = BTreeMap::new();
        members.insert(self_id, BasicNode { addr: self_addr });
        for peer in &peers {
            members.insert(
                peer.id,
                BasicNode {
                    addr: peer.addr.clone(),
                },
            );
        }

        if let Err(e) = node.bootstrap(members).await {
            tracing::error!("cluster bootstrap failed: {e}");
        } else {
            tracing::info!("cluster bootstrap complete");
        }
    });
}
