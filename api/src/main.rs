use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use api::cli::Cli;
use api::routes;
use clap::Parser;
use event_sorcerer_sdk::bundle::validate::SubmissionLimits;
use event_sorcerer_sdk::ttl::TtlManager;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk::NodeConfig;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Default to `info` when `RUST_LOG` isn't set — without this, `EnvFilter::from_default_env()`
    // shows almost nothing, hiding openraft's own leader-election logging (`"do trigger
    // election"`, `"become leader"`, etc., all already emitted at `info!`/`debug!` internally)
    // from a plain `just run` that never manually exports `RUST_LOG`. `RUST_LOG=debug` still
    // opts into openraft's per-heartbeat debug logging on top of this.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Cli::parse();
    args.validate()?;

    let self_base_url = args.self_base_url()?;

    // `{storage_root}/group.db` for the one group this binary runs. Becomes
    // `{base}/{group-id}/group.db` when multi-group lands; see
    // `issues/issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`.
    let storage = api::platform_storage(&args.storage_root)?;
    let instance_id = api::member_id(&storage)?;
    tracing::info!(%instance_id, "starting with member id");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            instance_id,
            base_url: Node::new(self_base_url).map_err(|e| anyhow::anyhow!(e))?,
            storage,
        })
        .await?
        .with_limits(SubmissionLimits {
            max_encoded_bytes: args.max_bundle_bytes,
            max_parts: args.max_bundle_parts,
        })
        .with_governing_ttl(args.governing_ttl_millis),
    );

    // Routine TTL eviction is log-anchored, so something has to propose the entries that carry
    // it (`docs/adr/0005-log-driven-ttl-eviction.md`). Every member runs this; only the leader
    // gets anywhere, and a follower's refusal is classified as routine rather than logged as a
    // fault. Without it a node stores `delete_after` and never acts on it.
    if args.ttl_interval_secs > 0 {
        let manager = TtlManager::new(node.clone()).with_max_events(args.ttl_chunk_events);
        let interval = Duration::from_secs(args.ttl_interval_secs);
        tokio::spawn(manager.run(interval));
    } else {
        tracing::warn!("ttl eviction disabled; events will outlive their retention");
    }

    let bootstrap = args
        .bootstrap_leader
        .then(|| api::spawn_bootstrap(node.clone(), args.rafts.clone()));

    let app = routes::router(node, routes::DEFAULT_RAFT_PREFIX, args.max_bundle_bytes);
    let listener = tokio::net::TcpListener::bind(&args.http_addr).await?;
    tracing::info!("listening on {}", args.http_addr);
    // Serve until the server stops, but exit as soon as bootstrap fails: a node that cannot
    // form its cluster should not stay up looking healthy.
    let serve = async {
        axum::serve(listener, app)
            .await
            .map_err(anyhow::Error::from)
    };
    let bootstrap = async {
        match bootstrap {
            Some(handle) => handle.await.context("cluster bootstrap task panicked")?,
            None => Ok(()),
        }
    };
    tokio::try_join!(serve, bootstrap)?;
    Ok(())
}
