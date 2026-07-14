use std::sync::Arc;

use api::cli::Cli;
use api::routes;
use clap::Parser;
use embedded_sdk::EventSorcererNode;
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

    let node = Arc::new(
        EventSorcererNode::new(args.instance, args.http_addr.clone(), &args.storage_root).await?,
    );

    if args.bootstrap_leader {
        api::spawn_bootstrap(
            node.clone(),
            args.instance,
            args.http_addr.clone(),
            args.rafts.clone(),
        );
    }

    let app = routes::router(node);
    let listener = tokio::net::TcpListener::bind(&args.http_addr).await?;
    tracing::info!("listening on {}", args.http_addr);
    axum::serve(listener, app).await?;
    Ok(())
}
