mod cli;
mod tokens;

use std::sync::Arc;

use anyhow::Context as _;
use clap::Parser;
use es_admin_sdk::AdminUi;
use es_admin_sdk::Upstream;
use tracing_subscriber::EnvFilter;

use crate::cli::Cli;
use crate::tokens::YamlTokens;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Cli::parse();
    let prefix = args.mount_prefix()?;
    let resolver = YamlTokens::load(args.tokens_file.clone())?;
    Upstream::check_url(&args.instance_url).context("checking --instance-url")?;
    let upstream = Upstream::connect(args.instance_url.clone());
    let admin = AdminUi::new(upstream.clone(), Arc::new(resolver))
        .mount(es_admin_sdk::events::view(&upstream))
        .into_router();
    let app = match prefix {
        Some(prefix) => axum::Router::new().nest_service(prefix, admin),
        None => admin,
    };

    let listener = tokio::net::TcpListener::bind(&args.http_addr)
        .await
        .with_context(|| format!("binding the admin UI to {}", args.http_addr))?;
    tracing::info!(
        "serving the admin UI at http://{}{}/",
        args.http_addr,
        prefix.unwrap_or("")
    );
    axum::serve(listener, app).await?;
    Ok(())
}
