use std::sync::Arc;

use api::cli::Cli;
use api::routes;
use clap::Parser;
use event_sorcerer_sdk::bundle::validate::SubmissionLimits;
use event_sorcerer_sdk::evict::PurgeManager;
use event_sorcerer_sdk::ttl::TtlManager;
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

    api::cli::reject_renamed_env_vars(
        std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        }),
    )?;
    let args = Cli::parse();
    args.validate()?;

    // One node per group, each with its own storage, its own member id and its own eviction
    // loops. The loop settings and the part limit are the same for every group. When
    // `--max-bundle-bytes` is not given, each group's byte limit follows the heartbeat that its
    // node runs with. The transport's body ceiling is the largest of those limits.
    let mut nodes = Vec::new();
    let mut largest_bundle_bytes = None;
    let mut metrics = Vec::new();
    for group in &args.groups {
        let storage = api::platform_storage(&args.storage_root, group.id)?;
        let instance_id = api::member_id(&storage)?;
        tracing::info!(group = %group.id, %instance_id, "starting group with member id");
        let node = EventSorcererNode::new(NodeConfig {
            group_id: group.id,
            instance_id,
            base_url: args.self_node(group.id)?,
            storage,
            raft_timeouts: args.raft_timeouts(),
            checkpoints: args.checkpoint_policy(),
        })
        .await?;
        let max_bundle_bytes = args.group_bundle_limit(
            node.raft_timeouts().heartbeat_interval,
            &mut largest_bundle_bytes,
        );
        tracing::info!(group = %group.id, max_bundle_bytes, "bundle size limit");
        let node = Arc::new(node.with_limits(SubmissionLimits {
            max_encoded_bytes: Some(max_bundle_bytes),
            max_parts: args.max_bundle_parts,
        }));

        // Routine TTL eviction is log-anchored, so something has to propose the entries that
        // carry it (`docs/adr/0005-log-driven-ttl-eviction.md`). Every member runs this; only the
        // leader gets anywhere, and a follower's refusal is classified as routine rather than
        // logged as a fault. Without it a node stores `delete_after` and never acts on it.
        if !args.ttl_interval.is_zero() {
            let manager = TtlManager::new(node.clone()).with_max_events(args.ttl_chunk_events);
            tokio::spawn(manager.run(args.ttl_interval));
        } else {
            tracing::warn!(group = %group.id, "ttl eviction disabled; events will outlive their retention");
        }

        // Chain purges are recorded by `apply()`, but each chunk is a log entry that something
        // has to propose. Like the TTL loop, every member runs this, and only the leader's
        // proposals are accepted.
        if !args.evict_interval.is_zero() {
            let manager = PurgeManager::new(node.clone()).with_max_events(args.evict_chunk_events);
            tokio::spawn(manager.run(args.evict_interval));
        } else {
            tracing::warn!(
                group = %group.id,
                "chain purges disabled; events.evict_immediately requests will be accepted and \
                 recorded, but no chunks will be proposed while this member leads, and this \
                 member will not compact its log early to remove evicted events; the \
                 checkpoint policy still compacts it"
            );
        }
        // Opt-in metrics (`event-sorcerer-sdk-metrics`): every member samples itself, and runs
        // the projector for the group's `metrics.health` projection (one row per node) where
        // `--health-projector` says: by default only while it leads. A follower forwards its
        // writes to the leader. The projection needs the group's topic registry; without one
        // the projector logs a warning and writes nothing.
        // The handles stop both when dropped, so they are kept for the life of the process.
        if !args.metrics_interval.is_zero() {
            metrics.push(api::metrics::start(
                node.clone(),
                args.metrics_interval,
                args.metrics_ttl.0,
                args.health_projector,
            )?);
        } else {
            tracing::info!(group = %group.id, "metrics disabled");
        }

        nodes.push((node, group.peers.clone()));
    }

    let groups = routes::Groups::new(nodes.iter().map(|(node, _)| node.clone()));

    // Each group's bootstrap is independent: one that cannot reach its peers, or that refuses its
    // group, leaves the others running, so a failure is logged rather than ending the process.
    for (node, peers) in nodes {
        let Some(entry) = args.bootstrap_for(node.group_id) else {
            continue;
        };
        let group = node.group_id;
        let task = api::spawn_bootstrap(groups.clone(), node, peers, entry.bundle.clone());
        tokio::spawn(async move {
            match task.await {
                Ok(Ok(())) => {}
                // Unless bootstrap refused the group, its routes stay up, and a group that was
                // never created answers on them as if it had no leader yet. What to do depends on
                // whether the group was created, so the errors that know say so themselves; the
                // rest are storage or RAFT faults with no general remedy.
                Ok(Err(e)) => tracing::error!(
                    %group,
                    error = format!("{e:#}"),
                    "group bootstrap failed; its routes stay up unless it was refused"
                ),
                Err(e) => tracing::error!(%group, error = %e, "group bootstrap task panicked"),
            }
        });
    }

    let event_kinds = args.event_kind_allow_list();
    if let Some(allowed) = &event_kinds {
        tracing::info!(allowed_event_kinds = ?args.allowed_event_kinds, "publish routes: event-kind allow-list installed");
        if !args.metrics_interval.is_zero()
            && !allowed.allows(event_sorcerer_sdk_metrics::METRICS_SAMPLED)
        {
            tracing::warn!(
                "--allowed-event-kinds does not include metrics.sampled, so the leader refuses \
                 followers' metrics samples; their health then comes only from the leader's \
                 replication view, with no role or term"
            );
        }
        let health_kinds = [
            event_sorcerer_sdk::topic::PROJECTION_ENTRY_UPSERTED,
            event_sorcerer_sdk::topic::PROJECTION_ENTRY_DELETED,
            event_sorcerer_sdk::topic::TOPIC_CREATED,
        ];
        // The check runs on the leader's publish route, against the leader's own list, so this
        // node's list matters for the followers that post to it, whatever this node's own
        // `--health-projector` is.
        if !args.metrics_interval.is_zero() && !health_kinds.iter().all(|kind| allowed.allows(kind))
        {
            tracing::warn!(
                "--allowed-event-kinds does not include every kind that the health projector \
                 writes ({health_kinds:?}), so while this node leads it refuses the health \
                 writes of followers run with --health-projector on; they are dropped, and a \
                 projector on the leader still keeps the health rows"
            );
        }
    } else {
        tracing::warn!(
            "the publish routes accept every event kind, including the cluster-internal ones; narrow \
             --allowed-event-kinds if untrusted clients can write"
        );
    }
    let app = routes::router_with_query_language(
        groups,
        routes::DEFAULT_RAFT_PREFIX,
        largest_bundle_bytes,
        event_kinds,
        args.subscription_lag_limit,
        args.ws_until_grace,
        api::query::default_query_language(),
    );
    let listener = tokio::net::TcpListener::bind(&args.http_addr).await?;
    tracing::info!("listening on {}", args.http_addr);
    axum::serve(listener, app).await?;
    Ok(())
}
