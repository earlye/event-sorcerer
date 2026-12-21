pub mod cli;
pub mod metrics;
pub mod query;
pub mod routes;

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::group_config;
use event_sorcerer_sdk::group_config::GROUP_CONFIGURED;
use event_sorcerer_sdk::group_config::GROUP_CREATED;
use event_sorcerer_sdk::storage::recorded_instance_id;
use event_sorcerer_sdk::storage::PosixFs;
use event_sorcerer_sdk::storage::Storage;
use event_sorcerer_sdk::topic;
use event_sorcerer_sdk::turso_core;
use event_sorcerer_sdk::types::AppResponse;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::Bootstrapped;
use event_sorcerer_sdk::EventSorcererNode;

use crate::routes::Groups;

/// The reference server's layout: `PlatformIO` at `{root}/{group}/group.db`, and the group's hot
/// bundle files in `{root}/{group}/bundles/`, creating both directories if they are missing. The
/// SDK makes no directories and names no files, so this is where both happen. Reused by both the
/// `api` binary and the cluster integration tests.
pub fn platform_storage(root: &Path, group: GroupId) -> anyhow::Result<Storage> {
    let dir = root.join(group.to_string());
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("creating storage directory {}", dir.display()))?;
    let bundles = dir.join("bundles");
    std::fs::create_dir_all(&bundles)
        .with_context(|| format!("creating bundle directory {}", bundles.display()))?;
    let name = dir
        .join("group.db")
        .into_os_string()
        .into_string()
        .map_err(|path| anyhow::anyhow!("non-UTF8 storage path {path:?}"))?;
    let io: Arc<dyn turso_core::IO> = Arc::new(
        turso_core::PlatformIO::new().context("creating turso PlatformIO for group storage")?,
    );
    Ok(Storage::new(io, name).with_bundle_fs(Arc::new(PosixFs::new(bundles))))
}

/// The reference server's identity policy: the member id `storage` records, or a new one when
/// the storage is fresh. A wiped disk therefore comes back with a new id, and never reopens the
/// old member's storage under the old one.
///
/// Peers still list the old id at this URL until an operator changes the membership, and keep
/// sending RAFT requests for it here. The SDK's RAFT router refuses those with 421, because each
/// request names the member it is addressed to (see `event_sorcerer_sdk::routes`), so the new
/// id never answers for the old one.
pub fn member_id(storage: &Storage) -> anyhow::Result<NodeId> {
    Ok(recorded_instance_id(storage)?.unwrap_or_else(NodeId::now_v7))
}

/// Decodes a group's bootstrap bundle, a complete `multipart/x-es-bundle` document, and checks
/// its content before the group is created:
///
/// - every `group.created` part must carry the group's own id as its `es-id`. That catches a
///   bootstrap file copied between deployments without its id edited, which would otherwise
///   write a permanently wrong claim into a fresh log that no later gate detects. `es-id` is the
///   sole carrier of the group id, so the check is a string compare against the id's canonical
///   form and needs no body codec
///   (`docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`);
/// - every `group.configured` part must pass the SDK's own Gate 2 check
///   (`group_config::check_configured`). Otherwise Gate 2 would reject it only after the group
///   was created, leaving the group without the configuration the file meant to record;
/// - every `topic.created` and `topic.changed` part must be on the group-topic and pass the
///   SDK's Gate 1 checks (`topic::gate_one_checks`). A rejected declaration of the topic
///   registry could not be repeated later, because only the group's first application entry
///   can declare it.
pub fn bootstrap_bundle(message: &[u8], group: GroupId) -> anyhow::Result<Bundle<'_>> {
    let bundle =
        bundle::decode(message).map_err(|e| anyhow::anyhow!("malformed bootstrap bundle: {e}"))?;
    let expected = group.to_string();
    for (index, part) in bundle.parts.iter().enumerate() {
        match part.headers.get(bundle::ES_EVENT_KIND) {
            Some(GROUP_CONFIGURED) => {
                group_config::check_configured(group, part)
                    .map_err(|e| anyhow::anyhow!("bootstrap bundle part {index}: {e}"))?;
            }
            Some(GROUP_CREATED) => {
                let id = part.headers.get(bundle::ES_ID);
                anyhow::ensure!(
                    id == Some(expected.as_str()),
                    "bootstrap bundle part {index} is {GROUP_CREATED} with {} {id:?}, but the \
                     group being created is {expected}; was the bundle copied from another \
                     deployment?",
                    bundle::ES_ID
                );
            }
            Some(kind @ (topic::TOPIC_CREATED | topic::TOPIC_CHANGED)) => {
                let topic = part.headers.get(bundle::ES_TOPIC);
                anyhow::ensure!(
                    topic == Some(expected.as_str()),
                    "bootstrap bundle part {index} is {kind} on {} {topic:?}, but it must be on \
                     the group-topic {expected}",
                    bundle::ES_TOPIC
                );
            }
            _ => {}
        }
    }
    if let Some(rejection) = topic::gate_one_checks(&bundle).into_iter().next() {
        anyhow::bail!("bootstrap bundle {rejection}");
    }
    Ok(bundle)
}

/// How long a newly created group may take to elect its first leader before its bootstrap bundle
/// is given up on.
const LEADER_WAIT: Duration = Duration::from_secs(30);

/// Submits a newly created group's bootstrap bundle, once the group has a leader.
///
/// The node that called `initialize()` starts the first election at once, and almost always wins
/// it, since it is the only member with a log entry. Until then a submission would be refused as
/// not-the-leader. If another member wins, the submission is refused anyway and the error says
/// so; the bundle can then be submitted through that member's write route.
pub async fn submit_bootstrap_bundle(
    node: &EventSorcererNode,
    bundle: Bundle<'_>,
) -> anyhow::Result<AppResponse> {
    node.raft
        .wait(Some(LEADER_WAIT))
        .metrics(
            |m| m.current_leader.is_some(),
            "the new group elects a leader",
        )
        .await
        .context("waiting for the new group to elect a leader")?;
    node.submit_bundle(bundle).await
}

/// What to tell an operator when a group was created but [`submit_bootstrap_bundle`] failed.
pub(crate) fn bundle_not_submitted(group: GroupId) -> String {
    format!(
        "group {group} was created, but its bootstrap bundle was not submitted; submit it to \
         POST /events/v1/{group}"
    )
}

/// The fields of a peer's `/cluster/{group}/metrics` body that bootstrap reads, from openraft's
/// `RaftMetrics`: that peer's own member id, and the two facts that say whether it holds any
/// state for the group.
#[derive(serde::Deserialize)]
pub(crate) struct PeerMetrics {
    pub(crate) id: NodeId,
    last_log_index: Option<u64>,
    vote: openraft::Vote<NodeId>,
}

impl PeerMetrics {
    /// Does the peer report the group as already initialized? True when it holds a log entry
    /// (`initialize()` writes the membership entry at index 0, and replication writes the rest)
    /// or has cast a vote. These are the two facts openraft's own `Raft::is_initialized` reads,
    /// so a peer counts as initialized exactly when its own `initialize()` would refuse.
    /// `current_leader` is not used: a running group has none during an election.
    fn reports_initialized(&self) -> bool {
        self.last_log_index.is_some() || self.vote != openraft::Vote::default()
    }
}

/// The URL of `/cluster/{group}/metrics` on the peer whose RAFT URL is `peer_url`: the same
/// scheme, host and port, with the path replaced.
pub(crate) fn peer_metrics_url(peer_url: &url::Url, group: GroupId) -> url::Url {
    let mut metrics_url = peer_url.clone();
    metrics_url.set_path(&format!("/cluster/{group}/metrics"));
    metrics_url
}

/// Why [`fetch_peer_metrics`] got no metrics.
pub(crate) enum PeerMetricsError {
    /// No answer, an error status, or a body that could not be read. Asking again may succeed.
    Unanswered(String),
    /// The body arrived but lacks the fields of [`PeerMetrics`]: not an event-sorcerer api, or an
    /// incompatible one. Asking again will not change that.
    Undecodable(serde_json::Error),
}

/// The text for [`PeerMetricsError::Undecodable`]: `metrics_url` answered, but not as the metrics
/// of an event-sorcerer api at `peer_url`.
pub(crate) fn undecodable_metrics(
    metrics_url: &url::Url,
    peer_url: &url::Url,
    e: &serde_json::Error,
) -> String {
    format!(
        "{metrics_url} answered, but its body has no member `id`, `last_log_index` or `vote` (is \
         `{peer_url}` an event-sorcerer api?): {e}"
    )
}

/// One `GET` of `metrics_url`, decoded as [`PeerMetrics`].
pub(crate) async fn fetch_peer_metrics(
    client: &reqwest::Client,
    metrics_url: &url::Url,
) -> Result<PeerMetrics, PeerMetricsError> {
    // reqwest reports a failed body read and a failed JSON decode as the same error kind
    // (`reqwest@0.12.28:src/async_impl/response.rs:272,296`), so the body is read and decoded
    // separately: a caller can retry the first, and not the second.
    match client.get(metrics_url.clone()).send().await {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(body) => serde_json::from_slice(&body).map_err(PeerMetricsError::Undecodable),
            Err(e) => Err(PeerMetricsError::Unanswered(format!(
                "reading the metrics body failed: {}",
                with_causes(&e)
            ))),
        },
        Ok(resp) => {
            // The body says why, for example that the node refuses the group.
            let status = resp.status();
            Err(PeerMetricsError::Unanswered(match resp.text().await {
                Ok(body) => {
                    let body: String = body.trim().chars().take(500).collect();
                    if body.is_empty() {
                        format!("metrics answered {status}")
                    } else {
                        format!("metrics answered {status}: {body}")
                    }
                }
                Err(e) => format!(
                    "metrics answered {status}, and reading its body failed: {}",
                    with_causes(&e)
                ),
            }))
        }
        Err(e) if e.is_timeout() => Err(PeerMetricsError::Unanswered(format!(
            "timed out: {}",
            with_causes(&e)
        ))),
        Err(e) => Err(PeerMetricsError::Unanswered(format!(
            "unreachable: {}",
            with_causes(&e)
        ))),
    }
}

/// `e` followed by each of its causes. `reqwest::Error`'s own text names only the kind of
/// failure and the URL, so a refused connection, a failed DNS lookup and a timeout read the same
/// without them.
pub(crate) fn with_causes(e: &reqwest::Error) -> String {
    let mut text = e.to_string();
    let mut source = std::error::Error::source(e);
    while let Some(cause) = source {
        text.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    text
}

/// Makes `just run` self-sufficient for one `--bootstrap-group`: creates `node`'s group with
/// this node and every peer in `peers` as members, in one `initialize()` call, then submits the
/// group's bootstrap bundle from `bundle`. In single-member mode (`peers` empty) this creates
/// the group immediately. Reused by both the `api` binary and the cluster integration tests.
///
/// The group is created only when both hold
/// (`docs/adr/0007-group-creation-requires-peer-agreement.md`):
///
/// - every peer answers its `/cluster/{group}/metrics`. The task waits for that as long as it
///   takes, with an escalating log, rather than give up on a slow peer;
/// - no peer reports the group as already initialized (see `PeerMetrics::reports_initialized`).
///
/// A node that already holds state for the group does nothing and does not wait for its peers:
/// that is an ordinary restart. A node that holds no state while a peer reports the group
/// initialized has lost its storage, or never had it. Creating the group there would fork it.
/// The node also came back under a new member id (see [`member_id`]) that is not in the group's
/// membership, so it receives nothing until an operator adds it. The task therefore marks the
/// group refused in `groups`, which stops every route for it, and ends with an error. The node's
/// other groups are unaffected.
///
/// The bundle file is read and checked (see [`bootstrap_bundle`]) only once the group is about to
/// be created, so a restart does not need the file, and a file that fails those checks stops
/// creation. It is submitted only when `initialize()` actually created the group. A part that is
/// still rejected when the bundle is applied is reported as an error, because the group then
/// exists without some or all of what the bundle meant to record.
///
/// The task also ends with an error when a peer's metrics lack the fields above, when an entry
/// reaches this instance itself or two entries reach the same member, or when `initialize()` or
/// the submission fails. Each group's task is independent, so `main` logs the error and keeps
/// serving.
pub fn spawn_bootstrap(
    groups: Groups,
    node: Arc<EventSorcererNode>,
    peers: Vec<Node>,
    bundle: Option<PathBuf>,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    tokio::spawn(async move {
        let group = node.group_id;
        if node.is_initialized().await? {
            tracing::info!(%group, "this node already holds state for the group; nothing to bootstrap");
            return Ok(());
        }

        let (self_id, self_node) = node.self_as_member();
        let self_url = self_node.base_url().clone();
        let mut members = BTreeMap::from([(self_id, self_node)]);
        let mut initialized = Vec::new();
        let client = reqwest::Client::new();
        for peer in &peers {
            let peer_url = peer.base_url();
            let metrics_url = peer_metrics_url(peer_url, group);
            let mut attempts: u32 = 0;
            let metrics = loop {
                let failure = match fetch_peer_metrics(&client, &metrics_url).await {
                    Ok(metrics) => break metrics,
                    // Waiting will not change a body that lacks the fields bootstrap reads.
                    Err(PeerMetricsError::Undecodable(e)) => {
                        anyhow::bail!("{}", undecodable_metrics(&metrics_url, peer_url, &e))
                    }
                    Err(PeerMetricsError::Unanswered(failure)) => failure,
                };
                tracing::debug!(%group, peer = %peer_url, %failure, attempts, "peer not ready, retrying");
                attempts += 1;
                // Not a retry cap — bootstrap should keep waiting as long as it takes for a
                // slow peer to come up — just an escalating log level so a genuinely stuck
                // bootstrap (misconfigured `--group` address, peer that never starts) is
                // visible to an operator instead of retrying silently forever.
                if attempts.is_multiple_of(25) {
                    tracing::warn!(%group, peer = %peer_url, attempts, last_failure = %failure, "still waiting for peer");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            let id = metrics.id;
            // `Cli::validate` compares URLs exactly, so two spellings of one address
            // (`localhost` and `127.0.0.1`, or a trailing `/`) get this far. Both report the same
            // id, and inserting the second would silently replace the first, leaving fewer
            // members than `--group` lists.
            anyhow::ensure!(
                id != self_id,
                "--group {group} entry {peer_url} is this instance: it reports this instance's \
                 own id {id}; remove it"
            );
            if let Some(earlier) = members.insert(id, peer.clone()) {
                anyhow::bail!(
                    "--group {group} entries {} and {peer_url} reach the same member {id}; list \
                     each member once",
                    earlier.base_url()
                );
            }
            if metrics.reports_initialized() {
                initialized.push(peer_url.to_string());
            }
            tracing::info!(%group, peer = %peer_url, %id, "discovered peer");
        }

        if !initialized.is_empty() {
            let reason = format!(
                "this node holds no state for group {group}, but {} already report it \
                 initialized, so creating it here would fork the group. To rejoin this node: \
                 restart it without --bootstrap-group {group}; then, on the group's leader, \
                 remove this member's old id with /cluster/{group}/remove-voters, add \
                 this node with /cluster/{group}/add-learner under its new id {self_id} and \
                 its RAFT URL for this group, {self_url}, then make it a voter with \
                 /cluster/{group}/promote-learners",
                initialized.join(", "),
            );
            tracing::error!(%group, %reason, "refusing to serve group");
            groups.refuse(group, reason.clone());
            anyhow::bail!(reason);
        }

        // The bundle borrows the bytes it decodes from, so the read and the check cannot share
        // one context; each gives the same remedy.
        let document = match &bundle {
            Some(path) => Some(tokio::fs::read(path).await.with_context(|| {
                format!(
                    "group {group} was not created: reading bootstrap bundle {} failed; fix the \
                     path and restart this node",
                    path.display()
                )
            })?),
            None => None,
        };
        let bootstrap = document
            .as_deref()
            .map(|document| bootstrap_bundle(document, group))
            .transpose()
            .with_context(|| {
                format!("group {group} was not created; fix the bundle and restart this node")
            })?;

        let members_len = members.len();
        let created = node
            .bootstrap(members)
            .await
            .with_context(|| format!("bootstrap of group {group} failed"))?;
        if created == Bootstrapped::AlreadyInitialized {
            tracing::info!(%group, "group was initialized meanwhile; nothing to bootstrap");
            return Ok(());
        }
        tracing::info!(%group, members = members_len, "group created");

        if let Some(bootstrap) = bootstrap {
            let response = submit_bootstrap_bundle(&node, bootstrap)
                .await
                .with_context(|| bundle_not_submitted(group))?;
            let rejected: Vec<String> = response
                .parts
                .iter()
                .filter_map(|part| match &part.outcome {
                    Outcome::Rejected(reason) => Some(format!("part {}: {reason}", part.part)),
                    _ => None,
                })
                .collect();
            anyhow::ensure!(
                rejected.is_empty(),
                "group {group} was created, but its bootstrap bundle was rejected ({}); fix it \
                 and submit it to POST /events/v1/{group}",
                rejected.join("; ")
            );
            tracing::info!(%group, index = response.index, "bootstrap bundle submitted");
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_metrics(last_log_index: Option<u64>, vote: openraft::Vote<NodeId>) -> PeerMetrics {
        serde_json::from_value(serde_json::json!({
            "id": NodeId::now_v7(),
            "last_log_index": last_log_index,
            "vote": vote,
        }))
        .expect("decodes")
    }

    /// Either fact alone counts: a peer that has voted but holds no log entry has still taken
    /// part in the group, and its own `initialize()` would refuse.
    #[test]
    fn a_peer_with_a_log_entry_or_a_vote_reports_the_group_initialized() {
        let voted = openraft::Vote::new(1, NodeId::now_v7());

        assert!(!peer_metrics(None, openraft::Vote::default()).reports_initialized());
        assert!(peer_metrics(Some(0), openraft::Vote::default()).reports_initialized());
        assert!(peer_metrics(None, voted).reports_initialized());
    }

    /// The bootstrap bundles that `dev-single` and `dev-cluster` pass to `--bootstrap-group`
    /// create their groups and declare the registry, and pass the bootstrap checks and Gate 1.
    #[test]
    fn the_dev_bootstrap_bundles_declare_the_registry() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        for (dir, group) in [
            ("dev-single", "9fc85f07-da03-4cc5-bbf3-e045043a1d0c"),
            ("dev-cluster", "2ed425bb-1165-4059-8188-37560e9bc427"),
        ] {
            let path = root.join(dir).join("bootstrap.bundle");
            let message = std::fs::read(&path).expect("read the bundle file");
            let group: GroupId = group.parse().expect("group id");
            let bundle = bootstrap_bundle(&message, group).expect(dir);
            event_sorcerer_sdk::bundle::validate::gate_one(&bundle, &Default::default(), &[])
                .expect(dir);
            let kinds: Vec<_> = bundle
                .parts
                .iter()
                .map(|part| part.headers.get(bundle::ES_EVENT_KIND))
                .collect();
            assert_eq!(
                kinds,
                [Some(GROUP_CREATED), Some(topic::TOPIC_CREATED)],
                "{dir}"
            );
            assert_eq!(
                topic::TopicCreatedBody::decode(&bundle.parts[1].body).map(|b| b.name),
                Ok(topic::REGISTRY_TYPE.to_string()),
                "{dir}"
            );
        }
    }

    /// A bootstrap bundle may declare the registry anywhere in it, since the whole bundle is the
    /// group's first entry, but a topic event off the group-topic is refused before the group is
    /// created.
    #[test]
    fn a_bootstrap_bundle_must_declare_the_registry_on_the_group_topic() {
        let group = GroupId::now_v7();
        let part = |kind: &'static str, id: String, topic: String, body: &str| {
            let mut headers = bundle::Headers::new();
            headers.push(bundle::ES_EVENT_KIND, kind);
            headers.push(bundle::ES_ID, id);
            headers.push(bundle::ES_TOPIC, topic);
            bundle::Part::new(headers, body.as_bytes().to_vec())
        };
        let created = || part(GROUP_CREATED, group.to_string(), group.to_string(), "{}");
        let registry = |topic: String| {
            part(
                topic::TOPIC_CREATED,
                GroupId::now_v7().to_string(),
                topic,
                r#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
            )
        };

        for parts in [
            vec![created(), registry(group.to_string())],
            vec![registry(group.to_string()), created()],
            vec![registry(group.to_string())],
        ] {
            let message = bundle::encode(&Bundle::new(bundle::Headers::new(), parts));
            bootstrap_bundle(&message, group).expect("accepted");
        }

        let message = bundle::encode(&Bundle::new(
            bundle::Headers::new(),
            vec![created(), registry("elsewhere".to_string())],
        ));
        let err = bootstrap_bundle(&message, group).expect_err("refused");
        assert!(err.to_string().contains(topic::TOPIC_CREATED), "{err}");
    }
}
