//! The async facade a binary (or an in-process test) embeds: constructs the openraft `Raft`
//! instance wired to turso_core-backed storage and the HTTP network layer, and exposes
//! higher-level, CLI-shaped operations (`submit`, `bootstrap`, `add_learner`, ...) on top of
//! it. `raft` itself is public rather than hidden behind pass-through wrappers: the peer-RPC
//! routes (`crate::routes::raft_router`) call `append_entries`/`vote`/`install_snapshot` on it
//! directly, matching openraft's own reference network layer — those three calls are pure
//! delegation with no added logic, so wrapping them here would only add indirection.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use openraft::error::InitializeError;
use openraft::error::RaftError;
use openraft::Config;
use openraft::Raft;
use openraft::RaftMetrics;

use crate::network::NetworkFactory;
use crate::storage::LogStore;
use crate::storage::StateMachineStore;
use crate::types::AppRequest;
use crate::types::AppResponse;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

pub struct EventSorcererNode {
    pub id: NodeId,
    pub base_url: url::Url,
    pub raft: Raft<TypeConfig>,
    state_machine: StateMachineStore,
}

impl EventSorcererNode {
    pub async fn new(id: NodeId, base_url: url::Url, storage_root: &Path) -> anyhow::Result<Self> {
        // Validated once, here, so every later use of `self.base_url` (`self_as_member`) can
        // rely on it already being a well-formed RAFT base URL instead of re-checking.
        Node::new(base_url.clone()).map_err(|e| anyhow::anyhow!(e))?;

        // Shortened from openraft's defaults so the dev/test cluster converges and re-elects
        // quickly; still generous enough to avoid flakiness on a loaded dev machine.
        let config = Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            ..Default::default()
        };
        let config = Arc::new(config.validate()?);

        let log_store = LogStore::open(storage_root)?;
        let state_machine = StateMachineStore::open(storage_root)?;
        let network = NetworkFactory::new();

        let raft = Raft::new(id, config, network, log_store, state_machine.clone()).await?;

        Ok(Self {
            id,
            base_url,
            raft,
            state_machine,
        })
    }

    pub async fn submit(&self, payload: Vec<u8>) -> anyhow::Result<AppResponse> {
        let resp = self.raft.client_write(AppRequest { payload }).await?;
        Ok(resp.data)
    }

    pub async fn read_applied(&self) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
        self.state_machine.read_applied().await
    }

    /// Initializes a pristine cluster with the given member set (which may be just this node,
    /// for single-member mode). Per openraft's own docs, `initialize()` "will work for
    /// single-node or multi-node cluster formation" and "should be called with all discovered
    /// nodes" directly — no separate add_learner/change_membership dance is needed for initial
    /// formation; those remain useful later for dynamically growing an already-running cluster.
    ///
    /// Only `InitializeError::NotAllowed` (this node is already initialized) is swallowed —
    /// that's the sole case openraft's own docs say is safe to ignore. `NotInMembers` (the
    /// given member set doesn't include this node — e.g. a typo'd `--instance` UUID) is a real
    /// configuration bug and is propagated, not silently treated as success.
    pub async fn bootstrap(&self, members: BTreeMap<NodeId, Node>) -> anyhow::Result<()> {
        match self.raft.initialize(members).await {
            Ok(()) => Ok(()),
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {
                tracing::info!("cluster already initialized, skipping");
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn self_as_member(&self) -> (NodeId, Node) {
        (
            self.id,
            Node::new(self.base_url.clone())
                .expect("self.base_url was already validated in EventSorcererNode::new"),
        )
    }

    pub async fn add_learner(&self, id: NodeId, base_url: url::Url) -> anyhow::Result<()> {
        let peer = Node::new(base_url).map_err(|e| anyhow::anyhow!(e))?;
        self.raft.add_learner(id, peer, true).await?;
        Ok(())
    }

    pub async fn change_membership(&self, members: BTreeSet<NodeId>) -> anyhow::Result<()> {
        self.raft.change_membership(members, false).await?;
        Ok(())
    }

    pub fn metrics(&self) -> RaftMetrics<NodeId, Node> {
        self.raft.metrics().borrow().clone()
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.raft.shutdown().await?;
        Ok(())
    }
}
