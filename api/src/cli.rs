use std::path::PathBuf;
use std::str::FromStr;

use clap::Parser;
use uuid::Uuid;

/// Matches `vision.md`'s `instance={uuidv7} rafts={peer},{peer},{peer}` CLI shape.
#[derive(Parser, Debug)]
pub struct Cli {
    /// This instance's own identity — also the openraft NodeId, per the issue's resolution
    /// that the two are the same UUID, not separate identifiers.
    #[arg(long)]
    pub instance: Uuid,

    /// Caller-supplied storage root — never discovered internally, per `vision.md`'s Data
    /// storage model section.
    #[arg(long)]
    pub storage_root: PathBuf,

    /// This instance's own HTTP address, e.g. `127.0.0.1:9001`.
    #[arg(long)]
    pub http_addr: String,

    /// Peer list as `id@raft-base-url`, comma-separated. Empty means single-member mode.
    /// `raft-base-url` is that peer's own full RAFT peer-RPC URL (whatever prefix that peer's
    /// operator mounted it at — not necessarily the same prefix as this instance's own).
    #[arg(long, value_delimiter = ',')]
    pub rafts: Vec<PeerSpec>,

    /// If set, this node drives cluster bootstrap once all `--rafts` peers (and itself) are
    /// reachable — no manual `/cluster/init` call needed. Exactly one node in a fresh cluster
    /// should set this (or the sole node, in single-member mode).
    #[arg(long, default_value_t = false)]
    pub bootstrap_leader: bool,

    /// Largest bundle this node will admit, in bytes. Unset means no limit — including at the
    /// transport, whose own body ceiling is set from this same value (see `routes::router`), so
    /// a bundle is never refused by a limit the operator did not choose.
    ///
    /// A practical ceiling sits well below any value worth setting here: past roughly half a
    /// megabyte, replicating one entry outlasts this build's election window and the write
    /// churns leadership or stalls. See
    /// `issues/issue-01a093bf-...-large-entry-replication-instability.md`.
    ///
    /// event-sorcerer ships no limit of its own: a bundle is bounded by what one RAFT entry and
    /// one `apply()` pass can carry, which is a deployment property. Enforced at Gate 1 only, so
    /// it needs no agreement between members — a limit consulted at apply time could have two
    /// replicas disagree about an entry that is already committed. The ordinary consequence is
    /// that the effective limit changes with leadership, exactly as a rate limit would.
    #[arg(long)]
    pub max_bundle_bytes: Option<usize>,

    /// Most events one bundle may carry. Unset means no limit. Same Gate 1 scoping as
    /// `--max-bundle-bytes`.
    #[arg(long)]
    pub max_bundle_parts: Option<usize>,
}

impl Cli {
    /// Cross-field validation `clap` can't express on its own: no two `--rafts` entries may
    /// share an id, and no peer id may equal `--instance` — either would silently collide as
    /// duplicate keys in the `BTreeMap<NodeId, Node>` built for cluster bootstrap, dropping a
    /// member the operator intended to include with no error anywhere.
    pub fn validate(&self) -> anyhow::Result<()> {
        let mut seen = std::collections::HashSet::new();
        seen.insert(self.instance);
        for peer in &self.rafts {
            if !seen.insert(peer.id) {
                anyhow::bail!(
                    "duplicate peer id in --rafts (or a peer id matching --instance): {}",
                    peer.id
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct PeerSpec {
    pub id: Uuid,
    pub base_url: url::Url,
}

impl FromStr for PeerSpec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (id, base_url) = s
            .split_once('@')
            .ok_or_else(|| anyhow::anyhow!("expected `id@raft-base-url`, got `{s}`"))?;
        let base_url = url::Url::parse(base_url).map_err(|e| {
            anyhow::anyhow!("expected `id@raft-base-url` (a full URL), got `{s}`: {e}")
        })?;
        let node = event_sorcerer_sdk::types::Node::new(base_url)
            .map_err(|e| anyhow::anyhow!("invalid `--rafts` entry `{s}`: {e}"))?;
        Ok(Self {
            id: Uuid::parse_str(id)?,
            base_url: node.into_base_url(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::PeerSpec;

    #[test]
    fn parses_valid_id_at_url() {
        let spec =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@http://127.0.0.1:9001/raft")
                .unwrap();
        assert_eq!(spec.id.to_string(), "019f5ee7-e086-7042-9404-484c9cb14449");
        assert_eq!(spec.base_url.as_str(), "http://127.0.0.1:9001/raft");
    }

    #[test]
    fn rejects_missing_at_separator() {
        let err =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449-http://127.0.0.1:9001/raft")
                .unwrap_err();
        assert!(err.to_string().contains("id@raft-base-url"));
    }

    #[test]
    fn rejects_invalid_uuid() {
        assert!(PeerSpec::from_str("not-a-uuid@http://127.0.0.1:9001/raft").is_err());
    }

    #[test]
    fn rejects_addr_without_scheme() {
        let err =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@127.0.0.1:9001").unwrap_err();
        assert!(err.to_string().contains("a full URL"));
    }

    #[test]
    fn rejects_non_http_scheme() {
        let err = PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@ftp://127.0.0.1:9001")
            .unwrap_err();
        assert!(err.to_string().contains("http(s)"));
    }

    #[test]
    fn rejects_url_with_query() {
        let err = PeerSpec::from_str(
            "019f5ee7-e086-7042-9404-484c9cb14449@http://127.0.0.1:9001/raft?x=1",
        )
        .unwrap_err();
        assert!(err.to_string().contains("query"));
    }

    #[test]
    fn rejects_url_with_fragment() {
        let err =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@http://127.0.0.1:9001/raft#x")
                .unwrap_err();
        assert!(err.to_string().contains("fragment"));
    }
}
