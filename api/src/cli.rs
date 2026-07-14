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

    /// Peer list as `id@addr`, comma-separated. Empty means single-member mode.
    #[arg(long, value_delimiter = ',')]
    pub rafts: Vec<PeerSpec>,

    /// If set, this node drives cluster bootstrap once all `--rafts` peers (and itself) are
    /// reachable — no manual `/cluster/init` call needed. Exactly one node in a fresh cluster
    /// should set this (or the sole node, in single-member mode).
    #[arg(long, default_value_t = false)]
    pub bootstrap_leader: bool,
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
    pub addr: String,
}

impl FromStr for PeerSpec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (id, addr) = s
            .split_once('@')
            .ok_or_else(|| anyhow::anyhow!("expected `id@addr`, got `{s}`"))?;
        if addr.contains("://") {
            anyhow::bail!("expected `id@host:port` with no scheme, got `{s}`");
        }
        if addr.is_empty() || !addr.contains(':') {
            anyhow::bail!("expected `id@host:port`, got `{s}`");
        }
        Ok(Self {
            id: Uuid::parse_str(id)?,
            addr: addr.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::PeerSpec;

    #[test]
    fn parses_valid_id_at_addr() {
        let spec =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@127.0.0.1:9001").unwrap();
        assert_eq!(spec.id.to_string(), "019f5ee7-e086-7042-9404-484c9cb14449");
        assert_eq!(spec.addr, "127.0.0.1:9001");
    }

    #[test]
    fn rejects_missing_at_separator() {
        let err =
            PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449-127.0.0.1:9001").unwrap_err();
        assert!(err.to_string().contains("id@addr"));
    }

    #[test]
    fn rejects_invalid_uuid() {
        assert!(PeerSpec::from_str("not-a-uuid@127.0.0.1:9001").is_err());
    }

    #[test]
    fn rejects_addr_with_scheme() {
        let err = PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@http://127.0.0.1:9001")
            .unwrap_err();
        assert!(err.to_string().contains("scheme"));
    }

    #[test]
    fn rejects_addr_without_port() {
        let err = PeerSpec::from_str("019f5ee7-e086-7042-9404-484c9cb14449@127.0.0.1").unwrap_err();
        assert!(err.to_string().contains("host:port"));
    }
}
