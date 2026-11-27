use std::path::PathBuf;
use std::str::FromStr;

use clap::Parser;
use event_sorcerer_sdk::bundle::validate::MAX_TTL_MILLIS;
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

    /// The group's governing TTL ceiling, in milliseconds. Unset means unlimited.
    ///
    /// Unlike the two limits above this is *not* purely leader-local in its effect: it is
    /// stamped into every bundle this node proposes and clamps each event's retention at apply
    /// time, `effective = min(requested, governing)`. Stamped rather than consulted per-member
    /// because members reading their own configuration would compute different retentions for
    /// the same event and diverge. Until group configuration is itself replicated state, the
    /// ceiling in force is whichever leader accepted the bundle, so every member of a group
    /// should be given the same value.
    ///
    /// "Unlimited" is a deliberate choice rather than an accident of leaving it unset — a
    /// ceiling that could not be unlimited would forbid never-evict events outright.
    ///
    /// Bounded at startup rather than silently clamped later, and bounded to the same ceiling
    /// a per-event `es-ttl` gets so the two agree. `with_governing_ttl` clamps as well, since a
    /// value above `i64::MAX` cannot survive the round trip through the stamped header and
    /// would reject every write in the group — but an operator who typed the wrong number
    /// should hear about it here, not discover it in per-part verdicts.
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=MAX_TTL_MILLIS as u64))]
    pub governing_ttl_millis: Option<u64>,

    /// How often this node runs a TTL eviction pass, in seconds. Zero disables it.
    ///
    /// Every member may run the loop; only the leader gets anywhere, since proposing a chunk is
    /// an ordinary write. A follower's pass is refused with `ForwardToLeader` and stays quiet.
    #[arg(long, default_value_t = 30)]
    pub ttl_interval_secs: u64,

    /// Rows one eviction chunk may remove. Larger trades a longer applier stall for fewer log
    /// entries; the value is reasoned about but unmeasured.
    ///
    /// Bounded here as well as clamped at apply time, because the apply-time clamp is a safety
    /// floor and ceiling rather than a correction: `0` would clamp *up* to 1 and quietly reduce
    /// this node to a row or two per pass, which reads as harmless and is not.
    #[arg(
        long,
        default_value_t = event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS,
        value_parser = clap::value_parser!(u64).range(1..=event_sorcerer_sdk::ttl::MAX_MAX_EVENTS),
    )]
    pub ttl_chunk_events: u64,

    /// How often this node checks for ongoing chain purges (`events.evict_immediately`) and
    /// proposes chunks for them, in seconds. Zero disables it.
    ///
    /// Shorter than the TTL interval by default, because a purge is a response to a leak and
    /// an idle pass costs one indexed read. As with TTL, only the leader's pass proposes anything.
    #[arg(long, default_value_t = 1)]
    pub evict_interval_secs: u64,

    /// Events one chain-purge chunk may delete. Bounded like `--ttl-chunk-events`, for the same
    /// reasons.
    #[arg(
        long,
        default_value_t = event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS,
        value_parser = clap::value_parser!(u64).range(1..=event_sorcerer_sdk::ttl::MAX_MAX_EVENTS),
    )]
    pub evict_chunk_events: u64,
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

    use super::Cli;
    use super::PeerSpec;
    use clap::Parser;

    /// Base arguments every parse test needs, so each test states only what it is about.
    fn base() -> Vec<&'static str> {
        vec![
            "api",
            "--instance",
            "019f5ee7-e086-7042-9404-484c9cb14449",
            "--storage-root",
            "/tmp/es-cli-test",
            "--http-addr",
            "127.0.0.1:9001",
        ]
    }

    /// A `value_parser` range whose `default_value_t` falls outside it panics when the command
    /// is built, not when the flag is used — so a mistake there takes the binary down at
    /// startup for everyone, including operators who never pass the flag. Nothing else in the
    /// suite builds the parser.
    #[test]
    fn defaults_are_inside_their_own_ranges() {
        let cli = Cli::try_parse_from(base()).expect("the defaults must parse");
        assert_eq!(
            cli.ttl_chunk_events,
            event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS
        );
        assert_eq!(cli.ttl_interval_secs, 30);
        assert_eq!(cli.governing_ttl_millis, None);
        assert_eq!(cli.evict_interval_secs, 1);
        assert_eq!(
            cli.evict_chunk_events,
            event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS
        );
    }

    /// The bound exists so an operator hears about a bad ceiling before any traffic, rather
    /// than discovering it as `"outcome": "rejected"` on every write in the group.
    #[test]
    fn a_governing_ttl_above_the_stampable_ceiling_is_refused_at_startup() {
        let mut args = base();
        args.extend(["--governing-ttl-millis", "18446744073709551615"]);

        let err = Cli::try_parse_from(args).expect_err("should be refused");

        assert!(err.to_string().contains("is not in"), "{err}");
    }

    /// Zero would clamp *up* to one at apply time and quietly reduce this node to a row per
    /// pass, which the flag's own help text would make sound harmless.
    #[test]
    fn a_zero_chunk_size_is_refused_at_startup() {
        let mut args = base();
        args.extend(["--ttl-chunk-events", "0"]);

        let err = Cli::try_parse_from(args).expect_err("should be refused");

        assert!(err.to_string().contains("is not in"), "{err}");
    }

    #[test]
    fn an_out_of_range_purge_chunk_size_is_refused_at_startup() {
        let above = (event_sorcerer_sdk::ttl::MAX_MAX_EVENTS + 1).to_string();
        for value in ["0", above.as_str()] {
            let mut args: Vec<String> = base().into_iter().map(String::from).collect();
            args.extend(["--evict-chunk-events".to_string(), value.to_string()]);

            let err = Cli::try_parse_from(args).expect_err("should be refused");

            assert!(err.to_string().contains("is not in"), "{value}: {err}");
        }
    }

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
