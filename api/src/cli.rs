use std::path::PathBuf;
use std::str::FromStr;

use anyhow::Context as _;
use clap::Parser;
use event_sorcerer_sdk::bundle::validate::MAX_TTL_MILLIS;
use event_sorcerer_sdk::types::Node;

use crate::routes;

/// Matches `vision.md`'s `rafts={peer},{peer},{peer}` CLI shape. `main` reads this member's id
/// from its storage, or mints one when the storage is fresh.
#[derive(Parser, Debug)]
pub struct Cli {
    /// Caller-supplied storage root — never discovered internally, per `vision.md`'s Data
    /// storage model section.
    #[arg(long)]
    pub storage_root: PathBuf,

    /// This instance's own HTTP address, e.g. `127.0.0.1:9001`.
    #[arg(long)]
    pub http_addr: String,

    /// Peer list as `raft-base-url`s, comma-separated. Empty means single-member mode. Each is
    /// that peer's own full RAFT peer-RPC URL (whatever prefix that peer's operator mounted it
    /// at — not necessarily the same prefix as this instance's own). Bootstrap reads each
    /// peer's id from that peer's `/cluster/metrics`. Only a node with `--bootstrap-leader` runs
    /// bootstrap; other nodes check this list with [`Cli::validate`] and then ignore it.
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
    /// This instance's own advertised RAFT peer-RPC URL — the bind address plus wherever
    /// `routes::router` mounts `event_sorcerer_sdk::raft_router` (see
    /// [`routes::DEFAULT_RAFT_PREFIX`]), since that's what peers will dial directly.
    pub fn self_node(&self) -> anyhow::Result<Node> {
        let invalid = || format!("invalid --http-addr `{}`", self.http_addr);
        let url = url::Url::parse(&format!(
            "http://{}{}",
            self.http_addr,
            routes::DEFAULT_RAFT_PREFIX
        ))
        .with_context(invalid)?;
        Node::new(url).map_err(|e| anyhow::anyhow!("{}: {e}", invalid()))
    }

    /// Cross-field validation `clap` can't express on its own: no two `--rafts` entries may
    /// share a URL, and no peer URL may equal this instance's own. Either would make bootstrap
    /// discover the same id twice and fail. This check compares URLs exactly, so it catches the
    /// mistake at startup with a message that names the entry. On the bootstrap leader,
    /// bootstrap catches the spellings it misses (`localhost` for `127.0.0.1`, say) once it reads
    /// the peers' ids.
    pub fn validate(&self) -> anyhow::Result<()> {
        let self_node = self.self_node()?;
        let mut seen = std::collections::HashSet::new();
        for peer in &self.rafts {
            let url = peer.node.base_url();
            if url == self_node.base_url() {
                anyhow::bail!("--rafts lists this instance's own URL: {url}");
            }
            if !seen.insert(url) {
                anyhow::bail!("duplicate peer URL in --rafts: {url}");
            }
        }
        Ok(())
    }
}

/// One `--rafts` entry: a peer's validated RAFT base URL.
#[derive(Clone, Debug)]
pub struct PeerSpec {
    pub node: Node,
}

impl FromStr for PeerSpec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let base_url = url::Url::parse(s)
            .map_err(|e| anyhow::anyhow!("expected a full RAFT base URL, got `{s}`: {e}"))?;
        let node = Node::new(base_url)
            .map_err(|e| anyhow::anyhow!("invalid `--rafts` entry `{s}`: {e}"))?;
        Ok(Self { node })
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
    fn rafts_is_a_list_of_urls() {
        let mut args = base();
        args.extend([
            "--rafts",
            "http://127.0.0.1:9002/raft,http://127.0.0.1:9003/internal/raft",
        ]);

        let cli = Cli::try_parse_from(args).expect("URL-only peers parse");
        cli.validate()
            .expect("distinct peers, none of them this instance");

        let urls: Vec<&str> = cli
            .rafts
            .iter()
            .map(|p| p.node.base_url().as_str())
            .collect();
        assert_eq!(
            urls,
            [
                "http://127.0.0.1:9002/raft",
                "http://127.0.0.1:9003/internal/raft"
            ]
        );
    }

    #[test]
    fn a_peer_listed_twice_is_refused() {
        let mut args = base();
        args.extend([
            "--rafts",
            "http://127.0.0.1:9002/raft,http://127.0.0.1:9002/raft",
        ]);

        let err = Cli::try_parse_from(args)
            .expect("parses")
            .validate()
            .expect_err("should be refused");

        assert!(err.to_string().contains("duplicate"), "{err}");
    }

    /// `base()` binds `127.0.0.1:9001`, so this is the URL this instance advertises.
    #[test]
    fn this_instances_own_url_as_a_peer_is_refused() {
        let mut args = base();
        args.extend(["--rafts", "http://127.0.0.1:9001/raft"]);

        let err = Cli::try_parse_from(args)
            .expect("parses")
            .validate()
            .expect_err("should be refused");

        assert!(err.to_string().contains("own URL"), "{err}");
    }

    #[test]
    fn rejects_an_id_at_url_entry() {
        let entry = "019f5ee7-e086-7042-9404-484c9cb14449@http://127.0.0.1:9001/raft";
        let err = PeerSpec::from_str(entry).unwrap_err().to_string();
        assert!(err.contains("a full RAFT base URL"), "{err}");
        assert!(err.contains(entry), "{err}");
    }

    #[test]
    fn rejects_addr_without_scheme() {
        let err = PeerSpec::from_str("127.0.0.1:9001").unwrap_err();
        assert!(err.to_string().contains("a full RAFT base URL"), "{err}");
    }

    #[test]
    fn rejects_non_http_scheme() {
        let err = PeerSpec::from_str("ftp://127.0.0.1:9001").unwrap_err();
        assert!(err.to_string().contains("http(s)"));
    }

    #[test]
    fn rejects_url_with_query() {
        let err = PeerSpec::from_str("http://127.0.0.1:9001/raft?x=1").unwrap_err();
        assert!(err.to_string().contains("query"));
    }

    #[test]
    fn rejects_url_with_fragment() {
        let err = PeerSpec::from_str("http://127.0.0.1:9001/raft#x").unwrap_err();
        assert!(err.to_string().contains("fragment"));
    }
}
