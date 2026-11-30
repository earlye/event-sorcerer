use std::path::PathBuf;
use std::str::FromStr;

use anyhow::Context as _;
use clap::Parser;
use event_sorcerer_sdk::bundle::validate::MAX_TTL_MILLIS;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::RaftTimeouts;

use crate::routes;

/// The default for `--max-bundle-bytes` at a 100 ms `--heartbeat-interval-millis`: 64 MiB, a
/// quarter of the largest bundle measured to replicate. At any other heartbeat the default is
/// scaled in proportion, by `heartbeat_interval_millis` /
/// [`DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS`] (see [`Cli::max_bundle_bytes`]),
/// because the heartbeat is also the time that each `append_entries` call has to finish. Only the
/// 100 ms figure was measured; the scaling assumes that the ceiling grows linearly with the time
/// allowed.
///
/// Measured on 2026-11-27 on one machine, with a 3-member group in one release-build process
/// talking over loopback HTTP and the 100 ms `heartbeat_interval`. Bundles of 1 to 256 MiB, three
/// writes at each size, all committed and reached every member with no change of term. From
/// about 48 MiB, some `append_entries` calls ran out of time and were sent again, and the write
/// still committed. At 384 MiB members called elections and a write returned 503.
///
/// Loopback is far faster than a real network, so a real group's ceiling is lower. At 1 Gbit/s,
/// 100 ms carries about 12 MB, so a group on such a link should set the flag lower than this
/// default; that ceiling has not been measured.
pub const DEFAULT_MAX_BUNDLE_BYTES: usize = 64 * 1024 * 1024;

/// The heartbeat that [`DEFAULT_MAX_BUNDLE_BYTES`] was measured at, so the heartbeat at which the
/// default bundle limit is exactly 64 MiB. It is kept apart from the default heartbeat so that
/// changing that default later does not move the measured point.
pub const DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS: u64 = 100;

/// The largest value that each timeout flag accepts: one hour. openraft adds these durations to
/// clock readings and subtracts them from clock readings, and a value far beyond any sensible
/// timeout can make that arithmetic overflow and panic instead of returning an error.
const MAX_RAFT_TIMEOUT_MILLIS: u64 = 60 * 60 * 1000;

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

    /// How often the leader sends heartbeats to the other members, in milliseconds.
    ///
    /// openraft also uses this as the time limit for each `append_entries` call, so it caps the
    /// size of a bundle that can replicate. The default for `--max-bundle-bytes` follows it.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until group
    /// configuration is itself replicated state, every member of a group should be given the
    /// same value: startup checks only this member's own values, and a leader whose heartbeat is
    /// much longer than a follower's election timeouts makes that follower call elections. Must
    /// be below this member's `--election-timeout-min-millis`, or the node refuses to start.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        default_value_t = RaftTimeouts::DEFAULT.heartbeat_interval_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub heartbeat_interval_millis: u64,

    /// The lower bound of this member's election timeout, in milliseconds. At startup openraft
    /// picks a random election timeout between this and `--election-timeout-max-millis`, and
    /// keeps it for the life of the process. A follower that has not heard from a leader for
    /// that long calls an election; one that knows its leader first waits out a lease of
    /// `--election-timeout-max-millis` as well.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until group
    /// configuration is itself replicated state, every member of a group should be given the
    /// same value. Must be above `--heartbeat-interval-millis` and below
    /// `--election-timeout-max-millis`, or the node refuses to start. Startup checks only this
    /// member's own values, so a leader whose heartbeat is much longer than these timeouts can
    /// still make this member call elections.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        default_value_t = RaftTimeouts::DEFAULT.election_timeout_min_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub election_timeout_min_millis: u64,

    /// The upper bound of this member's election timeout, in milliseconds (see
    /// `--election-timeout-min-millis`). openraft also uses it as the leader lease: a follower
    /// that knows its leader waits this long, plus its election timeout, before it calls an
    /// election.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until group
    /// configuration is itself replicated state, every member of a group should be given the
    /// same value. Must be above `--election-timeout-min-millis`, or the node refuses to start.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        default_value_t = RaftTimeouts::DEFAULT.election_timeout_max_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub election_timeout_max_millis: u64,

    /// Largest bundle this node will admit, in bytes.
    ///
    /// A bundle over the limit is rejected with a 400 when it is submitted, before anything is
    /// proposed.
    /// The transport's body ceiling on `/client/write` is set from this same value (see
    /// `routes::router`), so a request body that is itself over the limit gets a 413 instead.
    ///
    /// The limit exists because replication has a ceiling. openraft uses
    /// `--heartbeat-interval-millis` as the time limit for each `append_entries` call, and sends
    /// the entry again when a call runs out of time. A bundle that a follower cannot receive and
    /// append in about that time is sent over and over, and a follower that goes too long
    /// without a complete request calls an election, so the write fails with a 503 or hangs.
    /// So the heartbeat and the speed of the link between members set the ceiling.
    ///
    /// When this flag is not given, the default follows the heartbeat: 64 MiB at 100 ms, scaled
    /// by `heartbeat_interval_millis / 100` (128 MiB at 200 ms, for example; see
    /// [`DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS`]). A value given here wins over
    /// that scaling. The 64 MiB figure was measured with members talking over loopback; on a
    /// real network, set this lower. Only the leader enforces this limit, and it is the leader's
    /// heartbeat that sets the ceiling.
    ///
    /// Enforced at Gate 1 only, so it needs no agreement between members — a limit consulted at
    /// apply time could have two replicas disagree about an entry that is already committed. The
    /// ordinary consequence is that the effective limit changes with leadership, exactly as a
    /// rate limit would.
    ///
    /// Zero is refused at startup: it would reject every bundle.
    #[arg(
        long,
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..),
    )]
    max_bundle_bytes: Option<usize>,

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
    /// The openraft timeouts this node runs with, from the three timeout flags.
    pub fn raft_timeouts(&self) -> RaftTimeouts {
        RaftTimeouts {
            heartbeat_interval_millis: self.heartbeat_interval_millis,
            election_timeout_min_millis: self.election_timeout_min_millis,
            election_timeout_max_millis: self.election_timeout_max_millis,
        }
    }

    /// The bundle size limit in force: `--max-bundle-bytes` when it is given, and otherwise
    /// [`DEFAULT_MAX_BUNDLE_BYTES`] scaled by `heartbeat_interval_millis` /
    /// [`DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS`].
    ///
    /// The scaling is done in `u128` so that it cannot overflow. A result above `usize::MAX`,
    /// which only a 32-bit target can reach, is clamped to `usize::MAX`. The result is never
    /// zero, because the heartbeat is at least 1 ms and 64 MiB / 100 is well above zero.
    pub fn max_bundle_bytes(&self) -> usize {
        self.max_bundle_bytes.unwrap_or_else(|| {
            let scaled = DEFAULT_MAX_BUNDLE_BYTES as u128
                * u128::from(self.heartbeat_interval_millis)
                / u128::from(DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS);
            usize::try_from(scaled).unwrap_or(usize::MAX)
        })
    }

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
    use event_sorcerer_sdk::RaftTimeouts;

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
        assert_eq!(cli.max_bundle_bytes(), super::DEFAULT_MAX_BUNDLE_BYTES);
        assert_eq!(cli.evict_interval_secs, 1);
        assert_eq!(
            cli.evict_chunk_events,
            event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS
        );
        assert_eq!(cli.raft_timeouts(), RaftTimeouts::DEFAULT);
        assert_eq!(cli.heartbeat_interval_millis, 100);
        assert_eq!(cli.election_timeout_min_millis, 300);
        assert_eq!(cli.election_timeout_max_millis, 600);
    }

    /// Zero would leave openraft no time for any `append_entries` call, or let a follower call
    /// an election at once. A value above one hour could make openraft's clock arithmetic
    /// overflow and panic.
    #[test]
    fn a_raft_timeout_outside_its_range_is_refused_at_startup() {
        for flag in [
            "--heartbeat-interval-millis",
            "--election-timeout-min-millis",
            "--election-timeout-max-millis",
        ] {
            for value in ["0", "3600001"] {
                let mut args = base();
                args.extend([flag, value]);

                let err = Cli::try_parse_from(args).expect_err("should be refused");

                assert_eq!(
                    err.kind(),
                    clap::error::ErrorKind::ValueValidation,
                    "{flag} {value}: {err}"
                );
            }
        }
    }

    /// The default bundle limit follows the heartbeat, because the heartbeat is also the time
    /// that each `append_entries` call has to finish. A value given on the command line wins.
    #[test]
    fn the_default_bundle_limit_scales_with_the_heartbeat() {
        let mut args = base();
        args.extend(["--heartbeat-interval-millis", "200"]);
        let cli = Cli::try_parse_from(args).expect("parses");
        assert_eq!(cli.max_bundle_bytes(), 128 * 1024 * 1024);

        let mut args = base();
        args.extend([
            "--heartbeat-interval-millis",
            "200",
            "--max-bundle-bytes",
            "1000",
        ]);
        let cli = Cli::try_parse_from(args).expect("parses");
        assert_eq!(cli.max_bundle_bytes(), 1000);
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

    /// Zero would reject every bundle the node is sent.
    #[test]
    fn a_zero_bundle_size_limit_is_refused_at_startup() {
        let mut args = base();
        args.extend(["--max-bundle-bytes", "0"]);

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
