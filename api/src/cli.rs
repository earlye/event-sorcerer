use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;

use anyhow::Context as _;
use clap::Parser;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::RaftTimeouts;

use crate::metrics::HealthProjector;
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

/// One instance, one HTTP server, and one RAFT member per `--group`. `main` reads each group's
/// member id from that group's storage, or mints one when the storage is fresh.
///
/// Every flag can also be set from an `EVENT_SORCERER_<NAME>` environment variable; the flag
/// wins when both are given.
#[derive(Parser, Debug)]
pub struct Cli {
    /// Caller-supplied storage base directory — never discovered internally, per `vision.md`'s
    /// Data storage model section. Each group's db is `{storage-root}/{group-id}/group.db`.
    #[arg(long, env = "EVENT_SORCERER_STORAGE_ROOT")]
    pub storage_root: PathBuf,

    /// This instance's own HTTP address, e.g. `127.0.0.1:9001`. One server carries every
    /// group's routes.
    #[arg(long, env = "EVENT_SORCERER_HTTP_ADDR")]
    pub http_addr: String,

    /// A group this instance is a member of, as `<group-id>:<peer-url>,<peer-url>`, or a bare
    /// `<group-id>` for a single-member group. Repeat the flag, or separate entries with `;`, to
    /// join several groups. At least one is required.
    ///
    /// The group id is a uuid. Each peer URL is that peer's RAFT *base* mount, such as
    /// `http://10.0.0.2:9001/raft`; `/{group-id}` is appended to it here, which is where every
    /// instance mounts each group's RAFT routes. Bootstrap reads each peer's id from that peer's
    /// `/cluster/{group-id}/metrics`. Only a node with `--bootstrap-group` for the group runs
    /// bootstrap; other nodes check the list with [`Cli::validate`] and then ignore it.
    #[arg(
        long = "group",
        env = "EVENT_SORCERER_GROUPS",
        value_delimiter = ';',
        required = true
    )]
    pub groups: Vec<GroupSpec>,

    /// Drive creation of a group named by `--group`, as `<group-id>` or
    /// `<group-id>=<bundle-path>`. Repeat the flag, or separate entries with `,`.
    ///
    /// The group is created once every one of its peers is reachable and none of them reports
    /// the group already initialized. Exactly one node in a fresh group should set this (or the
    /// sole node, in single-member mode). Once this node holds state for the group the entry
    /// does nothing, so it can stay in a deployment's configuration. The exception is a member
    /// whose storage was lost while its peers still run the group: with the entry, it refuses
    /// the group rather than create it again. Remove the entry before rejoining that member.
    ///
    /// The bundle file is a `multipart/x-es-bundle` document, the group's bootstrap bundle
    /// (`docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`). It is read only when
    /// the group is about to be created, and submitted only after creation succeeds.
    #[arg(
        long = "bootstrap-group",
        env = "EVENT_SORCERER_BOOTSTRAP_GROUP",
        value_delimiter = ','
    )]
    pub bootstrap_groups: Vec<BootstrapGroup>,

    /// How often the leader sends heartbeats to the other members, in milliseconds. Applies to
    /// every group.
    ///
    /// openraft also uses this as the time limit for each `append_entries` call, so it caps the
    /// size of a bundle that can replicate. The default for `--max-bundle-bytes` follows it.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until these
    /// timeouts are replicated group configuration, every member of a group should be given the
    /// same value: startup checks only this member's own values, and a leader whose heartbeat is
    /// much longer than a follower's election timeouts makes that follower call elections. Must
    /// be below this member's `--election-timeout-min-millis`, or the node refuses to start.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        env = "EVENT_SORCERER_HEARTBEAT_INTERVAL_MILLIS",
        default_value_t = RaftTimeouts::DEFAULT.heartbeat_interval_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub heartbeat_interval_millis: u64,

    /// The lower bound of this member's election timeout, in milliseconds. Applies to every
    /// group. At startup openraft picks a random election timeout between this and
    /// `--election-timeout-max-millis` for each group, and keeps it for the life of the process. A follower that has not heard from a leader for
    /// that long calls an election; one that knows its leader first waits out a lease of
    /// `--election-timeout-max-millis` as well.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until these
    /// timeouts are replicated group configuration, every member of a group should be given the
    /// same value. Must be above `--heartbeat-interval-millis` and below
    /// `--election-timeout-max-millis`, or the node refuses to start. Startup checks only this
    /// member's own values, so a leader whose heartbeat is much longer than these timeouts can
    /// still make this member call elections.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        env = "EVENT_SORCERER_ELECTION_TIMEOUT_MIN_MILLIS",
        default_value_t = RaftTimeouts::DEFAULT.election_timeout_min_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub election_timeout_min_millis: u64,

    /// The upper bound of this member's election timeout, in milliseconds (see
    /// `--election-timeout-min-millis`). Applies to every group. openraft also uses it as the leader lease: a follower
    /// that knows its leader waits this long, plus its election timeout, before it calls an
    /// election.
    ///
    /// Each member reads its own value; nothing makes the members agree. Until these
    /// timeouts are replicated group configuration, every member of a group should be given the
    /// same value. Must be above `--election-timeout-min-millis`, or the node refuses to start.
    ///
    /// Zero and values above one hour are refused at startup.
    #[arg(
        long,
        env = "EVENT_SORCERER_ELECTION_TIMEOUT_MAX_MILLIS",
        default_value_t = RaftTimeouts::DEFAULT.election_timeout_max_millis,
        value_parser = clap::value_parser!(u64).range(1..=MAX_RAFT_TIMEOUT_MILLIS),
    )]
    pub election_timeout_max_millis: u64,

    /// Largest bundle this node will admit, in bytes. Applies to every group.
    ///
    /// A bundle over the limit is rejected with a 400 when it is submitted, before anything is
    /// proposed.
    /// The transport's body ceiling on `POST /events/v1/{group}` and on each `/ws/v1` `publish` is
    /// set from this same value (see `routes::router`), so a body that is itself over the limit
    /// gets a 413 (`too-large` on the WebSocket) instead.
    ///
    /// The limit exists because replication has a ceiling. openraft uses
    /// `--heartbeat-interval-millis` as the time limit for each `append_entries` call, and sends
    /// the entry again when a call runs out of time. A bundle that a follower cannot receive and
    /// append in about that time is sent over and over, and a follower that goes too long
    /// without a complete request calls an election, so the write fails with a 503 or hangs.
    /// So the heartbeat and the speed of the link between members set the ceiling.
    ///
    /// When this flag is not given, the default follows the heartbeat: 64 MiB at 100 ms, scaled
    /// by `--heartbeat-interval-millis` / 100 (128 MiB at 200 ms, for example). A value given
    /// here wins over that scaling. The 64 MiB figure was measured with members talking over
    /// loopback; on a real network, set this lower. Only the leader enforces this limit, and it is
    /// the leader's heartbeat that sets the ceiling.
    ///
    /// Enforced at Gate 1 only, so it needs no agreement between members — a limit consulted at
    /// apply time could have two replicas disagree about an entry that is already committed. The
    /// ordinary consequence is that the effective limit changes with leadership, exactly as a
    /// rate limit would.
    ///
    /// Zero is refused at startup: it would reject every bundle.
    #[arg(
        long,
        env = "EVENT_SORCERER_MAX_BUNDLE_BYTES",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..),
    )]
    max_bundle_bytes: Option<usize>,

    /// Most events one bundle may carry. Unset means no limit. Same Gate 1 scoping as
    /// `--max-bundle-bytes`.
    #[arg(long, env = "EVENT_SORCERER_MAX_BUNDLE_PARTS")]
    pub max_bundle_parts: Option<usize>,

    /// How many events a live WebSocket subscription may fall behind before it is dropped with a
    /// `lagged` error. The client then subscribes again with `es-meta-since` and
    /// `es-meta-since-part` set to the `es-meta-log-index` and `es-meta-part` that the error
    /// carries: those of the last event delivered or, if none was, where the subscription
    /// started. They are absent only when the subscription started at the start of the log and
    /// delivered nothing, and the client then subscribes again without them. Lag is measured only
    /// when a read returns a full page of 64 events, so a subscription fewer than 64 events behind
    /// is never dropped, whatever this limit is.
    #[arg(
        long,
        env = "EVENT_SORCERER_SUBSCRIPTION_LAG_LIMIT",
        default_value_t = routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
    )]
    pub subscription_lag_limit: u64,

    /// How long past a time `es-meta-until` a WebSocket subscription waits, in milliseconds,
    /// before it ends without an event stamped after `until`.
    ///
    /// Such a subscription ends at the first event stamped after `until`, or when this
    /// instance's clock passes `until` plus this grace period, whichever comes first. The grace
    /// period gives an event that was stamped just before `until` time to commit, and covers a
    /// leader clock that runs behind this one; an event slower than that, or a larger clock
    /// difference, can still be missed. Zero ends the subscription as soon as the clock passes
    /// `until`.
    #[arg(
        long,
        env = "EVENT_SORCERER_WS_UNTIL_GRACE_MILLIS",
        default_value_t = routes::DEFAULT_WS_UNTIL_GRACE_MILLIS,
    )]
    pub ws_until_grace_millis: u64,

    /// How often this node runs a TTL eviction pass for each group, in seconds. Zero disables
    /// it. Each pass first proposes chunks for the group's ongoing TTL recalculations
    /// (`topic.changed { recalculateExisting }`), then its eviction chunks.
    ///
    /// Every member may run the loop; only the leader gets anywhere, since proposing a chunk is
    /// an ordinary write. A follower's pass is refused with `ForwardToLeader` and stays quiet.
    #[arg(long, env = "EVENT_SORCERER_TTL_INTERVAL_SECS", default_value_t = 30)]
    pub ttl_interval_secs: u64,

    /// Rows one eviction chunk may remove, and one TTL recalculation chunk may update. Larger
    /// trades a longer applier stall for fewer log entries; the value is reasoned about but
    /// unmeasured.
    ///
    /// Bounded here as well as clamped at apply time, because the apply-time clamp is a safety
    /// floor and ceiling rather than a correction: `0` would clamp *up* to 1 and quietly reduce
    /// this node to a row or two per pass, which reads as harmless and is not.
    #[arg(
        long,
        env = "EVENT_SORCERER_TTL_CHUNK_EVENTS",
        default_value_t = event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS,
        value_parser = clap::value_parser!(u64).range(1..=event_sorcerer_sdk::ttl::MAX_MAX_EVENTS),
    )]
    pub ttl_chunk_events: u64,

    /// How often this node checks each group for ongoing chain purges (`events.evict_immediately`)
    /// and proposes chunks for them, in seconds. Zero disables it.
    ///
    /// Shorter than the TTL interval by default, because a purge is a response to a leak and
    /// an idle pass costs one indexed read. As with TTL, only the leader's pass proposes anything.
    #[arg(long, env = "EVENT_SORCERER_EVICT_INTERVAL_SECS", default_value_t = 1)]
    pub evict_interval_secs: u64,

    /// Events one chain-purge chunk may delete. Bounded like `--ttl-chunk-events`, for the same
    /// reasons.
    #[arg(
        long,
        env = "EVENT_SORCERER_EVICT_CHUNK_EVENTS",
        default_value_t = event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS,
        value_parser = clap::value_parser!(u64).range(1..=event_sorcerer_sdk::ttl::MAX_MAX_EVENTS),
    )]
    pub evict_chunk_events: u64,

    /// How often this node samples its own metrics in each group, in seconds. Zero disables
    /// metrics.
    ///
    /// Each sample is a `metrics.sampled` event in the group's `metrics.samples` topic. A node also
    /// samples at once when its role, its leader or the membership changes. Where
    /// `--health-projector` allows, this node also runs each group's health projector, which
    /// keeps one row per node in the `metrics.health` projection and rewrites a node's row
    /// whenever its health changes. A follower posts its samples, and its health writes, to the
    /// leader's `/events/v1/{group}`. The sampler and the projector are both best-effort: a sample
    /// or a health write that cannot be delivered is logged and dropped. The `metrics.health`
    /// projection type needs the group's topic registry (`es.topics`, declared in the bootstrap
    /// bundle). The projector declares the type itself. In a group without a registry, it logs a
    /// warning and writes nothing. A narrowed `--allowed-event-kinds` applies to what followers
    /// post: without `metrics.sampled` the leader refuses followers' samples, and without
    /// `projection-entry.upserted`, `projection-entry.deleted` and `topic.created` it refuses
    /// the health writes of followers run with `--health-projector on`. Refused health writes
    /// are dropped. A projector on the leader writes locally, outside that check, so with the
    /// default `when-leader` on every node the rows stay up to date.
    #[arg(
        long,
        env = "EVENT_SORCERER_METRICS_INTERVAL_SECS",
        default_value_t = 10
    )]
    pub metrics_interval_secs: u64,

    /// How long each metrics sample is kept, in seconds. Zero stamps no retention on samples, so
    /// they are kept as long as the group's TTL ceiling allows, which may be forever.
    ///
    /// Each `metrics.sampled` event carries this as its `es-ttl`. The default is 14 days, so that a
    /// group with no TTL ceiling does not keep every sample forever. A ceiling shorter than this
    /// still applies. The projector declares `metrics.health` with TTLs of `i64::MAX`, so its rows
    /// do not expire in practice, unless `metrics.health` was already declared with a shorter TTL.
    /// A row is written only when a node's health changes, so a TTL could delete the only row of
    /// a node that stays healthy.
    #[arg(
        long,
        env = "EVENT_SORCERER_METRICS_TTL_SECS",
        default_value_t = 14 * 24 * 60 * 60,
        value_parser = clap::value_parser!(u64)
            .range(0..=(event_sorcerer_sdk::bundle::validate::MAX_TTL_MILLIS / 1_000) as u64),
    )]
    pub metrics_ttl_secs: u64,

    /// Where this node runs each group's health projector. `when-leader` (the default) runs it
    /// only while this node leads the group. `on` runs it on this node whatever its role; while
    /// this node follows, its writes are forwarded to the leader. `off` does not run it here.
    ///
    /// Several nodes may run the projector at once, for example `on` everywhere, without
    /// fighting over the rows; see "Why several members can run it" in
    /// `event-sorcerer-sdk-metrics/src/health.rs`. With `off` on every node, nothing in the
    /// cluster keeps the `metrics.health` projection. Ignored when `--metrics-interval-secs` is zero.
    #[arg(
        long,
        env = "EVENT_SORCERER_HEALTH_PROJECTOR",
        value_enum,
        default_value_t = HealthProjector::WhenLeader
    )]
    pub health_projector: HealthProjector,

    /// Event kinds that the publish route, `/events/v1/{group}`, and the WebSocket's publishes
    /// accept, as comma-separated glob patterns (`*` and `?`).
    /// A bundle with any part whose `es-event-kind` matches none of them is refused with a 400,
    /// and nothing is proposed.
    ///
    /// The default, `*`, accepts every kind, including the kinds that only the cluster itself
    /// should produce (`events.ttl_chunk`, `projection-entry.ttl_chunk`, `events.evict_chunk`,
    /// `events.evict_progress`, `events.evict_completed`, `topic.ttl_recalc_chunk`,
    /// `topic.ttl_recalc_completed`). A deployment that takes writes from
    /// untrusted clients should list the kinds those clients may publish. The TTL and purge
    /// loops do not go through this route, so narrowing the list does not affect them. See
    /// `docs/adr/0009-publish-checks-are-optional-middleware.md`.
    ///
    /// Spaces around each pattern are trimmed, and an empty pattern is refused at startup. A list
    /// that contains `*` installs no check at all, because it would match every kind anyway.
    #[arg(
        long,
        value_delimiter = ',',
        default_value = routes::ALLOW_ALL,
        value_parser = parse_kind_pattern,
    )]
    pub allowed_event_kinds: Vec<String>,
}

/// One `--allowed-event-kinds` entry, trimmed. An empty entry (`""`, or a stray comma) would
/// match no real kind and silently refuse writes, so it is an error instead.
fn parse_kind_pattern(s: &str) -> Result<String, String> {
    let pattern = s.trim();
    if pattern.is_empty() {
        return Err("an event-kind pattern must not be empty".to_string());
    }
    Ok(pattern.to_string())
}

impl Cli {
    /// The allow-list for the publish route and the WebSocket's publishes, or `None` when
    /// `--allowed-event-kinds` contains `*`, so that the default skips the per-part check rather
    /// than running one that always passes.
    pub fn event_kind_allow_list(&self) -> Option<routes::EventKindAllowList> {
        if self
            .allowed_event_kinds
            .iter()
            .any(|p| p == routes::ALLOW_ALL)
        {
            None
        } else {
            Some(routes::EventKindAllowList::new(&self.allowed_event_kinds))
        }
    }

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

    /// This instance's own advertised RAFT peer-RPC URL in `group` — the bind address plus
    /// wherever `routes::router` mounts that group's `event_sorcerer_sdk::raft_router` (see
    /// [`routes::DEFAULT_RAFT_PREFIX`]), since that's what peers will dial directly.
    pub fn self_node(&self, group: GroupId) -> anyhow::Result<Node> {
        let invalid = || format!("invalid --http-addr `{}`", self.http_addr);
        let url = url::Url::parse(&format!(
            "http://{}{}",
            self.http_addr,
            routes::raft_mount(routes::DEFAULT_RAFT_PREFIX, group)
        ))
        .with_context(invalid)?;
        Node::new(url).map_err(|e| anyhow::anyhow!("{}: {e}", invalid()))
    }

    /// The `--bootstrap-group` entry for `group`, if this node creates it.
    pub fn bootstrap_for(&self, group: GroupId) -> Option<&BootstrapGroup> {
        self.bootstrap_groups.iter().find(|entry| entry.id == group)
    }

    /// Cross-field validation `clap` can't express on its own.
    ///
    /// No group may be listed twice, and every `--bootstrap-group` must name a listed group,
    /// once. Within a group, no two peers may share a URL, and no peer URL may equal this
    /// instance's own URL in that group. Either would make bootstrap discover the same id twice
    /// and fail. This check compares URLs exactly, so it catches the mistake at startup with a
    /// message that names the entry. On the node that creates the group, bootstrap catches the
    /// spellings it misses (`localhost` for `127.0.0.1`, say) once it reads the peers' ids.
    pub fn validate(&self) -> anyhow::Result<()> {
        let mut groups = HashSet::new();
        for group in &self.groups {
            if !groups.insert(group.id) {
                anyhow::bail!("--group lists group {} more than once", group.id);
            }
            let self_node = self.self_node(group.id)?;
            let mut seen = HashSet::new();
            for peer in &group.peers {
                let url = peer.base_url();
                if url == self_node.base_url() {
                    anyhow::bail!("--group {} lists this instance's own URL: {url}", group.id);
                }
                if !seen.insert(url) {
                    anyhow::bail!("duplicate peer URL in --group {}: {url}", group.id);
                }
            }
        }
        let mut bootstraps = HashSet::new();
        for entry in &self.bootstrap_groups {
            if !groups.contains(&entry.id) {
                anyhow::bail!(
                    "--bootstrap-group names group {}, which no --group lists",
                    entry.id
                );
            }
            if !bootstraps.insert(entry.id) {
                anyhow::bail!("--bootstrap-group names group {} more than once", entry.id);
            }
        }
        Ok(())
    }
}

/// One `--group` entry: the group's id and its other members' RAFT URLs, each already carrying
/// the `/{group-id}` suffix.
#[derive(Clone, Debug)]
pub struct GroupSpec {
    pub id: GroupId,
    pub peers: Vec<Node>,
}

impl FromStr for GroupSpec {
    type Err = anyhow::Error;

    /// Splits on the first `:` only, since every peer URL contains one too.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (id, peers) = match s.split_once(':') {
            Some((id, peers)) => (id, Some(peers)),
            None => (s, None),
        };
        let id = parse_group_id(id, s)?;
        let peers = match peers {
            None => Vec::new(),
            Some("") => anyhow::bail!(
                "--group `{s}` has a `:` but no peers; write the bare group id for a \
                 single-member group"
            ),
            Some(peers) => peers
                .split(',')
                .map(|peer| peer_url(id, peer))
                .collect::<anyhow::Result<_>>()?,
        };
        Ok(Self { id, peers })
    }
}

/// A peer's RAFT base URL from a `--group` entry, with `/{group-id}` appended.
fn peer_url(group: GroupId, peer: &str) -> anyhow::Result<Node> {
    let invalid = |e: &dyn std::fmt::Display| {
        anyhow::anyhow!(
            "invalid peer `{peer}` in --group {group}: expected a full RAFT base URL: {e}"
        )
    };
    let mut url = url::Url::parse(peer).map_err(|e| invalid(&e))?;
    Node::new(url.clone()).map_err(|e| invalid(&e))?;
    url.path_segments_mut()
        .map_err(|()| invalid(&"the URL cannot take a path"))?
        .pop_if_empty()
        .push(&group.to_string());
    Node::new(url).map_err(|e| invalid(&e))
}

fn parse_group_id(id: &str, entry: &str) -> anyhow::Result<GroupId> {
    id.parse()
        .map_err(|e| anyhow::anyhow!("`{entry}`: the group id `{id}` is not a uuid: {e}"))
}

/// One `--bootstrap-group` entry.
#[derive(Clone, Debug)]
pub struct BootstrapGroup {
    pub id: GroupId,
    /// The group's bootstrap bundle, a `multipart/x-es-bundle` file.
    pub bundle: Option<PathBuf>,
}

impl FromStr for BootstrapGroup {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (id, bundle) = match s.split_once('=') {
            Some((_, "")) => anyhow::bail!("--bootstrap-group `{s}` has an `=` but no bundle path"),
            Some((id, path)) => (id, Some(PathBuf::from(path))),
            None => (s, None),
        };
        Ok(Self {
            id: parse_group_id(id, s)?,
            bundle,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::str::FromStr;

    use super::BootstrapGroup;
    use super::Cli;
    use super::GroupSpec;
    use super::HealthProjector;
    use clap::Parser;
    use event_sorcerer_sdk::RaftTimeouts;

    const G1: &str = "019f6760-0000-7000-8000-000000000001";
    const G2: &str = "019f6760-0000-7000-8000-000000000002";

    /// Base arguments every parse test needs, so each test states only what it is about.
    fn base() -> Vec<&'static str> {
        vec![
            "api",
            "--storage-root",
            "/tmp/es-cli-test",
            "--http-addr",
            "127.0.0.1:9001",
            "--group",
            G1,
        ]
    }

    fn peers(spec: &GroupSpec) -> Vec<&str> {
        spec.peers.iter().map(|p| p.base_url().as_str()).collect()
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
        assert_eq!(cli.max_bundle_bytes(), super::DEFAULT_MAX_BUNDLE_BYTES);
        assert_eq!(cli.evict_interval_secs, 1);
        assert_eq!(
            cli.evict_chunk_events,
            event_sorcerer_sdk::ttl::DEFAULT_MAX_EVENTS
        );
        assert!(cli.bootstrap_groups.is_empty());
        assert_eq!(cli.raft_timeouts(), RaftTimeouts::DEFAULT);
        assert_eq!(cli.heartbeat_interval_millis, 100);
        assert_eq!(cli.election_timeout_min_millis, 300);
        assert_eq!(cli.election_timeout_max_millis, 600);
        assert_eq!(cli.allowed_event_kinds, ["*"]);
        assert_eq!(cli.ws_until_grace_millis, 5_000);
        assert_eq!(cli.health_projector, HealthProjector::WhenLeader);
        assert_eq!(cli.health_projector, HealthProjector::default());
    }

    #[test]
    fn health_projector_takes_on_off_or_when_leader() {
        for (value, expected) in [
            ("on", HealthProjector::On),
            ("off", HealthProjector::Off),
            ("when-leader", HealthProjector::WhenLeader),
        ] {
            let mut args = base();
            args.extend(["--health-projector", value]);
            let cli = Cli::try_parse_from(args).expect("parses");
            assert_eq!(cli.health_projector, expected, "{value}");
        }
        let mut args = base();
        args.extend(["--health-projector", "always"]);
        assert!(Cli::try_parse_from(args).is_err());
    }

    #[test]
    fn a_zero_ws_until_grace_is_accepted() {
        let mut args = base();
        args.extend(["--ws-until-grace-millis", "0"]);
        let cli = Cli::try_parse_from(args).expect("zero is allowed");
        assert_eq!(cli.ws_until_grace_millis, 0);
    }

    #[test]
    fn allowed_event_kinds_is_a_list_of_patterns() {
        let mut args = base();
        args.extend(["--allowed-event-kinds", "order.*,user.logged_in"]);

        let cli = Cli::try_parse_from(args).expect("parses");

        assert_eq!(cli.allowed_event_kinds, ["order.*", "user.logged_in"]);
        let list = cli.event_kind_allow_list().expect("a narrowed list");
        assert!(list.allows("user.logged_in"));
        assert!(!list.allows("events.evict_chunk"));
    }

    #[test]
    fn allowed_event_kinds_are_trimmed() {
        let mut args = base();
        args.extend(["--allowed-event-kinds", "order.*, user.logged_in"]);

        let cli = Cli::try_parse_from(args).expect("parses");

        assert_eq!(cli.allowed_event_kinds, ["order.*", "user.logged_in"]);
    }

    #[test]
    fn an_empty_event_kind_pattern_is_refused() {
        for value in ["", "order.*,", "order.*, ,user.x"] {
            let mut args = base();
            args.extend(["--allowed-event-kinds", value]);
            assert!(Cli::try_parse_from(args).is_err(), "{value:?}");
        }
    }

    #[test]
    fn a_list_containing_the_wildcard_installs_no_check() {
        assert!(Cli::try_parse_from(base())
            .expect("parses")
            .event_kind_allow_list()
            .is_none());

        let mut args = base();
        args.extend(["--allowed-event-kinds", "order.*,*"]);
        let cli = Cli::try_parse_from(args).expect("parses");
        assert!(cli.event_kind_allow_list().is_none());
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

    #[test]
    fn at_least_one_group_is_required() {
        let err = Cli::try_parse_from(&base()[..5]).expect_err("should be refused");

        assert!(err.to_string().contains("--group"), "{err}");
    }

    /// There is no `--governing-ttl-millis` flag: the ceiling is the `governing-ttl-millis` group
    /// configuration key.
    #[test]
    fn governing_ttl_millis_is_not_a_flag() {
        let mut args = base();
        args.extend(["--governing-ttl-millis", "60000"]);

        let err = Cli::try_parse_from(args).expect_err("should be refused");

        assert!(err.to_string().contains("unexpected argument"), "{err}");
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
    fn a_bare_group_id_is_a_single_member_group() {
        let spec = GroupSpec::from_str(G1).expect("parses");

        assert_eq!(spec.id.to_string(), G1);
        assert!(spec.peers.is_empty());
    }

    /// Every peer URL has a `:` of its own, so only the first one separates the group id.
    #[test]
    fn a_group_entry_splits_on_its_first_colon_and_suffixes_each_peer_with_the_group() {
        let entry = format!(
            "{G1}:http://127.0.0.1:9002/raft,http://127.0.0.1:9003/internal/raft/,http://h:9004"
        );

        let spec = GroupSpec::from_str(&entry).expect("parses");

        assert_eq!(spec.id.to_string(), G1);
        assert_eq!(
            peers(&spec),
            [
                format!("http://127.0.0.1:9002/raft/{G1}"),
                format!("http://127.0.0.1:9003/internal/raft/{G1}"),
                format!("http://h:9004/{G1}"),
            ]
        );
    }

    #[test]
    fn groups_come_from_repeated_flags_or_one_semicolon_separated_value() {
        let one = format!("{G1}:http://127.0.0.1:9002/raft");
        let mut repeated = base();
        repeated.extend(["--group", &one]);
        let joined_value = format!("{G2};{one}");
        let joined = vec![
            "api",
            "--storage-root",
            "/tmp/es-cli-test",
            "--http-addr",
            "127.0.0.1:9001",
            "--group",
            &joined_value,
        ];

        for args in [repeated, joined] {
            let cli = Cli::try_parse_from(args).expect("parses");
            assert_eq!(cli.groups.len(), 2);
            assert_eq!(
                peers(&cli.groups[1]),
                [format!("http://127.0.0.1:9002/raft/{G1}")]
            );
        }
    }

    #[test]
    fn a_malformed_group_entry_is_refused_and_named() {
        for (entry, expect) in [
            ("not-a-uuid".to_string(), "not a uuid"),
            (format!("{G1}:"), "no peers"),
            (format!("{G1}:127.0.0.1:9002"), "a full RAFT base URL"),
            (format!("{G1}:ftp://127.0.0.1:9002"), "http(s)"),
            (format!("{G1}:http://127.0.0.1:9002/raft?x=1"), "query"),
            (format!("{G1}:http://127.0.0.1:9002/raft#x"), "fragment"),
            (
                format!("{G1}:http://127.0.0.1:9002/raft,"),
                "a full RAFT base URL",
            ),
        ] {
            let err = GroupSpec::from_str(&entry).unwrap_err().to_string();
            assert!(err.contains(expect), "{entry}: {err}");
        }
    }

    #[test]
    fn a_group_listed_twice_is_refused() {
        let mut args = base();
        args.extend(["--group", G1]);

        let err = Cli::try_parse_from(args)
            .expect("parses")
            .validate()
            .expect_err("should be refused");

        assert!(err.to_string().contains("more than once"), "{err}");
    }

    #[test]
    fn a_peer_listed_twice_in_one_group_is_refused() {
        let entry = format!("{G2}:http://127.0.0.1:9002/raft,http://127.0.0.1:9002/raft");
        let mut args = base();
        args.extend(["--group", &entry]);

        let err = Cli::try_parse_from(args)
            .expect("parses")
            .validate()
            .expect_err("should be refused");

        assert!(err.to_string().contains("duplicate"), "{err}");
    }

    /// The same peer in two groups is ordinary multi-raft, not a duplicate.
    #[test]
    fn one_peer_in_two_groups_is_accepted() {
        let first = format!("{G1}:http://127.0.0.1:9002/raft");
        let second = format!("{G2}:http://127.0.0.1:9002/raft");
        let cli = Cli::try_parse_from([
            "api",
            "--storage-root",
            "/tmp/es-cli-test",
            "--http-addr",
            "127.0.0.1:9001",
            "--group",
            &first,
            "--group",
            &second,
        ])
        .expect("parses");

        cli.validate().expect("distinct groups");
    }

    /// `base()` binds `127.0.0.1:9001`, so this is the URL this instance advertises in `G2`.
    #[test]
    fn this_instances_own_url_as_a_peer_is_refused() {
        let entry = format!("{G2}:http://127.0.0.1:9001/raft");
        let mut args = base();
        args.extend(["--group", &entry]);

        let cli = Cli::try_parse_from(args).expect("parses");
        let err = cli.validate().expect_err("should be refused");

        assert!(err.to_string().contains("own URL"), "{err}");
        assert_eq!(
            cli.self_node(G2.parse().unwrap())
                .unwrap()
                .base_url()
                .as_str(),
            format!("http://127.0.0.1:9001/raft/{G2}")
        );
    }

    #[test]
    fn bootstrap_group_takes_an_optional_bundle_path_and_repeats() {
        let both = format!("{G1}=/etc/es/g1.bundle,{G2}");
        let mut args = base();
        args.extend(["--group", G2, "--bootstrap-group", &both]);

        let cli = Cli::try_parse_from(args).expect("parses");
        cli.validate().expect("both groups are listed");

        let bundle = |group: &str| {
            cli.bootstrap_for(group.parse().unwrap())
                .map(|entry| entry.bundle.clone())
        };
        assert_eq!(bundle(G1), Some(Some(PathBuf::from("/etc/es/g1.bundle"))));
        assert_eq!(bundle(G2), Some(None));
        assert_eq!(bundle("019f6760-0000-7000-8000-000000000003"), None);
    }

    #[test]
    fn a_malformed_bootstrap_group_is_refused() {
        for (entry, expect) in [
            ("nope".to_string(), "not a uuid"),
            (format!("{G1}="), "no bundle path"),
        ] {
            let err = BootstrapGroup::from_str(&entry).unwrap_err().to_string();
            assert!(err.contains(expect), "{entry}: {err}");
        }
    }

    #[test]
    fn bootstrap_group_must_name_a_listed_group_once() {
        for bootstrap in [G2.to_string(), format!("{G1},{G1}")] {
            let mut args = base();
            args.extend(["--bootstrap-group", &bootstrap]);

            let err = Cli::try_parse_from(args)
                .expect("parses")
                .validate()
                .expect_err("should be refused");

            assert!(
                err.to_string().contains("--bootstrap-group"),
                "{bootstrap}: {err}"
            );
        }
    }
}
