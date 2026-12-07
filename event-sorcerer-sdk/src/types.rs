use serde::Deserialize;
use serde::Serialize;

/// A member identity: the UUID by which one instance is known inside one group
/// (`CONTEXT.md#member-identity`). Recorded in that group's storage, which refuses any other.
pub type NodeId = uuid::Uuid;

/// A group's identity. Permanent, and also the name of the group-topic, which carries the
/// group's `group.created`, `group.configured` and TTL chunk events. Gate 2 enforces this for
/// `group.configured` only. Chain-purge records still use `evict::EVICT_TOPIC`.
pub type GroupId = uuid::Uuid;

/// A peer's full RAFT base URL — protocol, host, port, and whatever prefix that peer's own
/// operator mounted its RAFT routes at (not necessarily the same prefix across peers, since
/// mounting is entirely `api`'s decision, not the SDK's — see the issue's Grill Log). Replaces
/// `openraft::BasicNode`'s bare `addr: String`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Node {
    base_url: url::Url,
}

impl Node {
    /// The network layer (`crate::network`) builds peer RPC URLs by string-appending onto
    /// `base_url` — a query string or fragment would silently produce a wrong request URL
    /// rather than a clear error, so both are rejected here. This is the *only* way to build a
    /// `Node` (the field is private) — a validator only some call sites remember to use is no
    /// validator at all, per this type's own history (round-1 review fixed the CLI/HTTP
    /// boundaries; round-2 review found the SDK's own `self_as_member`/`spawn_bootstrap`
    /// call sites still bypassing it via a bare struct literal).
    pub fn new(base_url: url::Url) -> Result<Self, String> {
        if base_url.scheme() != "http" && base_url.scheme() != "https" {
            return Err(format!(
                "expected an http(s) RAFT base URL, got `{base_url}`"
            ));
        }
        if base_url.query().is_some() || base_url.fragment().is_some() {
            return Err(format!(
                "RAFT base URL must not carry a query or fragment, got `{base_url}`"
            ));
        }
        Ok(Self { base_url })
    }

    pub fn base_url(&self) -> &url::Url {
        &self.base_url
    }

    pub fn into_base_url(self) -> url::Url {
        self.base_url
    }
}

// openraft's `Node` trait requires `Default`; `url::Url` has none. Never used as a real peer
// address — just satisfies the bound.
impl Default for Node {
    fn default() -> Self {
        Self {
            base_url: url::Url::parse("http://unset.invalid/").expect("valid placeholder URL"),
        }
    }
}

/// One replicated log entry: a **bundle**, as the complete multipart MIME message it arrived
/// as (`crate::bundle`). One entry carries 1+ events.
///
/// Deliberately the raw bytes rather than a pre-parsed `Vec<Part>`. Replicating a parsed
/// structure would make correctness depend on serde round-tripping identically across every
/// build in the group — a new way for members to diverge — and would discard the original
/// bytes, foreclosing signature verification later. Raw bytes give the strongest available
/// guarantee: the log holds exactly what the leader replicated, and every replica re-derives
/// everything else from it. The re-parse is not a new cost category, since deserializing a
/// struct is parsing too.
///
/// The message is self-contained: outer headers (`es-atomic`, the leader's `es-ingested-at`
/// stamp) live *inside* these bytes, not alongside them, so nothing is lost on the way to a
/// follower.
///
/// `Bytes` rather than `Vec<u8>` so that the entry a follower hands to openraft can share the
/// peer request's body instead of copying out of it (`crate::network::frame`). Writing it to the
/// raft log still copies it once. Neither the peer RPC nor the raft log
/// passes this through serde; the derive exists because openraft requires its app data to be
/// serde-capable.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AppRequest {
    pub message: bytes::Bytes,
}

/// What became of each event in one bundle.
///
/// `index` is the bundle's address component — `(group, index)` addresses the bundle, and
/// `(group, index, part)` addresses an event within it (see `CONTEXT.md`, Event position). It
/// is held once here rather than repeated per part, since one bundle is one entry.
///
/// A bypassed write has no entry. Its response reports, as `index`, the last log index that the
/// leader had applied when it stored the write, and no part of it is stored in the event store.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AppResponse {
    pub index: u64,
    /// The leader's `es-ingested-at` stamp, as `apply()` read it from the entry. Every event the
    /// entry stored was observed at this instant. `None` for an entry with no bundle, and for a
    /// bundle rejected whole before its parts were demuxed.
    pub ingested_at: Option<i64>,
    pub parts: Vec<PartOutcome>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PartOutcome {
    pub part: u32,
    pub outcome: Outcome,
    /// Whether this part's own event is in the event store at `(group, index, part)`. True only
    /// for an `Applied` part of a kind that is kept. A TTL chunk or an evict chunk applies by
    /// running its action and is then discarded, so it is `Applied` but not stored.
    pub stored: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    /// An event with this `es-id` had already landed. Always a no-op rather than a failure, in
    /// both atomicity modes: the transaction commits intact with one fewer insert, which is
    /// what makes a bundle-level atomicity knob unnecessary for dedup.
    Duplicate,
    /// Gate 2 refused this part, with the reason.
    ///
    /// Deterministic on every member by construction: a rejection is decided from the entry's own
    /// bytes and from apply-visible state, never from a clock or from member-local storage shape.
    /// That is what lets `apply()` stay total — every member independently decides "no" and moves
    /// on, where an `apply()` that *errored* would re-fail forever.
    ///
    /// Causes today: a bundle that will not decode or fails the re-run of Gate 1's structural
    /// checks, a missing or unparseable `es-ingested-at`, an `es-ttl` outside its permitted
    /// range, a malformed TTL chunk body, a chunk naming a table that does not exist or is not a
    /// plain identifier, and the restatement every part receives when an atomic bundle rolls
    /// back. Topic, authz and plugin verdicts join this list when they are built.
    Rejected(String),
}

impl Outcome {
    /// The name that the HTTP routes report this outcome under: `applied`, `duplicate` or
    /// `rejected`. Spelled out rather than taken from `Debug`, which is not a wire format.
    pub fn wire_name(&self) -> &'static str {
        match self {
            Outcome::Applied => "applied",
            Outcome::Duplicate => "duplicate",
            Outcome::Rejected(_) => "rejected",
        }
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = AppRequest,
        R = AppResponse,
        NodeId = NodeId,
        Node = Node,
        SnapshotData = crate::storage::checkpoint::CheckpointData,
);
