use std::io::Cursor;

use serde::Deserialize;
use serde::Serialize;

/// Same UUID as the instance's own identity (`vision.md`'s `instance={uuidv7}`) — not a
/// second, RAFT-scoped identifier.
pub type NodeId = uuid::Uuid;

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

/// The bare-consensus milestone's trivial state machine takes opaque payloads. Event schema,
/// TTL, and causal tracing are out of scope here (see the issue's Scope section) — they're a
/// follow-on milestone.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AppRequest {
    pub payload: Vec<u8>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AppResponse {
    pub log_index: u64,
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = AppRequest,
        R = AppResponse,
        NodeId = NodeId,
        Node = Node,
);
