use std::io::Cursor;

use serde::Deserialize;
use serde::Serialize;

/// Same UUID as the instance's own identity (`vision.md`'s `instance={uuidv7}`) — not a
/// second, RAFT-scoped identifier.
pub type NodeId = uuid::Uuid;

/// Holds just `addr: String` — the peer's HTTP address, exactly what the network layer needs.
pub type Node = openraft::BasicNode;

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
