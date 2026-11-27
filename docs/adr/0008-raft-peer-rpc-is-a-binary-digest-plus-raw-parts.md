# The raft peer RPC is a bincode digest followed by raw payload parts, not JSON

The peer RPC used to send openraft's requests as JSON. That renders a bundle's
`Vec<u8>` as an array of decimal numbers, about 4x larger, at about 100 ms per
MiB to encode and the same again to decode. openraft 0.9 cancels each
`append_entries` call after `heartbeat_interval`, so an entry that is slow to
encode and send is cancelled on every attempt and retried forever. With JSON,
that happened at about 512 KiB.

The request is now a small **digest** (vote, `prev_log_id`, `leader_commit`,
and for each entry its log id, kind and payload length) followed by each
`Normal` entry's payload as a length-delimited part that carries its own
`Content-Type`/`Content-Length`. A `Membership` entry is small and rare, so it
travels inside the digest; a `Blank` entry has no payload. A bundle payload is the multipart MIME message
as the leader encoded it after admitting it, with its stamps. From there the
bytes are never re-encoded: a follower's log holds exactly what the leader
proposed. The digest is encoded with bincode 1.3.3,
using fixed-width little-endian integers, which are native on amd64 and arm64.

## Considered Options

- **JSON with base64 payloads.** This is the smallest change, but JSON is still
  slow to parse and generate, and base64 adds a decode and a copy per byte.
- **Multipart MIME with the raft fields in HTTP headers.** Debuggable, but a
  request carries up to 300 entries, the raft fields would be mapped onto
  headers by hand, and finding a boundary means scanning every payload byte.
- **postcard.** Maintained and compact, but LEB128 varints add a branch per
  byte on decode.
- **A hand-rolled fixed `#[repr(C)]` layout.** No dependency and close to
  branch-free, but every openraft field would be mapped by hand.
- **wincode.** bincode-compatible and fast, but it has no serde bridge, so
  openraft's serde-only types would need mirror structs. It is also pre-1.0.

## Consequences

- bincode is unmaintained (RUSTSEC-2025-0141). Its maintainers consider 1.3.3
  complete. If it ever needs a fix, or if we move to wincode and need wincode to
  understand serde types, fork the crate through nqaf, as the "Patching forked
  dependencies" section of `standards.md` describes, rather than patching it in
  place.
- A digest cannot be read with `head`. A decoded dump of it is needed for
  debugging.
