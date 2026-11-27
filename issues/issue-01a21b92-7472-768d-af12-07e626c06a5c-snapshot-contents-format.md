# Snapshot contents are the whole event store as one JSON document

## Context

Split out of
`resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
during its grill on 2026-11-26.

`build_snapshot` in `event-sorcerer-sdk/src/storage/state_machine.rs`
reads every event with `event_store::read_all` and encodes the list with
`serde_json::to_vec`. Event bodies are bytes, so serde_json writes them
as arrays of decimal numbers, about 4x their size. The whole store is
also built in memory as a single document.

The large-entry fix (ADR 0008) changes how the snapshot RPC
*transports* a chunk: a binary digest, then the chunk as one raw part,
instead of JSON wrapped in JSON.
It does not change what a snapshot contains.

openraft sends a snapshot to a follower that falls more than 5000
entries behind (the default `snapshot_policy`), in chunks of up to
3 MiB, and cancels each chunk after `install_snapshot_timeout` (200 ms
by default). I believe, but have not tested, that a store of real size
can make the chunk transfer time out repeatedly, in the same way that
large entries did.

Open questions:

- Should a snapshot hold each bundle's raw MIME bytes rather than parsed
  events?
- Should snapshots stream rather than be built whole in memory?
- How does this interact with
  `issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`?

## Relevant files

- `event-sorcerer-sdk/src/storage/state_machine.rs` — `build_snapshot`,
  `install_snapshot`.
- `event-sorcerer-sdk/src/node.rs` — the openraft `Config`; snapshot
  settings are openraft defaults.
