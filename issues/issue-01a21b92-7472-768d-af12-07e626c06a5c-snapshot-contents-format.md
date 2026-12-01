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

## Grill Log

### 2026-11-30

- Q: Should a checkpoint hold each bundle's raw MIME bytes, or parsed
  events, and how should it be encoded? — A: Keep the parsed
  contents (events, purges, config). Raw bundles are not retained
  after apply (`state_machine.rs:5-8`), and a follower could not
  rebuild the store from bundles alone, because dedup, TTL/evict
  entries and purges also shape it. Encode with bincode rather than
  `serde_json`, and stop storing the persisted copy
  (`StoredSnapshot`) as JSON inside JSON. The user considers the loss
  of raw MIME bytes after apply to be likely unintended; that is
  tracked as a separate issue.
- Q: Should checkpoints stream rather than be built whole in memory? —
  A: Yes, if it can be supported, and without a temp file: read an
  event record, send it, read the next, until all records have been
  sent. openraft 0.9.24 supports this through the
  `generic-snapshot-data` feature, with our own `full_snapshot`.
- Q: How does this interact with file-backed bundle storage? — A: The
  same shape: records on the wire. No separate manifest; the stream
  needs only a leading header (meta, purges, config) and an end
  marker or count so that a truncated stream is detectable.
- Q: Where does a checkpoint's data come from, and does a persisted
  copy survive? — A: No persisted copy. `build_snapshot` records only
  the meta (openraft discards its data anyway). `get_current_snapshot`
  opens a read transaction on a new reader connection (turso supports
  WAL snapshot isolation across connections), takes `last_applied`
  and membership from inside it, and returns `SnapshotData` that holds
  the transaction open; `full_snapshot` streams from it. One reader
  per follower being sent to. Accepted cost: the WAL cannot be
  checkpointed past an open reader, so it grows during a transfer.
  `StoredSnapshot` and its meta-table row go away. Condition: each
  event is sent as MIME bytes, so events can hold arbitrary data and
  formatting — "here's an HTTP response, and another, and another".
- Q: What does each event look like on the wire? — A: Pure MIME, with
  no intermediary binary frame. The columns not already in an event's
  headers (`log_index`, `part`, `ingested_at`, `delete_after`) travel
  as `es-*` headers, and those names must be reserved so that a
  published part can never carry them. Stored headers are an ordered
  list of pairs, so rendering keeps order, duplicates and names; the
  body is verbatim. The follower installs in one write transaction
  and commits only when the stream ends complete.
