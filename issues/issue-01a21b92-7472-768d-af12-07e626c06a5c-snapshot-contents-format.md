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

The persisted copy is worse: `StoredSnapshot { meta, data }` is
JSON-encoded again into the meta table, so its byte fields are inflated
twice. (CONTEXT.md calls this artifact a **checkpoint**; "snapshot"
survives only in openraft's API names.)

## Plan (settled by the grill; see ADR 0011)

A checkpoint is streamed, never built whole, and never persisted. On
the wire it is a series of MIME documents, each delimited by its own
`Content-Length`, the way HTTP/1.1 delimits messages.

1. **Reserved prefix.** `es-meta-` is reserved. `bundle::validate`
   rejects any published part with a header starting with `es-meta-`.
2. **Source.** `build_snapshot` records only the meta (openraft
   discards its data). `get_current_snapshot` opens a read transaction
   on a new reader connection (turso gives WAL snapshot isolation
   across connections), reads `last_applied` and membership inside
   it, and returns `SnapshotData` that holds the transaction open. It
   must not stream: it runs on the same task as `apply()`.
   `StoredSnapshot` and the `current_snapshot` meta row go away.
3. **Stream.** Every document carries `es-meta-checkpoint-id`.
   - Header document: `es-meta-checkpoint-last-log-id`, membership,
     the event count; body is purges and config as JSON.
   - One document per event, ordered by `(log_index, part)`: the
     stored headers rendered in stored order, plus
     `es-meta-log-index`, `es-meta-part`, `es-meta-ingested-at`,
     `es-meta-delete-after`; body verbatim.
   - End document, no body: `es-meta-checkpoint-end-id` and the event
     count. Clients MUST recognize it; the stream is not closed to
     signal the end.
4. **Transport.** Enable openraft's `generic-snapshot-data` and
   implement `RaftNetwork::full_snapshot`; the follower calls
   `Raft::install_full_snapshot`. reqwest needs its `stream` feature;
   the axum handler reads `Body` incrementally. The chunked
   `install_snapshot` route and `frame::encode_snapshot` /
   `decode_snapshot` are removed.
5. **Resume.** The follower stages records for checkpoint A in a
   staging table in batched commits, recording the last
   `(log_index, part)` received. Each connection starts with a
   handshake in which the follower reports what it holds. If the
   leader still holds A's reader it sends the rest
   (`(log_index, part) > K` within A's transaction); otherwise it says
   A is dead and starts B, and the follower discards A's staging.
   Resume happens only inside the single `full_snapshot` call that
   holds A, because openraft marks the follower caught up to the
   `last_log_id` of the checkpoint passed to that call. When that call
   ends, A's reader closes.
6. **Install.** After the end document checks out (id and count), one
   transaction swaps the staged rows in, along with purges, config and
   meta, and rebuilds `es_link_edges`.

Accepted cost: the WAL cannot be checkpointed past an open reader, so
it grows during a transfer; one reader per follower being sent to.

Tests:

- Stream round trip (header, events with binary bodies, end).
- Resume after a dropped connection.
- "A is dead, start B" discards A's staging.
- A cut-off stream never installs.
- A published part with an `es-meta-*` header is rejected.
- Cluster test in `api/tests/cluster.rs`: low `snapshot_policy`,
  `max_in_snapshot_log_to_keep` 0, binary bodies, a lagging node that
  ends up with the same events. This is the codebase's first
  end-to-end checkpoint test.

Out of scope: retaining each bundle's raw MIME bytes after apply
(tracked separately); resume for client subscriptions.

## Relevant files

- `event-sorcerer-sdk/src/storage/checkpoint.rs` — the wire format,
  `Source`, `receive`, staging and resume.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — `build_snapshot`,
  `get_current_snapshot`, `install_snapshot`.
- `event-sorcerer-sdk/src/storage/turso_db.rs` — `View`, a read
  transaction on a connection of its own.
- `event-sorcerer-sdk/src/storage/event_store.rs` — `read_page`,
  `stage`, `replace_all_from_staging`.
- `event-sorcerer-sdk/src/bundle/mod.rs`, `bundle/validate.rs` —
  `ES_META_PREFIX` and its check.
- `event-sorcerer-sdk/src/types.rs` — `declare_raft_types!`
  (`SnapshotData`).
- `event-sorcerer-sdk/src/network.rs` — `full_snapshot` and the resume
  loop.
- `event-sorcerer-sdk/src/routes.rs` — the `checkpoint` route.
- `event-sorcerer-sdk/src/node.rs` — `CheckpointPolicy`,
  `receive_checkpoint`.

## Grill Log

### 2026-11-30

- Q: Should a checkpoint hold each bundle's raw MIME bytes, or parsed
  events, and how should it be encoded? — A: Keep the parsed
  contents (events, purges, config). Raw bundles are not retained
  after apply (the module doc of `state_machine.rs` says so), and a follower could not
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

### 2026-12-01

- Q: Reserve the four names individually, or a prefix? — A: Reserve
  the prefix `es-meta-`. `bundle::validate` rejects any published part
  header that starts with it.
- Q: How does the stream end? — A: Not by closing it: a checkpoint is
  often the start of a subscription, so the stream must mark its own
  end. Clients MUST recognize a final document carrying
  `es-meta-checkpoint-end-id`. A separate end document (rather than a
  flag on the last event) also works for a checkpoint with no events.
- Q: Can a follower commit a partial checkpoint and resume? — A: Not
  against a different view: eviction, TTL and purges can delete rows
  anywhere between view A and a newer view B, so resuming A's prefix
  with B's suffix would keep rows that other replicas deleted. Instead
  every document carries `es-meta-checkpoint-id`; the follower stages
  records in batches and tells the leader what it holds ("A through
  K"); the leader answers "here's the rest" if it still holds A's
  reader, or "A is dead, here's B". Resume happens only inside the
  `full_snapshot` call that holds A, because openraft marks the
  follower as caught up to the `last_log_id` of the checkpoint it
  passed to that call. The user likes that this makes catching up
  over a flaky connection bearable.
