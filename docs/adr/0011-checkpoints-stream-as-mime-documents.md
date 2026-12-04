# Checkpoints stream as MIME documents and resume within one send

A checkpoint is never built whole and never persisted. The leader
streams it out of a read transaction on a dedicated reader connection,
as a series of MIME documents, each delimited by its own
`Content-Length` the way HTTP/1.1 delimits messages: a header document,
one document per event, and an end document. Store bookkeeping travels
in headers under the reserved prefix `es-meta-`, which no published
part may carry. A follower that loses its connection mid-transfer can
resume, but only against the same checkpoint and only within the one
`RaftNetwork::full_snapshot` call that holds it.

Settled while grilling
`resolved-01a21b92-...-snapshot-contents-format.md` (2026-11-30 and
2026-12-01).

Amended by `0015-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`:
the store now keeps each bundle as logged, so the stream sends one
document per bundle, followed by a metadata-only document for each
event stored in it, rather than one document per event with its
headers and body.

## Context

The checkpoint used to be every event, purge and config row
serialized with one `serde_json::to_vec`. Event bodies are bytes, so
JSON wrote them as arrays of decimal numbers (about 4x), and the
persisted copy, `StoredSnapshot`, was JSON-encoded a second time. The
whole store was held in memory, then sent in openraft's 3 MiB chunks,
each cancelled after 200 ms. The binary frame in `network/frame.rs`,
which ADR `0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`
introduced for `append`, also carried those chunks. It changed how a
chunk travelled, not what a checkpoint contains.

## Decision

- **Contents stay parsed events, purges and config.** Raw bundles
  are not retained after apply, and a follower could not rebuild the
  store from bundles alone, because dedup, TTL and evict entries and
  purges also shape it.
- **Each event is MIME.** Its stored headers are rendered in stored
  order (they are an ordered list of pairs, so order, duplicates and
  names survive), followed by `es-meta-log-index`, `es-meta-part`,
  `es-meta-ingested-at` and `es-meta-delete-after`, then the body
  verbatim. Events may hold arbitrary data and formatting. We chose
  this over a binary digest beside each part (the shape of the
  `network/frame.rs` frame) because the stream should read as plain
  HTTP-like messages rather than carry an intermediary frame.
- **The stream marks its own end.** The checkpoint itself stays
  internal to RAFT (CONTEXT.md, **Checkpoint**), but its transfer
  format is meant to be reused: a client subscription could begin by
  sending the store's current events as these documents and then
  carry on with live ones. Such a stream does not close after the
  current events, so closing cannot signal the end. Readers of the
  format MUST recognize the end document, which carries
  `es-meta-checkpoint-end-id` and the event count. A separate end
  document, rather than a flag on the last event, also covers a
  checkpoint with no events.
- **No persisted copy.** openraft discards the data that
  `build_snapshot` returns and keeps only its meta, so
  `build_snapshot` records only meta. `get_current_snapshot` opens the
  reader and takes `last_applied` and membership from inside its
  transaction. It does not stream, because it runs on the same task as
  `apply()`; `full_snapshot` streams.
- **Resume is per checkpoint id.** Every document carries
  `es-meta-checkpoint-id`. The follower stages records in batched
  commits and, on each connection, reports the id and last
  `(log_index, part)` it holds. The leader sends the rest if it still
  holds that checkpoint's reader. Otherwise it sends its own
  checkpoint from the start, and the new id in its header document
  tells the follower to discard its staging. A leader gives up on a
  checkpoint when a connection drops without moving the staged
  position; openraft starts a new checkpoint later. Installing swaps
  the staged rows in with one transaction.

## Consequences

- Resuming checkpoint A with rows from a newer view B would be unsafe:
  eviction, TTL and purges can delete rows anywhere between A and B,
  so the follower would keep rows that every other replica deleted.
- Resume must stay inside the `full_snapshot` call that holds A.
  openraft marks the follower as caught up to the `last_log_id` of the
  checkpoint it passed to that call; finishing A inside a call given B
  would make openraft skip the log entries between them.
- The WAL cannot be checkpointed past an open reader, so it grows
  while a transfer runs. Each follower being sent to holds one reader,
  and a reader lives no longer than its `full_snapshot` call.
- Catching up over a flaky connection no longer restarts from the
  first event after every drop.
- The chunked `install_snapshot` route and the snapshot frame in
  `network/frame.rs` are removed; openraft's `generic-snapshot-data`
  feature is on.
