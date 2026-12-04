# Raw MIME bytes are not retained after apply

## Context

Raised on 2026-11-30 while grilling
`resolved/resolved-01a21b92-7472-768d-af12-07e626c06a5c-snapshot-contents-format.md`.

`demux::apply_bundle` parses each bundle into events and stores, per
event, its headers as a JSON-encoded ordered list of pairs plus its
body. The module doc of `event-sorcerer-sdk/src/storage/state_machine.rs`
says that nothing retains the raw multipart message after
apply, because the RAFT log already holds the stamped bundle. The log's
copy disappears when the log is compacted.

Rendering a stored event back to MIME keeps header order, duplicates,
names and the body bytes, but loses the original whitespace and line
folding. The user considers losing the raw bytes likely unintended:
events should be able to hold arbitrary data and formatting.

ADR 0011 streams checkpoints as rendered MIME documents and does not
depend on this issue. If raw bytes are retained, a checkpoint could
send them verbatim instead of rendering them.

Open questions:

- Retain the raw bytes per part, per bundle, or both?
- How does this interact with
  `issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`,
  which proposes storing bundle bytes as files?
- What does crypto-shredding or purge do to retained raw bytes?

## Relevant files

- `event-sorcerer-sdk/src/storage/demux.rs` — `apply_bundle`,
  `store_event`.
- `event-sorcerer-sdk/src/storage/event_store.rs` — `StoredEvent`,
  `es_events` schema.

## Grill Log

### 2026-12-04

- Finding: the RAFT log does not hold the client's bytes either.
  `submit_bundle` (`node.rs:406–431`) decodes the submission, stamps
  `es-ingested-at`/`es-governing-ttl`, and re-encodes it with
  `bundle::encode`: names lowercased, values trimmed, folds joined,
  preamble/epilogue dropped, a fresh boundary, and an unwrapped event
  wrapped. Part bodies survive byte-identical.
- Q: Where are the raw bytes preserved first? — A: The leader stops
  re-encoding. It only prepends its own generated headers to the bytes
  that the client sent, appends that to its log immediately, and then
  seeks quorum. The submit path rejects with 400 Bad Request any
  header name that is not lowercase, and any incorrect
  `content-length`, so that prepending is enough to keep the bytes
  byte-identical. The current re-encoding keeps header intent, so it
  was not wrong, only lossy.
- Q: Crypto-shredding of the retained bytes? — A: Not needed in the
  foreseeable future, but medical-record use cases would need it.
  Tracked as `issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`,
  committed in this PR.
- Q: What exactly does the submit path reject with 400? — A: (1) Any
  header name that is not lowercase, in the outer headers or in any
  part; values are not checked. (2) A part whose `content-length`, when
  present, differs from its body length. `content-length` is not
  required: bundles are delimited by boundaries, and requiring it would
  break existing clients. It is checked because ADR 0011 checkpoint
  documents and ADR 0012 WebSocket frames are delimited by
  `Content-Length`, so a wrong one in stored raw bytes would break
  those streams. (3) A client-supplied `es-ingested-at` or
  `es-governing-ttl`: the leader now prepends these instead of
  overwriting, so a client copy would survive as a duplicate.
  Cluster-generated bundles (eviction chunks, bootstrap) still enter
  through `submit_bundle` as parsed values and are still encoded.
- Q: What does the store keep once the log is compacted? — A: The whole
  stamped bundle, in a new `es_bundles` table keyed by `log_index`,
  written by apply. Each `es_events` row points into it with its
  part's byte range. A purge (TTL or chain) overwrites that range with
  a fixed byte in the same transaction that deletes the row, and the
  `es_bundles` row is deleted once no `es_events` row points into it.
  Every member applies the same purges, so no member makes a local
  choice. Rejected alternative: per-event `raw_headers` column, which
  loses the bundle-level bytes (outer headers, preamble, epilogue).
  Shredding cannot happen in `es_raft_log` itself, because a follower
  that catches up by replication would apply different bytes. Turso
  rewrites pages, so the overwrite leaves the same residual copies
  (WAL, free pages) as a `DELETE`; crypto-shredding is still the only
  route that covers the log before compaction and checkpoint sends
  already running.
- Q: Does `es_events` keep its `body` column? — A: No. It drops
  `body` and reads the body from its range in `es_bundles`, so the
  bytes are stored once.
- Q: What happens to the bytes of parts that never become `es_events`
  rows (control parts, rejected parts in a non-atomic bundle, skipped
  duplicates)? — A: A group config setting decides; keeping them
  verbatim is useful for debugging. Shape: one duration key (for
  example `unstored-part-retention-ms`), clamped by the governing TTL.
  If it is absent, those ranges are shredded at apply, and a bundle in
  which no part became an event gets no `es_bundles` row. If it is
  set, `es_bundles` gets `unstored_delete_after` = `es-ingested-at` +
  duration; when that passes, TTL eviction shreds every range that no
  live `es_events` row covers. An `es_bundles` row is deleted once it
  has no live events and its `unstored_delete_after` has passed. The
  setting applies from the log index of the `group.configured` entry
  that sets it, so every member decides the same way.
