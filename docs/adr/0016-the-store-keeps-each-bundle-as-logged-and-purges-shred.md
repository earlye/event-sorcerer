# The store keeps each bundle as logged, and purges shred

The leader no longer re-encodes a client's submission. It prepends its
stamp headers, `es-ingested-at` and `es-governing-ttl`, to the bytes
that the client sent and proposes the result. `apply()` writes those
bytes, as logged, to a new table, `es_bundles`, keyed by log index.
Each `es_events` row points into its bundle by byte range and has no
`body` column of its own. When a TTL or chain purge deletes an event,
it overwrites the event's range in its bundle with a fixed byte in the
same transaction. We call that overwrite *shredding*. A bundle row goes
once no event is stored in it and its retention for unstored parts has
passed or is unset.

Settled while grilling
`issues/resolved/resolved-01a23226-50a9-7220-a3d2-0fcd0406c803-retain-raw-mime-bytes.md`
(2026-12-04).

> **Amended by ADR 0028 (2026-12-15).** The bytes of a bundle are now a
> file named by its log index, not a blob of `es_bundles`, and a purge
> records the range in `es_pending_scrub` in the purge's transaction
> while a sweep overwrites it in the file afterwards. Reads apply the
> recorded range at once, so a purged range is unreadable from the
> commit on. The rest of this ADR stands.

## Context

`submit` used to decode a submission, stamp it, and encode it again.
The encoder lowercases names, trims values, joins folded lines, drops
the preamble and epilogue, picks a fresh boundary, and wraps an
unwrapped event. Part bodies survived, but nothing kept the message
that the client sent: not the RAFT log, and not the store, which
copied each body into its event row and kept the parsed headers as
JSON. Once compaction passed an entry, the original bytes were gone on
every member.

## Decision

- **The submit path keeps the client's bytes.** A submission that the
  log could not keep as sent is refused with a 400 before it is
  proposed: a header name that is not lowercase, in the outer block or
  any part (values are not checked); a part whose `content-length`,
  when present, does not match its body; and a client-supplied
  `es-ingested-at` or `es-governing-ttl`, which would otherwise
  survive beside the leader's own. `content-length` stays optional,
  because parts are delimited by boundaries. It is checked because
  checkpoint documents (ADR 0011) and WebSocket frames (ADR 0012) are
  delimited by `Content-Length`, so a wrong one in stored bytes would
  break those streams. Bundles that the cluster generates (eviction
  chunks, bootstrap) still enter through `submit_bundle` and are
  encoded.
- **`es_bundles` holds each bundle once.** Its row is the entry's
  bytes as logged. An `es_events` row holds its part's start, the
  start of its body and its end as offsets into that row, and keeps
  its parsed `headers` JSON. Reads take the body from the range; the
  HTTP and WebSocket reads render the same filtered headers as before.
  An event that `apply()` writes itself, such as a chain purge's
  progress tally, has no bytes in the log entry, so `apply()` appends
  its part after the logged bytes in the same row.
- **Purges shred.** A TTL chunk or a chain purge chunk reads the
  ranges of the rows it is about to delete, overwrites them with the
  byte `0x55`, and deletes the rows, all in one transaction. Every
  member applies the same chunks, so every member shreds the same
  bytes. SQL has no function that overwrites part of a blob, so the
  overwrite reads the row into memory, changes it, and writes it back.
  Shredding never touches `es_raft_log`: a follower that catches up
  from the log must apply the bytes that the leader applied. A chunk
  can delete an event stored earlier in its own entry, whose row
  `apply()` has not written yet. `apply()` then overwrites that range
  as it writes the row, whatever the retention for unstored parts
  (below), which covers only parts that never became events.
- **Parts that never become events** (control parts, projection
  writes, parts rejected in a non-atomic bundle, duplicates, and every
  part of an atomic bundle that a rejection rolled back) are governed
  by the group config key
  `unstored-part-retention`, clamped by the bundle's governing
  TTL. When it is unset, `apply()` shreds their ranges as it writes the
  row, and a bundle in which no part was stored gets no row at all.
  When it is set, the row records `unstored_delete_after`, which is
  `es-ingested-at` plus the retention, and the ranges to shred. The TTL
  chunk that runs once that time has passed shreds those ranges, or
  deletes the row if no event is stored in it. The value read is the
  one in force when the entry is applied, so every member decides
  alike.
- **Checkpoints send bundles.** After the header document, the stream
  sends one document per `es_bundles` row, whose body is the stored
  bytes verbatim, shredded ranges included. Each is followed by a
  metadata-only document for each event stored in it. The receiver
  rebuilds an event's headers by parsing its range. The end document
  also counts bundles. This amends ADR 0011, under which a checkpoint
  sent each event's headers and body and "raw bundles are not
  retained after apply".
- **Old databases are refused at open.** A layout probe for the new
  columns and tables fails on a database written before this change,
  and opening it fails with the existing message that says to delete
  the db. There is no migration.

We rejected a per-event `raw_headers` column. It would keep each
part's header block but lose the bundle's own bytes: the outer
headers, the boundary, the preamble and the epilogue.

## Consequences

- Shredding gives the same physical guarantee as `DELETE`, no more:
  turso rewrites pages, so the old bytes can survive in the WAL and in
  free pages. Copies also survive in the RAFT log until compaction,
  in checkpoint staging, and in a checkpoint send that began before
  the purge (CONTEXT.md, **Chain purge**). Only crypto-shredding would
  cover those; it is tracked in
  `issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`.
- A bundle row lives as long as its longest-lived event. A part that
  has been shredded costs its bytes in that row until then.
- With the retention set, every entry with an unstored part writes a
  row, a TTL chunk included, since its own part is never stored. Each
  such row is due once its retention passes, so the TTL loop proposes
  about one extra chunk per retention period while the group is
  otherwise quiet.
- A row that holds a shredded range no longer parses as a bundle, and
  the parts that `apply()` appended are outside the logged message.
  The ranges are therefore stored, in `es_events` for events and in
  `es_bundles.unstored_ranges` for unstored parts, rather than found
  by parsing the row again.
- A member must be wiped and rejoin to upgrade, because its database
  has the old layout.
