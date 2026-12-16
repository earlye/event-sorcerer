# Move the RAFT log's payload to file-backed storage

## Context

Spun out of the 2026-12-15 grill of
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
That issue moves `es_bundles` bytes into one file per bundle but leaves
`es_raft_log.payload` as a BLOB in turso. A member then holds each
bundle twice, once in the log and once in a file, with different
lifetimes: compaction removes the log's copy, per-event TTL removes the
store's. This issue moves the log's payload to files as well, so the log
and the store can share one physical copy, and so the log table has no
large BLOB rows.

## Scope

- Store each log entry's payload as a file, with the log table holding
  metadata.
- Share one file between the log and the store through a hardlink. The
  bundle file from the parent issue is already named by log index, so
  nothing needs renaming. TTL unlinks the store's name, compaction
  unlinks the log's, and the blocks are freed when the last name goes.
  `st_nlink` is the reference count.
- Extend the `fs` trait with hardlink and link-count operations. They
  were left out of the parent issue because nothing outside the log
  needed them. Checkpoint capture uses the pin counter instead.
- Stage entries in a `proposed/` directory and move them to `accepted/`
  by atomic rename when RAFT accepts them.

## Open questions

- Does `proposed/` → `accepted/` survive log truncation? A new leader
  can truncate uncommitted entries, and the proposed files behind them
  need collecting without racing a concurrent propose that reuses an
  index.
- Can the metadata database and the file set be captured consistently
  for a snapshot without quiescing `apply()`? Hardlinking is cheap but
  not instantaneous, and the database dump is a separate step. The
  ordering that makes the pair consistent is unresolved.
- Scrubbing writes in place, so a hardlinked snapshot sees the scrub as
  well. That suits leaked data but means a snapshot is not frozen
  content; decide whether that is acceptable.
- Which filesystems the `fs` trait must support, given that object
  stores have no atomic rename or hardlinks and Windows has different
  rules for unlinking open files.

## Relevant files

- `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — the parent issue, including the lifetime problem and why hardlinks
  resolve it.
- `event-sorcerer-sdk/src/storage/log.rs` — the log's entry storage.
- `issues/resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — raw bytes as the entry payload and the rejected pointer design.
- `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`
  — the stored copy and the shred.
