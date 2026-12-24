# `explode()`, `compact()` and the member-local locator table

## Context

Spun out of the 2026-12-15 grill of
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
That issue stores each bundle as one file named by log index and leaves
the byte offsets in `es_events`. Two operations were raised there and
deliberately not built:

- **`explode(file, db)`**: takes a bundle file and a database
  connection, writes one file per part that is still referenced, repoints
  the entries that referred to the bundle, then unlinks the bundle file.
  Unreferenced parts are skipped. This is what lets a single part's
  space be reclaimed on its own TTL expiry.
- **`compact()`**: the inverse. It takes a set of exploded files,
  writes one pack file, and repoints the entries.

Both are the same shape of operation: write new files, repoint rows in
one transaction, unlink the old files.

## What this needs

- **A member-local locator table**, roughly
  `(log_index, part_no) → (file, offset, len)`. `es_events` then keeps
  only the address `(log_index, part_no)`, and the offset columns move
  out of it. Pointers must not stay in `es_events`: they would differ
  between members that exploded at different times, which breaks the
  rule that replicated state does not depend on local layout (see
  `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`
  for the same class of defect).
- **A trigger for `explode()`**: the log has compacted past the entry
  and at least one part is dead or unreferenced. Earlier, the exploded
  files would be a second copy of live parts while the log still holds
  the bundle.
- **Crash safety**: write the new files to a temporary directory and
  fsync, update the locator rows in one transaction, then unlink the old
  file. Name everything by log index so leftovers are collected
  deterministically. It runs as a local background task, outside
  `apply()`.
- **A one-way or damped policy for `compact()`**, so a bundle does not
  alternate between shapes. Merging parts across bundles is the archive's
  job (ADR 0027, `resolved-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`),
  so `compact()` here stays within one bundle at most.
- **A compacted pack is not the signed original**: it holds only the
  surviving parts, so it cannot reproduce the exact message the client
  sent.
- It interacts with the pin counter: an exploded or compacted file that
  a checkpoint has pinned is not unlinked until the pin is released.

## Relevant files

- `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — the parent issue and its Decided scope.
- `docs/adr/0027-archived-bundle-bodies-are-member-local.md` and
  `event-sorcerer-sdk/src/storage/archive.rs` — the archive, which
  already repoints rows to files for cold bundles.
- `issues/resolved/resolved-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`
  — cross-bundle packing.
- `event-sorcerer-sdk/src/storage/event_store.rs` — the `es_events`
  offset columns that move.

## Grill Log

### 2026-12-23

- Q: Is freeing disk space the goal, and would punching holes replace `explode()`, `compact()`
  and the locator table? — A: Hole punching is tracked separately in
  `issue-01a2a5f8-cad5-7380-8a83-22e44cf3fa55-hole-punching-support.md`. `explode()` and
  `compact()` remain useful on systems without hole punching. `compact()` in particular can
  append files together to keep block overhead low. `explode()` probably has less utility.
- Q: Should `compact()` append parts from many bundles into one file? — A: Yes. Pack across
  bundles and do not build `explode()` (`docs/adr/0031-compact-packs-survivors-across-bundles.md`).
- Q: Can the offsets stay in `es_events`? — A: Yes. They describe positions in the original
  bundle bytes, which are the same on every member. A compacted bundle is rebuilt on read, with
  `0x55` in the gaps. The member-local locator maps byte ranges,
  `(log_index, start, len) → (pack file, offset)`, so there is no `part_no`.
- Q: When does `compact()` run? — A: At first it is an API that the SDK provides, triggerable
  from the reference server, perhaps as `POST .../compact/{file};{file};{file}`. Nothing runs
  it automatically.
