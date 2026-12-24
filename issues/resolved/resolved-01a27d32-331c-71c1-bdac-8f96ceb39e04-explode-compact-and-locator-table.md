# `compact()` and the member-local locator table

## Context

Spun out of the 2026-12-15 grill of
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
That issue stores each bundle as one file named by log index and leaves the byte offsets
in `es_events`. A purge overwrites a dead part with `0x55` but does not free its space, and
every bundle file costs at least one partly used filesystem block.

This issue was first written as `explode()` (one file per surviving part) plus `compact()`
(the inverse). The 2026-12-23 grill changed it: there is no `explode()`, and `compact()`
packs across bundles. See `docs/adr/0031-compact-packs-survivors-across-bundles.md`.

## Decided scope

- **`compact()`** is an SDK API. It takes a list of file names (bundle files and pack
  files), writes all of their surviving bytes into **one** new pack file, repoints the
  locator rows, and removes the old files. Naming a pack as input reclaims space that was
  purged after it was packed.
- **All or nothing.** If any named file is missing, pinned by a checkpoint, or archived,
  nothing changes, and the error says which file and why.
- **Survivors** are every byte of the original bundle that is not in a run of 64 or more
  `0x55` bytes, which includes the message envelope and unstored parts that are still
  retained. An applied purge leaves such a run; one that was real content is left out too,
  and reads back the same. `compact()` reads no clock: expired events and unstored parts
  are dropped only once their TTL chunk has applied.
- **Offsets stay in `es_events`.** They describe positions in the original bundle bytes,
  which are the same on every member. A compacted bundle is rebuilt on read: surviving
  segments at their original offsets, `0x55` in the gaps.
- **Locator table**, member-local: `(log_index, start, len) → (pack file, offset)`, plus
  whatever is needed to know the original length of the bundle. There is no `part_no`.
  It is not replicated and not in a checkpoint. A checkpoint install clears it.
- **Crash safety**: write the pack under a temporary name, sync, rename, update the
  locator rows in one transaction, then remove the old files. Leftovers are collected by
  the sweep. It runs outside `apply()`.
- **Purges** of bytes that are in a pack are applied to reads at once and overwritten in
  the pack by the sweep, as for bundle files and archive files.
- **Pins**: a file that a checkpoint is streaming is not removed until the pin is released.
- **Archive**: when a compacted bundle is archived, the archive step rebuilds it, moves it,
  and drops its locator rows.
- **Reference server**: `POST /cluster/:group/compact` with a JSON body
  `{"files": [...]}`. It compacts only the member that receives the request.

## Out of scope

- `explode()`.
- Running `compact()` automatically, and any eligibility thresholds. It is explicit at
  first.
- An endpoint that lists files. An admin who can call `compact` can see the files.
- Punching holes:
  `issue-01a2a5f8-cad5-7380-8a83-22e44cf3fa55-hole-punching-support.md`.

## Relevant files

- `event-sorcerer-sdk/src/storage/bundle_files.rs` — bundle files, pins, scrub.
- `event-sorcerer-sdk/src/storage/event_store.rs` — `resolve_bundle_bytes`, tables, shred.
- `event-sorcerer-sdk/src/storage/archive.rs` — the archive, the sweep of pending scrubs,
  and `collect_orphans`.
- `event-sorcerer-sdk/src/storage/checkpoint.rs` — export and install of bundle bytes.
- `api/src/routes/admin.rs` — the admin routes of the reference server.

## Grill Log

### 2026-12-23

- Q: Is freeing disk space the goal, and would punching holes replace `explode()`,
  `compact()` and the locator table? — A: Hole punching is tracked separately. `explode()`
  and `compact()` remain useful on systems without hole punching. `compact()` in particular
  can append files together to keep block overhead low. `explode()` probably has less
  utility.
- Q: Should `compact()` append parts from many bundles into one file? — A: Yes. Pack across
  bundles and do not build `explode()`.
- Q: Can the offsets stay in `es_events`? — A: Yes, with bundles rebuilt on read and a
  locator that maps byte ranges.
- Q: When does `compact()` run? — A: At first it is an API that the SDK provides,
  triggerable from the reference server. Nothing runs it automatically.
- Q: What does the request look like? — A: The proposed route is fine. Listing files is out
  of scope, because an admin who triggers this has enough access to see them.
