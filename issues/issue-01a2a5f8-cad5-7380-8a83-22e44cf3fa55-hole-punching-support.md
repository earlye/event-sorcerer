# Reclaim dead space in bundle files by punching holes

## Context

Raised on 2026-12-23 during the grill of
`resolved/resolved-01a27d32-331c-71c1-bdac-8f96ceb39e04-explode-compact-and-locator-table.md`.

A purge overwrites a dead part of a bundle file with `SHRED_BYTE` (`0x55`), so the content
is destroyed but the file keeps its full size on disk. Punching a hole (`fallocate` with
`FALLOC_FL_PUNCH_HOLE` on Linux, `F_PUNCHHOLE` on macOS) would free the space of the dead
range while keeping the file length and every offset unchanged. That needs no locator table,
and checkpoints and the archive could keep reading whole bundle files.

The owner's view of how the two approaches relate:

- `explode()` and `compact()` are still good for systems that do not support hole punching.
- `compact()` in particular can append files together, which keeps the overhead of
  filesystem blocks to a minimum. Hole punching cannot do that, because it only frees whole
  blocks and does nothing about the partly used last block of a small file.
- `explode()` probably has less utility in general.

`explode()` was not built. `compact()` was, and it packs across bundles
(`docs/adr/0031-compact-packs-survivors-across-bundles.md`). A compacted bundle has a locator
table, so hole punching would have to apply to pack files too.

## Open points

- A punched range reads as zeros, not `0x55`. The doc comment on `SHRED_BYTE` says that one
  fixed value keeps members' stored bytes identical after the same purges. Members whose
  filesystems have different block sizes, or that lack hole punching, must still read the
  same bytes. It has not been checked what depends on the `0x55` value.
- Only the whole blocks inside a dead range can be freed. The edges of the range still need
  to be overwritten.
- Members need a way to carry on with plain overwriting where the filesystem rejects the
  call.

## Relevant files

- `event-sorcerer-sdk/src/storage/bundle_files.rs:104@22bfc91` — `scrub`, which writes the filler.
- `event-sorcerer-sdk/src/storage/archive.rs` — `sweep_pending`, which drives the scrub for
  both hot and archive files.
- `event-sorcerer-sdk/src/storage/event_store.rs:275@22bfc91` — `SHRED_BYTE`.
