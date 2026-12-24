# `compact()` packs surviving bytes from many bundles into one file

A member's `compact()` step appends the surviving bytes of many bundles into a
shared pack file and records where they went in a member-local locator table.
There is no `explode()` step that writes one file per part.

One file per bundle costs at least one partly used filesystem block per bundle,
and a purge overwrites dead bytes without freeing them. Packing across bundles
addresses both.

## Considered options

- **Explode a bundle into one file per part.** Each file takes at least one
  block, so small parts would use more disk than the bundle did.
- **Compact within one bundle only.** It reclaims dead bytes but does nothing
  about block overhead.
- **Leave packing to the archive (ADR 0027).** The archive moves whole bundles,
  dead bytes included, and only bundles in which nothing can expire.

Punching holes is tracked separately. `compact()` remains the way to reclaim
space on filesystems that cannot punch holes, and to reduce block overhead.

## Decision

`compact()` takes the names of bundle files and pack files and writes one new pack file,
`<uuid>.pack`. It holds the db while it works, as a sweep does, so that no `apply()`, purge or
checkpoint runs between its reads and its commit. It writes the pack durably, replaces the
locator rows in one transaction, and then, with the db held again, unlinks the input files that
no row needs. A file that is missing,
pinned by a checkpoint or archived refuses the whole call.

A survivor is any byte that is not in a run of at least 64 bytes of `0x55`. Compaction finds the
runs in the resolved bytes, so it leaves out every such run, whether a purge shredded it or it was
real content. Leaving out real content loses nothing, because a read fills the gap with the same
byte. A shorter run stays in the pack, because a locator row would cost more than it saves.

`compact()` reads no clock. A deadline that has passed shreds nothing, so an event or an
unstored part that is past its deadline stays until its TTL chunk applies. Dropping it on the
member's own clock would make that member's reads and checkpoints differ from the others', and a
clock that runs ahead would destroy live data.

## Consequences

- `apply()` and checkpoints wait while a compaction reads and writes. A very large list of
  files makes that wait long.
- A pack is built in memory before it is written.
- A db from before this change lacks `es_bundle_locator` and is refused as an older layout,
  with no migration, because nothing is deployed.
