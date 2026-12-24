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
