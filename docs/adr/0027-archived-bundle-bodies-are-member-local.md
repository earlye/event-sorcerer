# Archived bundle bodies are member-local

A member can move the whole body of an old bundle out of its hot file
into an append-only archive file. It moves bytes and
never rows: `es_events` is untouched, no replicated column says which
file holds a body, and `apply()` never reads an archived body. Which
bundles are archived, when, and where the files live are choices of the
member.

> **Amended by ADR 0029 (2026-12-15).** The hot tier is now a file per
> bundle, not the `es_bundles.bytes` column, and `es_archive_shreds` is
> now `es_pending_scrub`, which also records the purges of hot files.
> Decisions 3, 4, 5 and 7 below say what changed.

> **Amended by ADR 0031 (2026-12-23).** A hot body can also be in a pack
> file that `compact()` wrote. The archive step rebuilds such a bundle
> from its pack, and in the transaction that inserts the
> `es_archive_index` row it removes the bundle's `es_bundle_locator` rows
> and records its bytes in the pack in `es_pending_scrub`. `compact()`
> refuses an archived bundle.

## Context

A never-TTL event is kept forever, and its body stays in the hot db
file, which grows without bound. An operator wants such bodies on cold
storage while the rows that dedup, links and reads filter on stay hot.

Deleting the rows would be wrong. Gate 2 dedup is `ON CONFLICT (id) DO
NOTHING` against the live rows, so a member that had archived rows and
one that had not would answer it differently for the same entry. A
column that names the file that holds a body would be wrong for the
same reason: members that archive on different schedules would hold
different values for the same event, in a table whose other columns
must not differ. So archival is a physical-placement choice only, and
nothing replicated depends on it.

## Decision

1. **Whole bundles move, and only when nothing in them can expire.**
   ADR 0016 keeps each bundle as logged, so a bundle is archived whole
   or not at all. A bundle is eligible when its body is hot, no live
   event in it has a TTL (every event is never-TTL or a tombstone, and a
   purged event has no row), it keeps no unstored parts, and every event
   in it was stamped by the leader (`es-ingested-at`) at least
   `archive_after` ago, by this member's clock. A bundle with a live
   TTL'd event stays hot until that event expires, so archival never
   lengthens the life of an event that has one.
2. **`archive_after` is a per-member storage setting.** It is an ISO 8601
   duration (ADR 0026). `null` or no value means that the member archives
   nothing, and that is the default. It is not group configuration. The
   time is counted from the leader's `es-ingested-at` stamp on the
   bundle's events, compared with the member's own clock when the step
   runs. "Already projected" is therefore a grace period, not a cursor
   registry, and relies on `vision.md`'s rule that projectors stay ahead
   of TTL.
3. **One file per run.** `archive-<first_log_index>-<last_log_index>.bundles`
   holds records of `log_index`, `length` and the stored bytes, then a
   footer that maps each `log_index` to its record's offset. The step
   writes the file under a temporary name, syncs it, renames it, and
   syncs the directory. Then, in one transaction, it inserts
   `(log_index, file)` into `es_archive_index` for each archived bundle,
   and after the commit it unlinks the bundle's hot file (a file that a
   checkpoint is streaming stays until a later sweep). Before that
   transaction it checks each bundle again, because a purge may have
   changed it since it was read. One that changed stays hot, and its
   record in the file is overwritten. A crash before the transaction leaves a file that
   nothing refers to, holding a copy of bodies that are still in the db.
4. **`es_archive_index` and `es_pending_scrub` are member-local.** They
   are not in a checkpoint. A checkpoint carries the resolved bytes of
   every bundle, and a checkpoint install writes them as hot files and
   empties `es_archive_index`.
5. **Reads resolve a body in two steps.** `event_store::resolve_bundle_bytes`
   reads the archive file if the bundle has an `es_archive_index` row,
   and the hot file otherwise, and then applies pending purges. Every
   read of a bundle's bytes goes through it: reads of events, `links_to`, the checkpoint export, and the
   bundle listing. A missing or unreadable file is an error to the
   caller. The member does not substitute an empty or shredded body.
6. **`apply()` reads bodies only from the entry that it is applying.** A
   body read inside `apply()` could be slow, could fail, and would
   differ between members that archived at different times. One place
   did read an earlier entry: when its last chunk applies, a chain purge
   sums the `deleted` counts in its progress events. A bundle that holds
   a progress event of an ongoing purge (one with a row in
   `es_evict_purges`) is therefore not eligible. It becomes eligible
   after the purge completes. A test applies a whole chain purge, with
   dedup and links, over bundles that are marked archived in files that
   do not exist.
7. **A purge of an archived body is recorded, then written to the file.**
   A chain purge or a TTL chunk can still delete an event whose body is
   archived: a TTL recalculation can give a never-TTL event a deadline.
   The purge runs inside `apply()`, which must not touch an archive file. It
   inserts the event's range into `es_pending_scrub`. A read applies
   those ranges before it returns the bytes, so the range is unreadable
   through the store as soon as the transaction commits. The
   `archive::sweep_shreds` step then overwrites the ranges in the file
   with the shred byte `0x55`, syncs, and removes the rows. `archive::run`
   sweeps first. If a purge deletes the last event of an archived bundle,
   the `es_bundles` row and its `es_archive_index` row go, and the
   pending ranges stay until the sweep.

## Rejected alternatives

- **Delete the rows of archived events.** It changes dedup on the
  members that archive.
- **Record the generation in `es_events`.** It puts a member-specific
  value in a replicated table.
- **Split a mixed bundle and archive its never-TTL parts.** It needs a
  second representation of `es_bundles.bytes`, against ADR 0016.
- **A cursor registry that says when every projector has consumed an
  event.** It needs subscriber state, and one consumer that stops
  would block archival for ever.
- **Restore an archived body into the hot column when it is purged.**
  The purge would read the file inside `apply()`. It would also leave the
  unshredded bytes in the file.
- **Overwrite the file inside `apply()`.** A failed write would make
  `apply()` return an error, which is a poison pill.

## Consequences

- **Cold storage guarantees nothing more than a delete does.** Old bytes
  can survive in the file until the sweep runs, and in the copies of a
  file that an operator made before it. The sweep interval is the
  window. A shred of a hot row has the same limits (CONTEXT.md,
  **Shred**).
- **A member that loses an archive file cannot serve those bodies.** It
  can still apply, since `apply()` never reads them. Reads and the
  checkpoint export fail for those bundles until the file is restored or
  the member is wiped and rebuilt from a checkpoint.
- **A member with no `archive_after` can still read.** A member whose
  setting was turned off keeps reading bodies that earlier runs moved.
- **Nothing schedules the archive step yet.** `StateMachineStore::archive`
  is the entry point, and the host decides when to call it. The reference
  server does not set an archive directory. The scrub sweep is scheduled:
  `EventSorcererNode` runs `sweep_bundle_files` every few seconds
  (ADR 0029).
- **The db has two more tables.** A db from before this change is
  refused as an older layout, with no migration, because nothing is
  deployed (the same stance as ADR 0026, decision 7).
