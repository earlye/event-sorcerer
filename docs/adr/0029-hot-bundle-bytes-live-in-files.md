# Hot bundle bytes live in files

A member keeps the bytes of each bundle in one file per bundle, named
by its log index, and no longer in a blob column of `es_bundles`.
`es_bundles` keeps the metadata of a bundle (its unstored parts), and
`es_events` keeps its byte offsets, as before. A purge records the
ranges to overwrite in a member-local table, `es_pending_scrub`, and a
sweep overwrites them in the file after the transaction commits. The
archive of ADR 0027 is the cold tier of the same store: it packs hot
files into archive files and unlinks them.

> **Amended by ADR 0031 (2026-12-23).** A bundle's hot bytes are no longer
> always in its own file. `compact()` moves the surviving bytes of many
> bundles into one pack file, and a member-local table,
> `es_bundle_locator`, says where they are. Decisions 1, 3, 4, 5, 6 and 7 below
> say what changed.

Settled while grilling
`issues/resolved/resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
(2026-12-15).

## Context

ADR 0016 keeps each bundle as logged, in a blob of `es_bundles`, and
shreds a purged range by rewriting that blob in the purge's
transaction. That keeps large rows in the db, and a part's space cannot
be reclaimed without rewriting the whole blob. ADR 0027 already moves
the bodies of old bundles into files, so a member had two places that
bundle bytes could be, with a column that is sometimes `NULL`.

Making every bundle a file gives the store one representation. Rows in
the db are small and uniform, the bytes are files that a later change
can unlink or pack part by part, and the archive stops being a special
case of a column.

## Decision

1. **One hot file per bundle, named by log index.** A bundle's file is
   `<log_index>.bundle`, in a flat directory that belongs to the group.
   It holds exactly what ADR 0016 stored in the blob. `es_bundles`
   loses its `bytes` column. The file's name is its address, so no
   replicated column and no locator table says where it is. A group's
   `Storage` carries a `BundleStore`: an `fs` (write atomically, read a
   range, write a range in place, unlink, list) and the in-memory pins
   of decision 5. Like the group db's `io` and `name`, it is member
   local and never replicated, so members may keep their files on
   different media. `Storage::new` keeps the files in memory, which
   suits a db that is in memory too. The reference server puts them in
   `{storage-root}/{group}/bundles/`.

   Since ADR 0031 the name is the address only until the bundle is
   compacted. Its bytes are then in a pack file, `<uuid>.pack`, in the
   same directory, and `es_bundle_locator` says where.
2. **The file is durable before the commit that names it.** `apply()`
   writes a temporary file, syncs it, renames it into place and syncs
   the directory, and then inserts the `es_bundles` row, in the same
   transaction. The bytes are final only at the end of the entry's
   demux, because the parts' outcomes, the purges of the same entry
   and the retention for unstored parts all shape them (ADR 0016), so
   the file is written there, inside the transaction and before its
   commit, and not before the transaction begins. A committed row
   therefore always has its file, and a file can outlive a transaction
   that did not commit.
3. **A leftover file is harmless, and a sweep removes it.** A replay of
   an entry whose transaction was lost writes the same bytes to the
   same name, so the write is idempotent. The sweep unlinks a file that
   an applied bundle does not need: an incomplete write, a file above
   the last applied log index, a file of a bundle that has no
   `es_bundles` row (a purge deleted the row), and the hot file of a
   bundle that is archived. It runs when a db is opened and whenever
   the host calls `StateMachineStore::sweep_bundle_files`, and it holds
   the db while it works, so it cannot take the file of an entry that
   is being applied for an orphan. It also unlinks the hot file of a
   bundle that is packed, a pack file that no locator row refers to, and
   an incomplete pack write.
4. **A purge is recorded, then written to the file.** The purge's
   transaction inserts the ranges into `es_pending_scrub` (the table
   that ADR 0027 called `es_archive_shreds`, now for hot files too),
   whatever file holds the bytes, and a read applies the recorded
   ranges before it returns bytes, so a purged range is unreadable the
   moment the transaction commits. The sweep then overwrites the ranges
   with `0x55`, syncs, and deletes the rows. For a packed bundle the
   purge records offsets into the pack file and not into the bundle, so
   that the sweep needs no locator row. A bundle also leaves its
   pack when its row is deleted, when it is archived, or when a
   reapplied entry writes it again. Each records every byte of the
   bundle's segments, as offsets into the pack, for the sweep to
   overwrite. A crash between the commit
   and the sweep leaves the rows, and the sweep at the next open
   finishes the job. Overwriting a range again changes nothing.
   The guarantee is eventual and best-effort. A purge is made after
   sensitive data has already leaked, so it matters that the cleanup
   runs soon and not that it is atomic with the purge.
5. **A checkpoint pins the bundles it streams.** A checkpoint source
   opens its view, and with the db held pins every bundle that the view
   lists, and every pack file that the view's locator rows refer to, and
   keeps the pins until it is dropped. The sweep neither
   unlinks nor overwrites a pinned bundle's file and leaves its
   `es_pending_scrub` rows for a later sweep. The counts are in memory,
   because a pin matters only while a stream runs and a crash ends
   every stream, so a stored count could only go stale. A hard link and
   a link count were considered for this and are not needed: a pin
   works on every file system, and the bundle store has no second name
   for a file.
6. **Reads resolve a body in two steps, as before.** `resolve_bundle_bytes`
   reads the hot file and, if the bundle is archived
   (`es_archive_index`), the archive file, or, if it is packed
   (`es_bundle_locator`), the pack file, and applies the recorded
   ranges either way. A body is read as a range of its file, not as the
   whole bundle. A checkpoint carries the resolved bytes, and an install
   writes them as hot files and forgets the hot-file rows of
   `es_pending_scrub`, so a range recorded against an old file cannot
   reach a new one. An install also empties `es_bundle_locator` and
   forgets the pack files' rows of `es_pending_scrub`.
7. **The archive packs hot files.** An archive step reads an eligible
   bundle's hot file or pack file, writes the archive file as ADR 0027 describes,
   inserts the `es_archive_index` row in one transaction, and after the
   commit unlinks the hot file (unless it is pinned; the sweep finds
   it later). For a packed bundle there is no hot file, and the same
   transaction removes its locator rows. Nothing sets a column to
   `NULL`.

## Rejected alternatives

- **Share one file between the RAFT log and the store with a hard
  link.** It would leave a member one copy of each bundle, but it
  needs the log's payload in files, a `proposed/` to `accepted/`
  rename, and a rule for truncating the log, and it makes the link
  count of a file its reference count. The log's
  payload stays in turso for now. A member holds two copies, one in
  the log and one in a file, with the lifetimes ADR 0016 describes.
  `issues/issue-01a27d32-331d-7a9f-853c-31b80d54d033-file-backed-raft-log.md`
  takes it up. Naming the file by log index leaves room for it.
- **Two shapes, exploded and compact, chosen by a caller hint.** There
  is one shape: one file per bundle. Splitting a bundle into a file
  for each part, or packing many bundles into one file, needs a locator
  from `(log_index, part)` to `(file, offset, length)` that is member
  local, because members would otherwise hold different values in a
  replicated table. The archive was then the
  one pack. ADR 0031 has since added pack files and that locator, and
  no file for each part.
- **Scrub inside the purge's transaction.** The transaction cannot
  undo a file write. A scrub before the commit destroys a live event's
  bytes if the transaction rolls back, and one after it, with nothing
  recorded, leaves the bytes readable after a crash.
- **Write the file before the transaction begins.** The bytes are not
  final until the entry's parts have all applied (decision 2).

## Consequences

- **A file write is inside `apply()`.** ADR 0027 kept `apply()` away
  from files so that a slow or failing file could not become a poison
  pill. The hot tier cannot keep that rule: a bundle's bytes have to be
  durable before its row commits, and a chain purge's last chunk
  reads the progress events of earlier entries. A write or read that
  fails makes `apply()` fail, as a failing db write does. This is a
  carve-out from the rule that anything which takes part in a bundle's
  atomicity lives inside the transaction, which the issue recorded:
  the file is outside SQL, and the leftover that a rollback causes is
  collected, not rolled back.
- **A member holds each bundle twice until the log moves to files.**
  The log's copy lives until compaction and the store's until the last
  event in the bundle is purged.
- **The cost per bundle is one file create, two syncs and one rename.**
  There is no batching. A thousand small events in one bundle are one
  file, so the cost lands on bundles and not on events.
- **A checkpoint install that rolls back can leave overwritten
  files.** An install writes the staged bundles over files of the same
  log index before its transaction commits, so a rollback leaves rows
  that describe the old state beside files that hold the checkpoint's
  bytes. The follower installs again.
- **A member whose db is durable and whose `fs` is in memory loses
  every body at a restart.** `Storage::with_bundle_fs` is how a host
  gives the files a home. Opening a db fails if the sweep cannot list
  the directory.
- **Space is reclaimed per bundle.** A bundle's file is unlinked when
  its last event is purged and its unstored retention has passed. A
  part inside a live bundle is overwritten, not freed, until the bundle
  is compacted (ADR 0031). An archive file, as before, is never
  rewritten.
- **A db from before this change is refused as an older layout**, with
  no migration, because nothing is deployed (the same stance as
  ADR 0026, decision 7). It has `es_archive_shreds` and an `es_bundles`
  with a `bytes` column.
- **`es_pending_scrub` is where an admin UI will read the backlog of
  purges** that have not reached the files.
  `issues/issue-01a27d32-331b-765c-9952-495119eae23c-admin-read-es-pending-scrub.md`
  adds that read.
