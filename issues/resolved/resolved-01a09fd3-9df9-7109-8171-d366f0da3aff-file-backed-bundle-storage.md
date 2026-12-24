# File-backed bundle storage — hot bundle bytes live in files

## Decided scope

Decided in the 2026-12-15 grill (see the Grill Log). This issue
**moves a bundle's bytes out of the `es_bundles` table and into one
file per bundle**, named by log index. The motivations are that large
BLOB rows leave the turso database (rows become uniformly small), that
a part's bytes can later be reclaimed without rewriting a BLOB, and
that `explode()` / `compact()` and the RAFT-log move (follow-ups below)
become possible without a schema change.

**Built here:**

- **Hot tier.** `apply()` writes each bundle's bytes (the logged
  message plus what `apply()` appends) to one file per bundle in a flat
  per-group directory, named by log index. `es_bundles` keeps its
  metadata and loses the bytes column. `es_events` keeps its offsets
  (every member stores the same bytes in one layout, so the offsets are
  the same everywhere and remain replicated state).
- **Write order.** Write a temporary file, fsync it, rename it into
  place and fsync the directory, all before the SQL transaction
  commits. The grill proposed doing this before the transaction began;
  the implementation does it inside `apply()`'s transaction, at the end
  of the entry's demux, because the bytes are final only once every part,
  purge and retention rule has applied (ADR 0029). The commit still
  comes after the durable file. A crash before the commit leaves a file
  with no rows; replaying `apply()` for that index writes identical
  bytes, so the write is idempotent. One file create and two fsyncs per
  bundle, no batching.
- **Sweep schedule.** A purge reaches the files when the sweep runs.
  Each node runs it every few seconds and when the db opens
  (`BUNDLE_SWEEP_EVERY` in `node.rs`).
- **Orphan collection at startup.** Unlink a bundle file that no
  `es_events` row references, and any file whose log index is above the
  last applied index (apply rewrites it on replay).
- **Cold tier is the existing archive.** ADR 0027's archive packs cold
  bundles into append-only archive files. It now packs hot bundle files
  and then unlinks them, where it used to null a column.
  `resolve_bundle_bytes` tries the hot file, then the archive.
- **One scrub table.** `es_archive_shreds` generalizes to a
  member-local `es_pending_scrub`, covering hot files as well as
  archived records. A purge records ranges in the same transaction that
  deletes the rows, and the existing sweep overwrites them with `0x55`
  afterwards. The guarantee is eventual and best-effort: scrubbing
  happens after sensitive data has already leaked, so prompt cleanup
  matters more than atomicity. Startup replays what remains, and
  scrubbing a range is idempotent.
- **Pin counter.** A checkpoint increments an in-memory per-bundle
  count before streaming a bundle file and decrements it afterwards. A
  pinned bundle's unlink and scrub are deferred (the sweep skips it and
  leaves its `es_pending_scrub` rows). The count is not persisted,
  because a crash ends every stream.
- **`fs` trait.** Atomic write (temp, fsync, rename, directory fsync),
  read a range, write a range in place, unlink, and enumerate. A POSIX
  implementation and an in-memory one for tests. It is per-member and
  never replicated, like the group's `io` and `name`.

**Explicitly out of scope** (each has a follow-up or a standing issue):

- Hardlinks and link counts, the `proposed/` → `accepted/` rename, and
  sharing one file between the RAFT log and the store. They come with
  the RAFT-log follow-up.
- `es-compact`, the compact-versus-exploded shape and its size
  threshold. There is one hot shape: one file per bundle.
- `explode()`, `compact()` and the member-local locator table they
  need. Until then the offsets stay in `es_events`.
- Moving the RAFT log (`es_raft_log.payload`) to files. A member holds
  two copies until that lands: the log's in turso and the store's in a
  file.
- Crypto-shredding (`issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`).
  Scrubbing is good enough for now.

**Follow-up issues filed from this grill:**

- `resolved-01a27d32-331b-765c-9952-495119eae23c-admin-read-es-pending-scrub.md`
  — an out-of-band way for the admin UI to read the length and
  contents of `es_pending_scrub`.
- `resolved/resolved-01a27d32-331c-71c1-bdac-8f96ceb39e04-explode-compact-and-locator-table.md`
  — `explode()`, `compact()` and the locator table.
- `issue-01a27d32-331d-7a9f-853c-31b80d54d033-file-backed-raft-log.md`
  — the RAFT log's payload in files, with hardlinks.

## Context

**A member stores a bundle's bytes twice.** The RAFT log
(`es_raft_log`) holds the bundle as the entry payload: the client's
bytes with the leader's stamps prepended
(`docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`).
`apply()` writes the same bytes to `es_bundles`, keyed by log index,
and `es_events` points into them by byte range. The two copies have
different lifetimes: the log's is bounded by compaction, the store's by
per-event `delete_after`.

Main now has a member-local archive (ADR 0027, `archive.rs`) that
moves cold bundle bodies from the `es_bundles.bytes` column to
append-only files and scrubs archived ranges through `es_archive_shreds`.
It was built to a plan that expected this issue to replace its format,
and the decided scope above does that by making the hot tier files as
well.

The network still carries the bytes once per follower. That is
replication, not duplication, and nothing here changes it.

## The lifetime problem, and hardlinks (owned by the RAFT-log follow-up)

**One physical copy shared by the log and the store is not naively
safe.** Entries are discarded wholesale by compaction on RAFT's
cadence, event rows individually by TTL. If both names refer to
literally the same bytes and TTL deletion removes a part, then what log
entry N contains has changed, and a follower catching up receives a
bundle the leader never applied. Constraining TTL deletion to parts
already below the compaction point re-couples TTL to compaction, the
coupling `resolved-019f67cd-...-per-group-storage-layout.md#per-topic-copies-purge-independently`
exists to break.

Hardlinks resolve it: two directory entries, one inode. TTL unlinks the
store's name, compaction unlinks the log's, and the blocks are freed
when the last name goes, so `st_nlink` is the reference count. With the
log staying in turso, none of this applies yet. The bundle file is named
by log index so the RAFT-log follow-up can link the log's copy to it
without renaming anything. A part's space is then freed at the later of
TTL expiry and log compaction.

## Costs

- **A file write is outside SQL**, which
  `resolved-019f8c19-...-event-bundle-mechanism.md#plugin-effects-inside-transaction`
  forbids for anything participating in a bundle's atomicity. The write
  therefore precedes the transaction and is named by log index so it is
  idempotent, leaving a deterministically collectable orphan when an
  entry rolls back. That is an explicit carve-out from a stated
  invariant. The scrub is likewise outside SQL, which is why the
  pending-scrub table exists.
- **Crash consistency spans two media.** The metadata database and the
  file set must agree after an unclean shutdown. A missing bundle file
  cannot be rebuilt from the log once compaction has passed it, so the
  write path fsyncs the file and its directory before the transaction
  commits.
- **Small-file amplification.** A thousand hundred-byte events batched
  into one bundle is one file here (one file per bundle, not per part),
  so the cost is one create and two fsyncs per bundle. Per-part files
  belong to `explode()`.

## Standing rule: replicated state must not depend on local layout

No replicated state may depend on how a member stores a bundle. Here
that holds because every member writes the same bytes in one layout, so
the `es_events` offsets are identical everywhere. The follow-up that
lets members differ (`explode()` / `compact()`) must move those offsets
into a member-local locator table, or it breaks the rule. The same class
of defect is recorded in
`resolved/resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.

## Not verified

- `checkpoint.rs` was assumed to take a bundle's metadata and bytes from
  one database transaction. If it does not, the pin counter's guarantee
  needs a second look.

## Relevant files

- `event-sorcerer-sdk/src/storage/demux.rs` — `write_bundle`, which
  writes the bundle bytes today.
- `event-sorcerer-sdk/src/storage/event_store.rs` — `es_bundles`,
  `insert_bundle`, `shred_bundle_ranges`, `resolve_bundle_bytes`.
- `event-sorcerer-sdk/src/storage/archive.rs` — the cold tier and
  `es_archive_shreds`, and `docs/adr/0027-archived-bundle-bodies-are-member-local.md`.
- `event-sorcerer-sdk/src/storage/checkpoint.rs` — streams bundle bytes
  and takes the pin.
- `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`
  — the single stored copy and the shred.
- `issues/resolved/resolved-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`
  — the archive this issue builds on.
- `issues/resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — the effects-inside-the-transaction rule and the rejected pointer
  design.

## Grill Log

### 2026-12-15

- Q: Defer, narrow, or build the full proposal? — A: Undecided; the
  grill continues. Two constraints stated: crypto-shredding is a
  security enhancement that can wait (scrubbing is good enough for now,
  so the compact shape's per-part keys are not a driver), and as many of
  these storage questions as possible should be settled before a
  production deployment exists.
- Survey of current code (2026-12-15): nothing for this proposal is
  built (no `fs` trait, hardlinks or `es-compact`). The log's
  `es_raft_log.payload` and `es_bundles` still hold the same bytes twice
  as turso BLOBs. Purge scrubs ranges with `0x55` in place
  (`event_store.rs shred_bytes`). `single-turso-db-per-group` is
  resolved.
- Q: Which problem does this design solve? — A: Discussed B (real
  deletion on purge), which needs per-part files; compact files cannot
  free a part. With hardlinks, a part's space is freed at the later of
  TTL expiry and log compaction.
- Idea raised (not decided): a lazy `explode()` (compact file plus db
  connection in; exploded files out; repoint entries; unlink the
  bundle; skip unreferenced parts) and its inverse `compact()`. Both
  need a locator mapping `(log_index, part_no)` to `(file, offset,
  len)`. Cross-bundle packing belongs to
  `issue-019f80ae-...-generational-archival.md`.
- Q: What is this issue's scope? — A: **Write bundle files instead of
  the `es_bundles` table.** Reasons: it enables `explode()`/`compact()`
  and the other ideas above later, and it keeps turso rows uniformly
  sized (no large BLOB rows). `explode()`, `compact()`, `es-compact`
  and the shape threshold are not built here.
- Q: A file scrub is outside the SQL transaction. How does purge stay
  crash-safe? — A: A local (never replicated) `es_pending_scrub(
  log_index, start, end)` table. The purge transaction inserts the
  ranges with the row deletions; the scrub runs after commit and then
  deletes its pending rows; startup replays what remains. Scrubbing is
  idempotent. The guarantee is **eventual consistency, best-effort
  ASAP**, not atomicity: purge/scrub is used after sensitive data has
  already leaked, so prompt cleanup matters more than atomicity.
- Follow-ups to file as separate issues: (1) an out-of-band way for an
  admin UI to read the length and contents of `es_pending_scrub`;
  (2) `explode()` / `compact()` and the locator table they need.
- Q: Does the RAFT log's payload also move to files here? — A: No.
  Only `es_bundles` moves. Uniform row size is one reason for this
  issue, not the only one. A third follow-up issue moves the RAFT log
  to file-backed storage. Until then a member holds two copies (log in
  turso, bundle in a file). Bundle files are named by log index so the
  later issue can link the log's copy to the same file.
- Q: Are hardlinks / link counts needed outside the RAFT log? — A: No.
  The one candidate, checkpoint capture, is covered by a **pin
  counter**: a checkpoint increments an in-memory per-bundle count
  before streaming and decrements after. The count is in memory
  because a pin only matters while a stream runs and a crash ends every
  stream, so a persisted count could only go stale. A pin defers both
  the unlink and the scrub of that bundle (the scrub worker skips
  pinned bundles and leaves their `es_pending_scrub` rows), so a
  stream never sees a file vanish or a live event's range overwritten.
  Hardlink and link-count operations are left out of the `fs` trait
  until the log-to-file issue. Not verified: that `checkpoint.rs` takes
  its metadata and bytes from one database transaction today.
- Third follow-up issue: move the RAFT log to file-backed storage
  (brings the hardlink / link-count operations and the
  `proposed/`→`accepted/` questions with it).
- Q: Write-path order and durability? — A: LGTM as proposed. Write a
  temp file, fsync, rename, fsync the directory, then the SQL
  transaction. fsync per bundle, no batching. Startup unlinks bundle
  files with no referencing `es_events` row or with a log index above
  the last applied one. One flat per-group directory, files named by
  log index. The `fs` trait is atomic write, read a range, write a
  range, unlink and enumerate, with POSIX and in-memory
  implementations.
- Q: After merging main (ADR 0027 archive, `archive.rs`), how do
  file-backed hot bundles relate to the archive? — A: One hot-then-cold
  design. Hot tier: one file per bundle named by log index, and
  `es_bundles` keeps metadata only. Cold tier: the existing archive
  packs hot files and then unlinks them. `es_archive_shreds`
  generalizes to a member-local `es_pending_scrub` swept by the
  existing sweep worker, deferred for pinned bundles.
  `resolve_bundle_bytes` tries the hot file, then the archive.
- Consolidated 2026-12-15: the issue body now states the decided scope.
  The three follow-up issues are filed (admin read of
  `es_pending_scrub`; `explode()` / `compact()` and the locator table;
  the file-backed RAFT log).
