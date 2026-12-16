# File-backed bundle storage — one copy per member

**Status:** exploratory. A direction, not a settled decision. It
reaches below the event store and the RAFT log both, so it is recorded
in full before anything is built against either.

## Context

**A member stores a bundle's bytes more than once.** The RAFT log
holds the whole encoded bundle as the entry payload —
`CREATE TABLE IF NOT EXISTS log (log_index INTEGER PRIMARY KEY,
entry_json BLOB NOT NULL)` (`event-sorcerer-sdk/src/storage/log.rs INIT_SQL :36@044156e`),
carrying `AppRequest { message: Vec<u8> }`. The settled demux design
then copies each part's body again into event rows:
"`apply()` splits the multipart message into parts and inserts them
into the global per-group event store ... Nothing retains the raw
multipart message past that point"
(`resolved-019f8c19-...-event-bundle-mechanism.md#bodies-copied-at-demux`). That is two
copies with different lifetimes — the log's bounded by compaction, the
store's by per-event `delete_after`.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** the `log`
> table is renamed `es_raft_log` when
> `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
> merges the log and state machine into one db, opened from the
> per-group `storage = { io, name }`.

A third exists in code with no design behind it:
`CREATE TABLE IF NOT EXISTS applied (log_index INTEGER PRIMARY KEY,
payload BLOB NOT NULL)`
(`event-sorcerer-sdk/src/storage/state_machine.rs INIT_SQL :35@044156e`), which records
each entry whole as a placeholder until Gate 2 demuxes for real. It
appears in no design document and does not survive increment two.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** it is gone
> — removed by `87c4bbc` (increment two). `state_machine.rs:35@33580a5` now
> falls inside the imports; the state machine's tables are `sm_meta`
> (to become `es_raft_state_machine_meta`) and `events` (to become
> `es_events`).

The two remaining copies are the ones this issue is about.

> **Updated 2026-12-04 (retain-raw-mime-bytes):** the store now keeps
> the bundle once. The leader no longer re-encodes a submission, so the
> log entry is the client's bytes with the stamps prepended, and
> `apply()` writes those bytes to an `es_bundles` table keyed by log
> index. `es_events` dropped its `body` column and points into the
> bundle by byte range. A member therefore holds two copies again, one
> in the log and one in `es_bundles`, with the same two lifetimes as
> before. See
> `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`.

## The proposal

> **Updated 2026-09-25 (single-turso-db-per-group grill Q12):** if
> accepted, the group's `storage` expands from `{ io, name }` to
> **`{ io, fs, name }`**
> (`issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`).
> `fs` is a second trait providing what `turso_core::IO` lacks —
> directories, atomic rename (`proposed/`→`accepted/`), hardlinks and
> link count (`st_nlink` as refcount), enumeration for snapshots, and
> fsync — kept in the same per-group struct because db and bundle files
> must agree after a crash and snapshot together. It is not a turso-`IO`
> adapter over one `fs`: `resolved-01a0c184-...-retire-instance-flag.md#take-turso-io-itself` rejected wrapping `turso_core::IO`
> (completion-based `File` makes the adapter costly). Its backend set
> is narrower than `io`'s (object stores lack atomic rename and
> hardlinks), and this proposal's one-filesystem constraint (hardlinks
> cannot cross filesystems) becomes "one `fs` instance". Like `io` and `name`, `fs` is **per-member and
> never replicated**: members legitimately differ (a new k8s layout
> joining an old one, a bare-metal Windows box joining an all-Linux
> group), the same rule as this issue's "no replicated state may depend
> on which shape a member used".

Bundle bytes are written to the filesystem once, on receipt. RAFT
acceptance is an atomic rename from a proposed location into an
accepted one. Both the log and the event store reference that one
physical copy rather than embedding it. A member holds the bundle
once.

The network still carries the bytes once per follower. That is
replication, not duplication, and nothing here changes it.

## The lifetime problem, and hardlinks

**One physical copy shared by the log and the store is not naively
safe.** The log's copy and the store's copy have deliberately
independent lifetimes: entries are discarded wholesale by compaction
on RAFT's cadence, event rows individually by TTL. If both names refer
to literally the same bytes and TTL deletion removes a part, then what
log entry N *contains* has changed. A follower catching up, or a
member replaying from the log, receives a bundle the leader never
applied, and applies it differently.

Constraining TTL deletion to parts whose entry is already below the
compaction point restores safety and destroys the point: it re-couples
TTL to compaction, the coupling
`resolved-019f67cd-...-per-group-storage-layout.md#per-topic-copies-purge-independently` exists to break
("each topic's own copy is purged independently by that topic's own
TTL. No shared cadence, no conflict") and which
`resolved-019f8c19-...#bundles-table-recouples-compaction` names as the reason a bundles-table
pointer design would fail.

**Hardlinks resolve it exactly.** Two directory entries, one inode.
The log's name and the store's name are independent references to the
same bytes; TTL unlinks the store's, compaction unlinks the log's, and
the blocks are freed when the last name goes. Each lifetime proceeds
on its own cadence with no coordination and no risk of either
observing the other's deletion. `st_nlink` is the reference count, so
no refcount column is needed and no code maintains one.

## Two storage shapes

**Exploded — a directory per bundle.** `part-N.bin` per part, plus
`headers.bin` for the outer envelope's headers and boundary. Deleting
a part is a real `unlink` with immediate space reclaim. The file's
name *is* its position within the bundle, so `(index, part)` — already
the event's address — locates the bytes and **no offset is stored
anywhere**. Reading one event is reading one small file.

**Compact — the bundle's original bytes verbatim, plus an offset
index.** One inode regardless of part count. Byte-exactness is literal
rather than reconstructed: the file *is* what the client sent, so a
lagging follower's re-send is a `sendfile` and signature verification
over the whole document remains possible indefinitely — which is the
property `resolved-019f8c19-...#entry-payload-is-raw-bytes` cites when choosing raw bytes
for the entry payload in the first place. Per-part space is not
reclaimable by deletion, only by crypto-shredding, so a part's bytes
persist until the whole bundle dies.

`es-compact` selects between them as a caller hint over a server-side
size-or-count threshold.

## The invariant that makes two shapes safe

**No replicated state may depend on which shape a member used.**

The offset index therefore lives *inside* the compact file, never in
an `events` column. With that held, storage shape is purely physical:
members may legitimately differ on it the way they differ on page
layout, reads return identical bytes either way, and the choice can be
a local policy decision rather than a group-wide agreement carried in
the log.

Violate it and a column whose value differs per member sits in a table
whose other columns must not — which is the same class of defect as
`resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`
records for TTL eviction, arriving by a different route. It is worth
treating as a standing rule for this table rather than a property of
this design.

> **Updated 2026-12-04 (retain-raw-mime-bytes):** offsets are now in
> `es_events`: each row holds its part's start, its body's start and
> its end as offsets into its `es_bundles` row. The rule above no
> longer holds as written. It still holds in substance, because every
> member stores the same bytes in one shape, so the offsets are the
> same on every member and are replicated state like any other column.
> If this proposal is taken up and members may differ in shape, those
> columns must move out of `es_events` again, or the shapes must agree
> on offsets.

## What this changes about the rejected pointer design

`resolved-019f8c19-...#pointer-design-rejected` rejected event rows as
`(bundle-id, offset)` pointers into a retained raw message. The
objection was retention, not structure: "an event row would then be an
*index entry*, so evicting it deletes a pointer and leaves the body
live inside the bundle blob until every part of that bundle expires,"
defeating per-event `delete_after`, `topic.changed
{ recalculateExisting }` and `events-evict-immediately`. The
cross-topic argument backstopped it — one never-TTL part pins every
short-TTL part's body in the same blob.

Both shapes above answer that objection directly. In the exploded
shape, evicting an event `unlink`s the part's own file: the body is
gone, not merely dereferenced. In the compact shape, each part is
encrypted under its own key held in the event row, so deleting the row
destroys the key and the bytes become unreadable without being
touched.

Crypto-shredding has two constraints worth stating where they will be
found. **The keys must be leader-generated and carried in the entry**,
the way `es-ingested-at` already is — a key that can be re-derived is
not destroyed by deleting the row, and a key generated independently
per member diverges. And it leaves the same plaintext window in the
RAFT log that the current design already accepts, bounded by
compaction rather than by TTL.

## Why immutability is load-bearing

Mutation is what would make a file-set snapshot hard: a torn read
while the live set is being captured, a scrub racing a ship in
progress. Write-once-then-immutable files make the snapshot
straightforward — hardlink the live set into a snapshot directory
(cheap, and consistent because nothing rewrites a file in place), dump
the metadata database, stream both; install by writing to a temporary
directory and renaming.

This is the ordinary way distributed stores ship RAFT snapshots. TiKV
and CockroachDB send SST file sets between peers and ingest them
atomically; etcd's snapshot is a file. The pattern is well-trodden
rather than novel, and treating turso as the only available storage
medium is a stronger constraint than the design actually has.

> **Updated 2026-12-04 (retain-raw-mime-bytes):** the turso-backed
> store does scrub in place: a purge overwrites the evicted event's
> range in its `es_bundles` row. That store is a SQL table rather than
> an immutable file set, so the paragraph below still describes this
> proposal, not the current store.

The corollary is that in-place byte scrubbing is *not* wanted even
where the filesystem would permit it. Reclaiming space inside a
compact file is a rewrite-and-rename into a new generation, leaving
the previous one until nothing references it — which is standard LSM
compaction and composes with
`resolved-019f80ae-...-generational-archival.md` rather than competing
with it.

## Costs

- **Small-file amplification lands precisely on the case bundles
  exist to serve.** A thousand hundred-byte events batched for
  round-trip reduction — the throughput case `es-atomic: false`
  exists for — becomes a thousand inodes, a thousand block
  allocations, and a thousand creates and fsyncs on the apply path.
  `es-compact` is the mitigation, and the threshold between shapes
  wants a benchmark rather than a guess; it is the one number here
  that cannot be reasoned to.
- **A file write is outside SQL**, which
  `resolved-019f8c19-...#plugin-effects-inside-transaction` forbids for anything participating in
  a bundle's atomicity: "A plugin's effects must live entirely inside
  the transaction. Anything outside SQL survives a rollback and breaks
  all-or-nothing." The write must therefore precede the transaction
  and be named by log index so it is idempotent, leaving a
  deterministically-collectable orphan when an entry rolls back. That
  is an explicit carve-out from a stated invariant, not an oversight
  to be discovered later.
- **Crash consistency spans two media.** The metadata database and the
  file set must agree after an unclean shutdown. A missing file cannot
  be rebuilt from the log once compaction has passed it — and
  compaction passing it while its events are still live is exactly
  what the decoupling makes normal — so bundle files need durability
  equal to the database's, which means fsync on the write path.

## Open questions

- **Does `proposed/` to `accepted/` survive log truncation cleanly?**
  A new leader can truncate uncommitted entries; the proposed files
  behind them need collecting, and the collection must not race a
  concurrent propose reusing an index.
- **Can the metadata database and the file set be captured
  consistently without quiescing `apply()`?** Hardlinking is cheap but
  not instantaneous, and the database dump is a separate operation.
  What ordering makes the pair consistent is unresolved.
- **What is the size-or-count threshold between shapes**, and is one
  threshold right for both dimensions?
- **Does the exploded shape need `headers.bin` to reproduce the
  original message byte-exactly**, or is per-part byte-exactness
  sufficient? The answer depends on whether signatures are ever taken
  over the whole document or only over parts, which is not yet
  decided anywhere.

## Relevant files

- `event-sorcerer-sdk/src/storage/log.rs` — the log's current
  entry storage (`INIT_SQL :36@044156e`).
- `event-sorcerer-sdk/src/storage/state_machine.rs` — the placeholder
  `applied` table (`INIT_SQL :35@044156e`) that increment two removes.
  **Updated 2026-09-25:** removed (`87c4bbc`).
- `issues/resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — bodies-in-rows (`resolved-019f8c19-...-event-bundle-mechanism.md#bodies-copied-at-demux`), the rejected pointer design and its
  retention objection (`resolved-019f8c19-...-event-bundle-mechanism.md#pointer-design-rejected`, `resolved-019f8c19-...-event-bundle-mechanism.md#bundles-table-recouples-compaction`), raw bytes as the entry payload
  (`resolved-019f8c19-...-event-bundle-mechanism.md#entry-payload-is-raw-bytes`), and the effects-inside-the-transaction rule
  (`resolved-019f8c19-...-event-bundle-mechanism.md#plugin-effects-inside-transaction`).
- `issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
  — independent purge cadences (`resolved-019f67cd-...-per-group-storage-layout.md#per-topic-copies-purge-independently`), the rejected
  `sorcery_events` pre-routing table, and the eviction loop this
  interacts with.
- `issues/issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
  — per-event `delete_after` and the shared event store the pointers
  would index.
- `issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md`
  — the same class of defect (replicated state depending on
  node-local timing) arriving by a different route.
- `issues/issue-01a08ebe-eea3-7d74-9f1a-31a16f9d4ca6-zero-copy-event-payload-path.md`
  — the copy costs this shape would remove on the demux path.
- `issues/resolved-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`
  — generational rewrite, which the compact shape's space reclaim
  would reuse.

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
