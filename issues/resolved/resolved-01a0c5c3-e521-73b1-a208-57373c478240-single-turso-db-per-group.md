# One turso db per group: merge `raft_log.db` and `state_machine.db`

## Context

A group's storage is two turso files today —
`{storage_root}/raft_log.db` and `{storage_root}/state_machine.db`,
opened independently by `LogStore::open` and `StateMachineStore::open`
(`event-sorcerer-sdk/src/node.rs`). This issue makes it **one turso db
per group, opened from the caller-supplied per-group
`storage = { io, name }`** — a live `turso_core::IO` plus an opaque,
IO-interpreted name (see Open path). event-sorcerer names no file and
makes no directories.

**The split was never decided.** Both files are present in the first
code commit (`f2b73e7`, "Implement RAFT support running under tmprocs,
3-member setup"), whose deliverable was enumerated as "turso_core-backed
RaftLogStorage/RaftStateMachine" — two openraft traits, which became two
structs, which became two `turso_db::open` calls. The milestone issue
behind that commit discusses the storage *engine* at length and never
mentions file count.

The only written rationale refutes itself. `turso_db.rs` says the
stores "each get their own file per `vision.md`'s 'one file per group'
framing (here: one file per store, per node)" — while `vision.md#one-file-per-group-matches-8245`
actually says:

> SQLite is single-writer-per-file even in WAL mode — not obviously a
> problem since RAFT already serializes writes through one leader per
> group (**one file per group** matches `8245` cleanly)

quoted forward into `docs/adr/0004-one-shared-event-store-table-per-group.md#vision-one-file-per-group`.
So the code cites the doc while inverting it, and the comment is stale
on its own terms.

Surfaced 2026-09-21 while grilling
`issues/resolved/resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`,
where the two-file layout forces the freshness rule for instance
identity to be a conjunction across two independently-wipeable stores.

## Relationship to the per-group storage layout issue

`issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
already made the one-file decision. Its Context section records that it began as
exactly this question — "What started as 'does a group's log and state
machine need separate files' grew into a full per-group storage
design" — and its `resolved-019f67cd-...-per-group-storage-layout.md#one-file-per-group-many-tables` paragraph settles it:

> **Storage layout: one shared turso file per group, many tables, not
> one file per topic/type.** Considered and rejected: physically
> separate files … this buys write-lock isolation but loses cross-table
> atomicity (an event write and its Atomic-tier projection update can't
> be one transaction across two files).

**This issue goes first** (grill Q11) and owns the single file, the
handle and transaction guard, and the RAFT table names. `019f67cd`
shrinks to what is still live and unbuilt there: topic/projection-type
metadata as an Atomic-tier projection, and projection storage. Its
table sketch (`raft_events`, `raft_projections`, per-topic tables) and
its `BEGIN CONCURRENT` paragraph are annotated there as superseded by
this issue.

## Schema

The union is clean — no table or index name collides:

- `log(log_index INTEGER PRIMARY KEY, entry_json BLOB NOT NULL)` and
  `meta(key TEXT PRIMARY KEY, value_json BLOB NOT NULL)` —
  `storage/log.rs`
- `sm_meta(key TEXT PRIMARY KEY, value_json BLOB NOT NULL)` —
  `storage/state_machine.rs`
- `events(id, log_index, part, topic, event_kind, headers, body,
  ingested_at, delete_after)` plus `events_topic_log_index` and
  `events_delete_after_id` — `storage/event_store.rs`, already
  concatenated into the state machine's init SQL at
  `state_machine.rs`

The placeholder `applied(log_index, payload)` table that other issues
cite at `state_machine.rs:35` is already gone (removed by `87c4bbc`, <!-- not-a-citation -->
increment two); the state machine file holds only `sm_meta` and
`events`.

**Decision — rename the RAFT tables, keep two meta tables, one writer
each** (grill Q7, Q8; `es_` prefix 2026-10-02). Line citations in this
section are to `origin/main` before the change:

| today | merged | writer | keys |
| --- | --- | --- | --- |
| `log` | `es_raft_log` | log store | — |
| `meta` | `es_raft_log_meta` | log store | `vote`, `last_purged` (`log.rs:90-91@840631dfed67`) |
| `sm_meta` | `es_raft_state_machine_meta` | state machine | `last_applied_log`, `last_membership`, `current_snapshot` (`state_machine.rs`) |
| `events` | `es_events` | state machine | — |
| `link_edges` (added on main by #24) | `es_link_edges` | state machine | — |

The indexes follow: `es_events_topic_log_index`,
`es_events_delete_after_id` and `es_link_edges_source_id`.

The core set is therefore `es_raft_log`, `es_raft_log_meta`,
`es_raft_state_machine_meta`, `es_events` and `es_link_edges`.
`es_link_edges` references `es_events` with `ON DELETE CASCADE`, so the
open path turns on `PRAGMA foreign_keys` for its connection on every
open. The pragma is per connection, and the init SQL runs only when the
db is created, so the pragma cannot live in the init SQL.

The `es_` prefix marks event-sorcerer's **core tables**, the ones the
SDK itself creates and the freshness rule polices (see Open path).
Tables without it, such as projection tables, are not core.

Keys are disjoint so a merge of the meta tables was safe, but
one-writer-per-table keeps ownership structural once consumers get
their own connections. The `raft_` prefix is on both meta tables
because both are RAFT bookkeeping. No installed base, so renames are
free. Where the identity row lives is `retire-instance-flag`'s call.

## Concurrency

openraft 0.9 runs the log and the state machine on **different tasks**:
log IO on the `RaftCore` task, the state machine on its own spawned
worker (`openraft@0.9.24:src/core/sm/worker.rs:43-55`, and
`openraft@0.9.24:src/docs/internal/threading.md:5-9,28-30`). So `append` and `apply`
genuinely interleave.

Each store holds its own `Arc<Mutex<Arc<turso_core::Connection>>>`
(`log.rs`, `state_machine.rs`), and a turso `Connection` has
one transaction state, so today's two bare `BEGIN`/`COMMIT` sites
cannot see each other once they share a file. Both stores use raw SQL
transaction control — `log.rs` (`append`),
`state_machine.rs` (`apply`), `state_machine.rs`
(`install_snapshot`), and `demux.rs`
(`SAVEPOINT`/`ROLLBACK TO`/`RELEASE` nested inside `apply`'s `BEGIN`).

The two options considered:

1. **One file, one shared connection.** Correct — the mutex prevents
   interleaved `BEGIN` — but log appends wait behind a slow `apply`.
2. **One file, two connections.** Needs `PRAGMA journal_mode = mvcc` and
   `BEGIN CONCURRENT`. turso's WAL write lock is per-file
   (`turso@4b59a37:core/storage/wal.rs:885-890`), our open path sets no pragma at all
   (`turso_db.rs`), and MVCC "is controlled only by the database
   header" (`turso@4b59a37:core/lib.rs:1854`). Upstream-experimental; the
   turso-conformance crate guards it (`turso-conformance/src/lib.rs`,
   `tests/claim_mvcc_granularity.rs`).

**openraft already serializes the worst case.** 0.9.24 queues appends
and vote saves behind an in-progress `install_snapshot`
(`openraft@0.9.24:src/core/raft_core.rs:880-896,1600-1609`), so a shared mutex adds no new
install-time stall; only `PurgeLog` runs concurrently with an install
today, and it would now wait. The stall that remains is `append` (and
replication's log reads) behind a large `apply` — plausible once
multipart/MIME bundles are large.

### Decision

**Option 1 now, behind an interface that makes option 2 a local swap**
(grill Q1–Q5).

- **Per-consumer handle.** Opening the group db yields a handle per
  consumer (log store, state machine) — `shared_ptr`-like. Today every
  handle points at one connection behind one `tokio::sync::Mutex`
  (owned guard). Per-consumer handles are the seam: under
  `BEGIN CONCURRENT` each gets its own connection, since two concurrent
  transactions on one turso `Connection` collide.
- **RAII transaction guard.** `handle.begin()` acquires the mutex and
  issues `BEGIN` (later: `BEGIN CONCURRENT` on the handle's own
  connection) and returns a `Tx` guard. `tx.commit(self)` consumes it;
  dropping it uncommitted rolls back and releases.
- **No raw transaction-control SQL.** The guard takes
  `tx.execute(impl Statement)`, a trait orthogonal to how SQL is
  produced. This issue ships one implementor: a checked raw-SQL
  **newtype**, fallibly constructed, that rejects SQL whose leading
  keyword is `BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT` or
  `RELEASE` (releasing the outermost savepoint commits) — robust to
  leading whitespace, case, leading comments and empty statements. Validation
  lives in the constructor, so an invalid statement is unrepresentable
  at the call.
- **Savepoints** go through `tx.savepoint()`, a nested guard with the
  same release-or-rollback-on-drop behaviour. `demux.rs`'s raw
  `SAVEPOINT`/`ROLLBACK TO`/`RELEASE` move onto it.
- **Failure modes**, each of which **logs** the error (including the
  destructor, which cannot return it):
  1. `COMMIT` fails → `ROLLBACK`, unlock, return `Err`. Not a failure:
     turso's `CheckpointFailed`, which it raises only once the commit is
     durable in the WAL (`turso@4769a4b:core/vdbe/mod.rs:1739-1752`). That
     returns `Ok` and logs the checkpoint error; if it leaves the
     transaction open, nobody owns it, so it poisons as in (4). Pinned
     by `turso-conformance/tests/claim_checkpoint_failed_is_durable.rs`,
     which is green at `ff6103c3` (grill 2026-11-25). At `4769a4b` it
     was red: turso panicked before returning `CheckpointFailed` (grill
     2026-10-05). With unix `PlatformIO`, turso logs and discards the
     checkpoint error and `COMMIT` returns `Ok`.
  2. Drop without commit (`?`, early return, panic) → log, `ROLLBACK`,
     unlock. If the transaction has already ended, log an error and
     issue nothing.
  3. Cancelled future → same path as (2).
  4. `ROLLBACK` fails → log, mark the handle **poisoned**; every later
     `begin()` errors, so the group's storage is dead until reopened.
     tokio mutexes don't poison, so poisoning is ours.
  5. An explicit savepoint rollback finds that its enclosing transaction
     has already ended → log, mark the handle **poisoned**, return
     `Err`. Later statements would otherwise run in autocommit, outside
     the guard. A dropped savepoint in the same state logs an error and
     issues nothing, since there is nothing left to roll back. A failed
     `RELEASE` in the same state does the same.

  **Drop rolls back synchronously, inline** (grill 2026-09-28). Verified
  against the pinned fork (`earlye-forks/turso` @ `4b59a37`, paths under
  `core/`): `Connection::execute` drives its own IO
  (`turso@4b59a37:core/connection.rs:1677-1698`, `turso@4b59a37:core/statement.rs:674-685`), and on Linux
  `UnixIO` is blocking syscalls (`turso@4b59a37:core/io/unix.rs:81-83,317-338`). Full
  rollback is in-memory (`turso@4b59a37:core/storage/pager.rs:3114-3140`); the savepoint
  subjournal is always `MemoryIO` (`turso@4b59a37:core/storage/pager.rs:1856-1871`). tokio
  cancels only at `.await` and `execute` has none, so no statement is
  in flight when a guard drops. So `Drop` issues `ROLLBACK` /
  `ROLLBACK TO` + `RELEASE` directly when the transaction is still
  open, logs any error, and never panics
  (it may run while unwinding). Poisoning is only for a `ROLLBACK` that
  actually fails (4), the checkpoint case in (1) that leaves a
  transaction open (that turso contract is pinned by
  `claim_checkpoint_failed_is_durable.rs`), or a savepoint rollback
  that finds no enclosing transaction (5); in each case, the
  connection's transaction state can no longer be trusted. There is no
  poison-on-uncommitted-drop fallback.
  Unverified: `ROLLBACK` with no active transaction probably errors —
  the guard must not issue one it doesn't own.

  Rejected: `Drop` `tokio::spawn`s a rollback task owning the
  `OwnedMutexGuard`. It panics without a runtime context, spawned tasks
  are dropped at runtime shutdown leaving the transaction open on the
  connection, and it adds ordering complexity for a rollback that is
  sync and cheap.
- **Reads take the same mutex.** A read on the shared connection
  outside it would see the open transaction's uncommitted writes and
  interleave with its statements.
- **Next step, not this issue:** a dedicated reader connection under
  plain WAL (no MVCC), so replication's log reader and `get_log_state`
  proceed during large applies. **Eventual:** `BEGIN CONCURRENT` on
  per-consumer writer connections. Both change the handle's internals,
  not its callers. See Out of scope.

## Independent fates: considered and rejected

The strongest-sounding defence of two files was that a corrupt
`state_machine.db` could be discarded and rebuilt by replaying
`raft_log.db`. It never held (grill Q9):

- ADR 0007 (`docs/adr/0007-...#no-in-place-recovery`) forbids in-place recovery of a damaged member — it is
  removed and re-added by membership change with a fresh identity.
- No code rebuilds the state machine from the local log.
- The default snapshot policy purges the log, so after the first
  compaction there is nothing to replay.

A corrupt merged db costs one member re-added, which is ADR 0007's
prescription for any lost storage. Single-member groups (`dev-single`)
lose the group on corruption either way — with two files and a purged
log, losing either file already did — so the merge makes nothing worse.

## Open path

`turso_db::open` (`turso_db.rs`) is rewritten (grill Q6, Q8, Q10,
Q12):

- **`storage = { io, name }`**, supplied by the host per
  `vision.md#storage-root-is-caller-supplied` and matching turso's own
  `Database::open_file(io, path)`. `io` is the live
  `Arc<dyn turso_core::IO>` at the SDK; the serializable config for it
  exists only in the api crate, resolved through its registry
  (RI#pluggable-by-composition). `name` — deliberately not `path` — is **opaque and
  IO-interpreted**: a filesystem path for `PlatformIO`, a map key for
  `MemoryIO`, a lookup key for an embedded store. The SDK names
  nothing. Reference-server default for `PlatformIO`:
  `{base}/{group-id}/group.db`. Rejected: `group_{id}.db` chosen by the
  SDK — an id in the name *selects* storage by identity instead of
  *checking* it, so a mistyped group id or two groups sharing a name
  silently open fresh dbs, `open` reports `Created`, and
  `retire-instance-flag`'s refuse-on-mismatch guard never fires. (The
  reference server's default embeds the id in a directory it
  configures, which is the host's choice, not the SDK's.)
- **Reach.** Anything implementing turso's `IO` (named byte files,
  offset read/write/sync). Non-turso storage (RI's `flat_files`) needs
  the deferred store-level trait.
- **Sidecars.** turso derives the WAL by suffixing `name`
  (`{name}-wal`). The MVCC log is today `db_path.with_extension("db-log")`
  — `{stem}.db-log`, not a suffix (`turso@4b59a37:core/storage/journal_mode.rs:61,90`) —
  and becomes `{name}-log` under the fork option below. The SDK
  documents them on `storage`: a host copying the db takes its
  sidecars, and **wiping a db means wiping its sidecars**.
- **`open` returns `Created | Opened`** alongside the db. Freshness is
  **schema presence**, checked inside the init transaction, not file
  existence — turso creates the file on open, so a crash between
  creation and init, or a stray empty file, leaves a file that exists
  but is fresh (rule revised 2026-10-02):
  - no user tables at all in `sqlite_schema` (ignoring `sqlite_*`) →
    create the core tables, `Created`;
  - every core table present, and no other table starting `es_` →
    `Opened`. Tables without the prefix are allowed;
  - anything else → **error**: a partial core set, an `es_*` table
    outside the core list, or tables with no core set at all (a foreign
    db). Init is one transaction, so a partial set is never ours;
    writing our tables into a stranger's db is the wrong-path mistake
    `retire-instance-flag`'s guard exists for.

  This replaces "exactly our tables". Projection tables that `apply()`
  creates live beside the core tables, so an exact-set rule would lock
  a member out of its own db the first time a projection was made. The
  `es_` prefix still catches unknown core-like tables, such as a newer
  or foreign core schema. The rule lives in one function in
  `turso_db.rs`, documented as the place to relax or extend when the
  core schema first migrates.

  This issue only reports the signal; the identity row and what to do
  with the signal belong to `retire-instance-flag`.
- The stale `turso_db.rs` comment is **deleted**, not reworded.
- **The SDK makes no directories.** The per-store
  `std::fs::create_dir_all(storage_root)` calls (`log.rs`,
  `state_machine.rs`) are **deleted**; a parent that must exist is
  the IO's or the host's concern. This holds with no exceptions: there
  is no path-based constructor either (2026-10-02). The hosts
  (`api/src/main.rs`, `api/tests/cluster.rs`, through
  `api::platform_storage`) create the directory, build `PlatformIO` and
  name the file.
- **Orphan `-wal`: turso replays it** (grill 2026-09-28; turso paths
  here and in the next bullet are under `core/` of `earlye-forks/turso`
  @ `4b59a37`). Only
  WAL-internal checksums and salts are validated
  (`turso@4b59a37:core/storage/sqlite3_ondisk.rs:1713-1754,1809-1840`); open always loads
  `{path}-wal` if present (`turso@4b59a37:core/lib.rs:1383-1387,1957-2022`). A 0-byte db
  shows an in-memory default page 1 (`turso@4b59a37:core/lib.rs:730-736`), so the schema
  looks empty and our check says `Created`. Reproduced: if init
  commits, the old tables stay hidden, including after a reopen; but
  `BEGIN; CREATE TABLE …; ROLLBACK;` resurrects the old db permanently,
  all rows, `integrity_check` ok. A crash after `allocate_page1`
  (`turso@4b59a37:core/storage/pager.rs:5182-5257`) writes page 1 to the db file and is
  inferred from the code to do the same — not reproduced.
  A wiped member would come back with its old identity and vote, which
  is what ADR 0007 exists to prevent. SQLite's defence is deleting the
  WAL when the db has zero pages — confirmed by reading
  `pagerOpenWalIfPresent` in SQLite 3.46.0, and run against SQLite
  3.40.0 and 3.46.0 in the nqaf issue (2026-09-28), including on
  read-only opens; turso has none. The earlier claim here that it is discarded
  via the header salt was wrong in mechanism.

  **Decision:** fix it in the turso fork as a **configurable option**,
  off by default (upstream-compatible), turned on by event-sorcerer's
  open path: on open, discard `{name}-wal` when the db file has zero
  pages (SQLite parity). Guarded by a turso-conformance claim
  (Acceptance 8), and `storage`'s docs tell hosts that wiping a db means
  wiping its sidecars. The schema-presence freshness check is unsound
  without it, so it **blocks this issue**. Rejected: an SDK-level size
  check through `io.open_file` in `open` — it misses the
  crash-after-page-1-allocation window. Rejected: docs only — covers
  operators, not crashes. Tracked in `earlye/nqaf`
  `issues/issue-01a0e610-b729-7cc3-97e6-e8b99cb808f0-turso-discard-orphan-wal.md`.

  **Refined by the nqaf grill (2026-09-29).** The option is
  `DatabaseOpts::with_orphan_wal_policy(OrphanWalPolicy)`, and it
  defaults to `Replay` (upstream). event-sorcerer sets
  `Discard { empty: ZeroBytes, read_only: Ignore }`: a db file that is
  absent or 0 bytes counts as empty.
  - On a read-write open, the WAL is truncated to 0 and fsynced.
  - On a read-only open, the WAL is left alone and not attached.
    Read-only opens never modify files.
  - A zeroed or garbage db file is *not* empty under `ZeroBytes`. It
    fails on its header rather than being reinitialised, so a damaged
    member fails instead of looking `Created`, which is what ADR 0007
    requires.
  - Under `Discard`, turso fsyncs page 1 and the parent directory when
    it creates a db, so a power loss can't leave committed frames that
    look like an orphan.

  The open now fails in two new situations: when another process has
  the db open in multiprocess mode, and on an IO whose required
  `sync_parent_dir` returns `Unsupported` (VFS extensions, browser
  OPFS). `sync_parent_dir` becomes a required method on turso's `IO`
  trait (nqaf turso ADR 0001); event-sorcerer has no `impl IO` today,
  so this costs nothing now, but any future IO it writes must
  implement the method.

  Rejected there: copying SQLite's delete on read-only opens (it
  modifies files), and `InvalidHeader` for event-sorcerer (it would
  reinitialise a damaged member). Revisit `empty` only for a compelling
  reason.

  **Upstream now covers absent and 0-byte dbs (2026-11-25).** The
  reasoning above was written against turso without upstream commit
  3b59d4cc (tursodatabase#7995). That commit is in the pinned
  `ff6103c3`. It fsyncs page 1 to the db file before any WAL commit can
  be fsynced, so a crash can no longer leave a WAL beside a 0-byte db.
  It also discards a WAL with frames beside an absent or 0-byte db on
  every read-write open, whatever the `OrphanWalPolicy`, which matches
  SQLite's `pagerOpenWalIfPresent()`. A read-only open in that state
  uses a WAL that does nothing. So the hazard described above no longer
  needs the fork policy to be closed for absent or 0-byte dbs. Our open
  path still sets `Discard { empty: ZeroBytes, read_only: Ignore }` as a
  second layer of defence, in case upstream changes this behaviour.
- **Sidecar reach.** The WAL is opened through `io.open_file` on the
  supplied IO (`turso@4b59a37:core/storage/wal.rs:5639`), and so is the MVCC log
  (`turso@4b59a37:core/storage/journal_mode.rs:95`). But MVCC still reaches `std::fs`: the
  log name is `{stem}.db-log` (above), so `foo.sqlite` and `foo.db`
  collide; `logical_log_exists` uses `Path::exists` +
  `metadata().unwrap()` on every open (`turso@4b59a37:core/storage/journal_mode.rs:59-63`, called
  `turso@4b59a37:core/lib.rs:1726,2100`; an existing log in WAL mode → `Corrupt`,
  `turso@4b59a37:core/lib.rs:1893-1898`). **Decision:** a second **configurable fork
  option** names the MVCC log `{name}-log` and does its existence check
  through the supplied IO. Not blocking here — prerequisite for the
  `BEGIN CONCURRENT` follow-up. Tracked in `earlye/nqaf`
  `issues/issue-01a0e610-b72a-7142-be6a-e873dd930ace-turso-mvcc-log-through-io.md`.
  Known remaining `std::fs` reach: the path
  is canonicalised via `std::fs::canonicalize` (`turso@4b59a37:core/lib.rs:2045-2056`), and
  a process-wide registry keyed by `(dev, ino)` from `std::fs::metadata`
  returns an already-open `Database` with its original IO, ignoring the
  passed one (`turso@4b59a37:core/io/mod.rs:91-99`, `turso@4b59a37:core/lib.rs:936-971,993-1004`). Two groups
  sharing a name therefore get one `Database`, the schema check says
  `Opened`, and `retire-instance-flag`'s identity-mismatch guard fires —
  the correct outcome, so the registry stays.

## Acceptance

1. `open`: nonexistent name → `Created`; reopen → `Opened`; empty file →
   `Created`; foreign tables only → error; partial core set → error;
   core plus an unknown `es_foo` → error; core plus a non-prefixed
   `widget_projections` → `Opened`.
2. Uncommitted drop, and panic inside a transaction: the row is absent
   and the next `begin()` succeeds.
3. Cancellation: `JoinHandle::abort` on a task holding an open guard
   leaves no partial rows and no stuck mutex. Non-negotiable — it is
   what justifies the guard.
4. The checked raw-SQL newtype's constructor rejects
   `BEGIN`/`COMMIT`/`ROLLBACK`/`END`/`SAVEPOINT`/`RELEASE` through
   leading whitespace, mixed case, leading comments and empty statements. A nested `savepoint()`
   rolls back independently of its enclosing transaction.
5. `api/tests/cluster.rs` passes, with only its node construction
   changed to build a `Storage`: the SDK makes no directories and has
   no path-based constructor, so the test cannot hand it a directory.
   No assertion or behaviour changes.
6. Commit failure and poisoning: against real turso only if turso
   offers a cheap fault-injection seam (check; don't build one).
   Otherwise poisoning is unit-tested against a fake behind the
   handle's internal trait, and the real-turso path is marked untested
   in the PR.
7. New turso-conformance claim: turso opens the WAL through
   `io.open_file` on the supplied IO (verified by reading,
   `turso@4b59a37:core/storage/wal.rs:5639`) — e.g. a `MemoryIO`-backed db leaves nothing
   on disk and `{name}-wal` appears in the IO. With the fork's MVCC-log
   option on, the claim also asserts the MVCC log is `{name}-log`,
   opened and existence-checked through the IO. The `std::fs` reach of
   `canonicalize` and the `(dev, ino)` registry is known and not
   asserted against.
8. New turso-conformance claim for the fork's orphan-WAL policy. With
   `Discard { empty: ZeroBytes, read_only: Ignore }`, a self-consistent
   `{name}-wal` beside a 0-byte or absent db is discarded on a
   read-write open. After `BEGIN; CREATE TABLE …; ROLLBACK;` and a
   reopen, the old tables stay absent. With `Replay` (the default), the
   same sequence also leaves the old tables absent, because upstream
   turso commit 3b59d4cc (tursodatabase#7995), which `ff6103c3`
   contains, discards a WAL with frames beside an absent or 0-byte db on
   every read-write open. The `replay_discards_*` tests pin that
   upstream behaviour so that a regression is caught at the next pin
   bump. As a result, at `ff6103c3` the `discard_*` tests no longer
   distinguish `Discard` from `Replay` for absent or 0-byte dbs; they
   are kept because our open path keeps `Discard` as a second layer of
   defence. The full settings matrix is tested inside the fork, not
   here. The claim was ported from the scratch repro of the resurrection
   from the 2026-09-28 research.
9. New turso-conformance claim for `CheckpointFailed`
   (`claim_checkpoint_failed_is_durable.rs`). A `PlatformIO` wrapper
   fails writes to the main db file only, so the `COMMIT` that crosses
   turso's 1000-frame auto-checkpoint threshold fails its checkpoint
   and not its WAL commit. With the error reported through the
   completion, `COMMIT` returns `CheckpointFailed`, the connection is
   back in autocommit, and the row is there after a real reopen, with
   the last `Database` dropped so turso's registry cannot hand it back.
   With the error returned directly, as unix `PlatformIO` does, `COMMIT`
   returns `Ok` and the row is durable. Control: the same fault on
   `{name}-wal` is not `CheckpointFailed`, and the row is absent after a
   reopen. The first test is red at `4769a4b` (grill 2026-10-05) and
   green at `ff6103c3` (grill 2026-11-25); the
   other two are green.

## Out of scope / follow-ups

- **Typed SQL builder** — a valid-by-typing implementor of the same
  `Statement` trait (`tx.delete(…).from(…).where(…).execute()?`).
  Tracked separately:
  `issues/issue-01a0da47-70bd-7085-b2b9-1f2d1b0ec806-typed-sql-builder.md`.
- **WAL reader connection** — gated on a new turso-conformance claim:
  multiple same-process connections on one file under plain WAL,
  readers see only committed data and don't block the writer.
- **`BEGIN CONCURRENT` writers** — turso-conformance passes 24/24
  including savepoints under `BEGIN CONCURRENT`
  (`claim_savepoint_rollback_to.rs` 3a/3e); the missing claim is a
  concurrent writer alongside `replace_all`'s full
  `DELETE FROM es_events` + reinsert. Prerequisite: the turso-fork
  option that names the MVCC log `{name}-log` and checks its existence
  through the supplied IO
  (see Open path, sidecar reach), tracked in `earlye/nqaf`
  `issues/issue-01a0e610-b72a-7142-be6a-e873dd930ace-turso-mvcc-log-through-io.md`.
- **`fs` for file-backed bundle storage** (grill Q12 follow-up). If
  `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  is accepted, `storage` expands to `{ io, fs, name }`: `fs` is a
  second trait (directories, atomic rename, hardlinks and link count,
  enumeration, fsync), in the same per-group struct because db and
  bundle files must agree after a crash and snapshot together. Not a
  turso-`IO` adapter over one `fs` — RI#take-turso-io-itself rejected wrapping
  `turso_core::IO`. `fs` is added with that proposal, not now; still
  per-member, never replicated.
- **Revisiting the foreign-schema rule** if a turso port of
  `earlye/schemify` lands. YAGNI until then.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs` — the stale comment
  that is the whole stated rationale, to delete; the open path,
  no pragmas, no created/opened signal.
- `event-sorcerer-sdk/src/storage/log.rs`
  (this file and `state_machine.rs` hold the `create_dir_all` calls to
  delete)
- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `event-sorcerer-sdk/src/storage/event_store.rs`
- `event-sorcerer-sdk/src/storage/demux.rs` — savepoints
  nested inside `apply`'s transaction.
- `event-sorcerer-sdk/src/node.rs` — both stores opened from
  the same `storage_root`.
- `api/tests/cluster.rs` — must pass with only its construction changed
  (Acceptance 5).
- `turso-conformance/src/lib.rs`,
  `turso-conformance/tests/claim_savepoint_rollback_to.rs`,
  `claim_mvcc_granularity.rs` — the MVCC incantation and standing claims.
- `docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery` — no
  in-place recovery of a damaged member.
- `vision.md#storage-root-is-caller-supplied` (caller-supplied storage), `vision.md#one-file-per-group-matches-8245`,
  `docs/adr/0004-one-shared-event-store-table-per-group.md#vision-one-file-per-group` ("one file
  per group").

## Migration

None needed. There is no Dockerfile, compose file, k8s manifest or CI in
the repo; the only deployment artifacts are `dev-single/tmprocs.yml` and
`dev-cluster/tmprocs.yml`, and `dev-single/data` and `dev-cluster/data`
are both gitignored (`.gitignore:3-4@840631dfed67`). There is no installed base.

## Blocking

- `issues/resolved/resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
  — that issue must define when a group's storage is "fresh" to decide
  whether to mint a new identity. With two independently-wipeable
  stores the rule was a conjunction across both, rejected in its
  2026-09-21 grill. This issue's `open` returns `Created | Opened` by
  schema presence, which is the single answer it needs.

## Blocked by

- The turso-fork orphan-WAL policy (`earlye-forks/turso`):
  `with_orphan_wal_policy`, defaulting to `Replay`, which our open path
  will set to `Discard { empty: ZeroBytes, read_only: Ignore }`. Without it the schema-presence freshness
  check is unsound (see Open path). Tracked in `earlye/nqaf`
  `issues/issue-01a0e610-b729-7cc3-97e6-e8b99cb808f0-turso-discard-orphan-wal.md`.
  nqaf ("not-quite-a-fork") lands fork changes as replayable prompts;
  it had no `turso/` directory when this was written, so setting that
  up was a prerequisite. Landing either fork option means bumping
  event-sorcerer's turso pin. **Resolved:** the policy landed in
  `earlye-forks/turso`; this branch first pinned `4769a4b`, and main
  then moved the pin to `ff6103c3` (which contains `4769a4b`) on
  2026-11-25 (see the Grill Log entry for that date). The Acceptance 8
  claim is `turso-conformance/tests/claim_orphan_wal_policy.rs`.
  `ff6103c3` also contains upstream commit 3b59d4cc, which discards an
  orphan WAL beside an absent or 0-byte db under any policy, so the
  schema-presence check no longer depends on the fork policy alone; we
  keep the policy as a second layer of defence (see Open path).
- Precedes
  `issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
  (grill Q11).

## Grill Log

### 2026-09-24

- Q: One file with one shared connection, or one file with two
  connections under MVCC / `BEGIN CONCURRENT`? — A: One connection
  behind a mutex **now**, behind an interface that the log store and
  state machine both hold a shared reference to. Two connections are
  the *eventual* goal: multipart/MIME event bundles make large applies
  plausible, and with one connection every `append` (and log read for
  replication) waits behind them. The interface is what makes the
  later swap local — consumers ask it for a transaction rather than
  issuing raw `BEGIN`/`COMMIT`, so moving to `BEGIN CONCURRENT` on
  per-consumer connections changes the interface's internals, not its
  callers. Research behind the answer: openraft 0.9.24 already queues
  appends and vote saves behind an in-progress `install_snapshot`
  (`openraft@0.9.24:src/core/raft_core.rs:880-896,1600-1609`), so the shared mutex adds no new
  install-time stall — only `PurgeLog` runs concurrently today, and it
  would now wait. The MVCC path is viable when wanted: turso-conformance
  passes 24/24 including savepoints under `BEGIN CONCURRENT`
  (`claim_savepoint_rollback_to.rs` 3a/3e); the missing claim is a
  concurrent writer alongside `replace_all`'s full `DELETE FROM events`
  + reinsert.
- Q: What is the interface the stores share? — A: Each consumer (log
  store, state machine) holds a per-consumer handle — think
  `shared_ptr` — obtained from the opened group db. `handle.begin()`
  returns an RAII transaction guard: in mutex-land it acquires the
  (tokio, owned) mutex and issues `BEGIN`; later it issues
  `BEGIN CONCURRENT` on that handle's own connection. `tx.commit()`
  consumes the guard; dropping it uncommitted rolls back and releases.
  Handles cannot all point at one connection once concurrent: a turso
  `Connection` has one transaction state, so two `BEGIN CONCURRENT`s
  on it collide — per-consumer handles are the seam for the swap.
  Invariant: no consumer issues raw transaction-control SQL; nested
  `SAVEPOINT`s (`demux.rs`) go through the guard. The guard owns the
  failure paths too (see next entry).
- Q: How is "no raw transaction-control SQL" enforced — a SQL builder
  on the guard? — A: The guard accepts a `Statement` trait
  (`tx.execute(impl Statement)`), orthogonal to how SQL is produced.
  This issue ships one implementor: a checked raw-SQL wrapper that
  rejects statements whose leading keyword is `BEGIN`, `COMMIT`,
  `ROLLBACK`, `END` or `SAVEPOINT`. Savepoints go through
  `tx.savepoint()`, a nested guard with the same
  release-or-rollback-on-destruct behaviour. A typed, valid-by-typing
  SQL builder is a separate, later implementor of the same trait — out
  of scope here (it doesn't touch transaction lifetime, and converting
  the ~dozen fixed SQL strings is unrelated to the file merge).
- Q: Guard failure modes? — A: Accepted, with one addition: every
  failure path logs the error, including the destructor, which can't
  return it. (1) `COMMIT` fails → `ROLLBACK`, unlock, return `Err`.
  (2) Destructor without commit (`?`, early return, panic) → log,
  `ROLLBACK`, unlock. (3) Cancelled future → same path as (2).
  (4) `ROLLBACK` fails → log, mark the handle **poisoned**; every later
  `begin()` errors, so that group's storage is dead until reopened
  (tokio mutexes don't poison, so poisoning is ours). Unverified: that
  turso can run `ROLLBACK` synchronously from `Drop`; if not, (2)/(3)
  degrade to poison-on-uncommitted-drop — still safe, harsher.
- Q: Read path? — A: In mutex-land, reads take the same mutex — a read
  on the shared connection outside it would see the open
  transaction's uncommitted writes and interleave with its statements.
  Next step ("you will need it, but not now"): a dedicated reader
  connection under plain WAL (no MVCC), which lets replication's log
  reader and `get_log_state` proceed during large bundle applies.
  Gated on a new turso-conformance claim: multiple same-process
  connections on one file under plain WAL, readers see only committed
  data and don't block the writer.
- Q: Does this issue deliver the created-vs-opened signal that
  `retire-instance-flag` needs (RI#sdk-validates-instance-id-on-open)? — A: Yes — this issue
  rewrites the open path. `open` returns `Created | Opened` with the
  db. Freshness is **schema presence**, checked inside the init
  transaction (no event-sorcerer tables in `sqlite_schema` →
  `Created`), not file existence: turso creates the file on open, so a
  crash between creation and init — or a stray empty file — leaves a
  file that exists but is effectively fresh. This issue only reports
  the signal; the identity row and what to do with the signal belong
  to `retire-instance-flag`.
- Q: Two meta tables in one file — merge or keep, and what names? —
  A: Keep two, one writer each, renamed to name the openraft half that
  owns them: `meta` → `raft_log_meta` (`vote`, `last_purged`),
  `sm_meta` → `raft_state_machine_meta` (`last_applied_log`,
  `last_membership`). Both are RAFT bookkeeping, so the prefix is on
  both — `raft_meta` beside `sm_meta` would have implied the latter
  isn't. Keys are disjoint (`log.rs:90-91@840631dfed67`, `state_machine.rs:112-113@840631dfed67`)
  so a merge was safe, but one-writer-per-table keeps ownership
  structural once consumers get their own connections. No installed
  base, so renames are free. The identity row's home is
  `retire-instance-flag`'s call.
- Q: Names for the log table and the file? — A: Table `log` →
  `raft_log`. The file name is **not event-sorcerer's concern**: the
  per-group `storage` config field (RI's
  `{ groups: [ { id, instance-id, storage, peers } ] }`) is the
  database *file* path, supplied by the host, per `vision.md#storage-root-is-caller-supplied`'s
  "the library takes a path". The reference server may default it to
  `group.db`. The SDK names only the sidecars turso can't avoid
  (`{path}-wal`, MVCC's log), and `storage`'s docs must say so, so a
  host copying or wiping the file takes them too. Rejected:
  `group_{id}.db` — an id in the filename *selects* storage by
  identity instead of *checking* it, so a mistyped group id or two
  groups sharing a directory open fresh files, `open` reports
  `Created`, and RI's refuse-on-mismatch guard never fires. For `ls`
  legibility the host names the path. The stale `turso_db.rs`
  comment is deleted, not reworded. Unverified: that turso discards an
  orphan `-wal` left beside a wiped db file (SQLite does), which
  matters to the schema-presence freshness check.
- Q: Does `file-backed-bundle-storage` need `storage` to be a
  directory? — A: No. That proposal (member-side: write each bundle
  once, hardlink it from log and event store) needs a directory tree
  on one filesystem, but not the db's filesystem. *If* accepted, it
  gets its own member-config setting for where that host places bundle
  files. Like `storage`, it is **per-member and never replicated**:
  members legitimately differ (a new k8s layout joining an old one, a
  bare-metal Windows box joining an all-Linux group), so paths must
  stay out of the replicated group config — the same rule as that
  issue's "no replicated state may depend on which shape a member
  used".
- Q: Does "independent fates" (rebuild a corrupt state machine from
  the local log) defend the two-file split? — A: No; it never held.
  ADR 0007 (`docs/adr/0007-...#no-in-place-recovery`) forbids in-place recovery of a damaged member — it is
  removed and re-added by membership change with a fresh identity; no
  code rebuilds the state machine from the local log; and the default
  snapshot policy purges the log, leaving nothing to replay after the
  first compaction. A corrupt `group.db` costs one member re-added,
  which is ADR 0007's prescription for any lost storage. Single-member
  groups (`dev-single`) lose the group on corruption either way — with
  two files and a purged log, losing either file already did — so the
  merge makes nothing worse. RI#independent-fates's "can be discarded and rebuilt by
  replaying the log" is corrected accordingly.
- Q: Acceptance tests? — A: (1) `open`: nonexistent path → `Created`;
  reopen → `Opened`; empty file → `Created`; any other schema —
  foreign tables, or a partial set of ours — → **error** (init is one
  transaction, so a partial set is never ours; writing our tables into
  a stranger's db is the wrong-path mistake RI's guard exists for).
  Revisit if a turso port of `earlye/schemify` lands; YAGNI until then.
  (2) Uncommitted drop and panic-in-transaction: row absent, next
  `begin()` succeeds. (3) Cancellation: `JoinHandle::abort` on a task
  holding an open guard leaves no partial rows and no stuck mutex —
  non-negotiable, it is what justifies the guard. (4) Validation lives
  in a **newtype**, not in `execute`: the checked raw-SQL `Statement`
  implementor from Q3 can only be constructed (fallibly) from SQL whose
  leading keyword isn't `BEGIN`/`COMMIT`/`ROLLBACK`/`END`/`SAVEPOINT` —
  robust to leading whitespace, case, and leading comments — and
  `execute` takes it, so an invalid statement is unrepresentable at the
  call. Tests target the constructor; nested `savepoint()` rolls back
  independently. (5) `api/tests/cluster.rs` passes unchanged. (6)
  Commit-failure and poisoning against real turso only if turso offers
  a cheap fault-injection seam (implementer checks, doesn't build one);
  otherwise poisoning is unit-tested against a fake behind the handle's
  internal trait and the real-turso path is marked untested in the PR.
- Q: Ordering against `019f67cd` (per-group storage layout)? — A:
  Reversed: this issue goes first and owns the single file, the
  handle, the guard, and the RAFT table names. `019f67cd` shrinks to
  what is still live and unbuilt there — topic/projection-type
  metadata as an Atomic-tier projection, and projection storage. Its
  table sketch (`raft_events`, `raft_projections`, per-topic tables)
  and its `BEGIN CONCURRENT` paragraph are annotated as superseded,
  pointing here, not deleted. (`raft_events` would now mislead beside
  the separate `events` table.)
- Q: Q8 made `storage` a db file path, but `retire-instance-flag`
  Decision 1 (RI#pluggable-by-composition) made it a live `turso_core::IO` trait object —
  and storage may not be a filesystem at all. Reconcile? — A:
  `storage = { io, name }`, matching turso's own
  `Database::open_file(io, path)`. `io` is the live
  `Arc<dyn turso_core::IO>` at the SDK; the serializable
  config-for-a-trait exists only in the api crate, resolved through its
  registry (RI#pluggable-by-composition). `name` — deliberately not `path` — is an opaque,
  IO-interpreted name: a filesystem path for `PlatformIO`, a map key
  for `MemoryIO`, a lookup key for an embedded store. turso derives
  sidecars by suffixing it (`{name}-wal`, MVCC's log); the SDK names
  nothing else. The SDK makes no directories: `create_dir_all`
  (`log.rs`, `state_machine.rs`) is deleted; a parent that must
  exist is the IO's or host's concern. Reference-server default for
  `PlatformIO`: `{base}/{group-id}/group.db`. Unverified: that turso
  opens the WAL/MVCC sidecars through `io.open_file` rather than
  `std::fs` — if not, non-filesystem IOs break; worth a conformance
  claim. Reach: anything implementing turso's `IO` (named byte files,
  offset read/write/sync); non-turso storage (RI's `flat_files`) needs
  the deferred store-level trait.
- Q: How does that play with `file-backed-bundle-storage`? — A:
  `turso_core::IO` has no directories, rename, or links, all of which
  that proposal needs (atomic `proposed/`→`accepted/` rename,
  hardlinks with `st_nlink` as refcount, directory enumeration for
  snapshots, fsync). *If* it is accepted, `storage` expands to
  `{ io, fs, name }`, where `fs` is a second trait providing those —
  kept in the same per-group struct because db and bundle files must
  agree after a crash and snapshot together. Not collapsed into one
  `fs` with a turso-`IO` adapter on top: RI#take-turso-io-itself already rejected
  wrapping `turso_core::IO` (completion-based `File` makes the adapter
  costly). `fs` is added with that proposal, not now. Its backend set
  is narrower (object stores lack atomic rename/hardlinks) and its
  "one filesystem" constraint becomes "one `fs` instance".

### 2026-09-28

Research against the pinned fork, `earlye-forks/turso` @ `4b59a37`;
paths are under its `core/`.

- Q: If turso can't `ROLLBACK` from `Drop`, poison-on-uncommitted-drop
  makes every cancelled future — including openraft's shutdown — kill
  the group. Accept that fallback? — A: Moot; it can.
  `Connection::execute` drives its own IO (`turso@4b59a37:core/connection.rs:1677-1698`,
  `turso@4b59a37:core/statement.rs:674-685`), `UnixIO` is blocking syscalls on Linux
  (`turso@4b59a37:core/io/unix.rs:81-83,317-338`), full rollback is in-memory
  (`turso@4b59a37:core/storage/pager.rs:3114-3140`), and the savepoint subjournal is
  always `MemoryIO` (`turso@4b59a37:core/storage/pager.rs:1856-1871`). tokio cancels only
  at `.await`, and `execute` has none, so no statement is in flight
  when a guard drops. `Drop` rolls back synchronously inline, logs any
  error, never panics (it may run while unwinding). The
  poison-on-uncommitted-drop fallback is deleted; poisoning remains
  only for a `ROLLBACK` that actually fails. Rejected: `Drop`
  `tokio::spawn`s a rollback task owning the `OwnedMutexGuard` — panics
  without a runtime context, spawned tasks are dropped at runtime
  shutdown leaving the transaction open, and it adds ordering
  complexity for a rollback that is sync and cheap. Unverified:
  `ROLLBACK` with no active transaction probably errors.
- Q: turso replays an orphan `{name}-wal` beside a wiped db — who
  defends? — A: Only WAL-internal checksums and salts are validated
  (`turso@4b59a37:core/storage/sqlite3_ondisk.rs:1713-1754,1809-1840`) and open always
  loads the WAL if present (`turso@4b59a37:core/lib.rs:1383-1387,1957-2022`); a 0-byte db
  shows a default page 1 (`turso@4b59a37:core/lib.rs:730-736`), so the schema looks empty
  and we say `Created`. Reproduced: a committed init keeps the old
  tables hidden, including after a reopen, but `BEGIN; CREATE TABLE …;
  ROLLBACK;` resurrects the old db permanently; a crash after
  `allocate_page1` (`turso@4b59a37:core/storage/pager.rs:5182-5257`) is inferred from the
  code to do the same, not reproduced — a wiped member returns with its
  old identity and vote, what ADR 0007 exists to prevent. The
  2026-09-24 "SQLite discards it" rationale was wrong in mechanism.
  Defence: a configurable turso-fork option, off by default, on in our
  open path — discard `{name}-wal` when the db has zero pages (SQLite
  parity; confirmed by reading `pagerOpenWalIfPresent` in SQLite
  3.46.0, not run against real SQLite) — plus a turso-conformance claim
  (Acceptance 8) and `storage` docs saying wiping a db means wiping its
  sidecars. Blocks this issue. Rejected: an SDK size check through
  `io.open_file` in `open` (misses the crash-after-page-1 window);
  docs only (covers operators, not crashes).
- Q: MVCC log naming and `std::fs` reach? — A: The WAL
  (`turso@4b59a37:core/storage/wal.rs:5639`) and MVCC log (`turso@4b59a37:core/storage/journal_mode.rs:95`)
  open through `io.open_file`. But the MVCC log is
  `db_path.with_extension("db-log")` (`turso@4b59a37:core/storage/journal_mode.rs:61,90`), so
  `foo.sqlite` and `foo.db` collide, and `logical_log_exists` uses
  `std::fs` on every open (`turso@4b59a37:core/storage/journal_mode.rs:59-63`, `turso@4b59a37:core/lib.rs:1726,2100`;
  existing log in WAL mode → `Corrupt`, `turso@4b59a37:core/lib.rs:1893-1898`). Decision:
  a second configurable fork option names it `{name}-log` and checks
  existence through the supplied IO. Not blocking; prerequisite for
  `BEGIN CONCURRENT`. Known, accepted `std::fs` reach:
  `std::fs::canonicalize` (`turso@4b59a37:core/lib.rs:2045-2056`) and the process-wide
  `(dev, ino)` registry (`turso@4b59a37:core/io/mod.rs:91-99`, `turso@4b59a37:core/lib.rs:936-971,993-1004`),
  which hands two groups sharing a name one `Database` — the schema
  check says `Opened` and `retire-instance-flag`'s identity-mismatch
  guard fires, the correct outcome.
- Q: Where is the fork work tracked? — A: md-issue-track issues in
  earlye/nqaf, one per option (paths above); nqaf needs a `turso/`
  directory first.

### 2026-09-29

- Refined by nqaf grill (earlye/nqaf
  `earlye/e8b99cb808f0/turso-discard-orphan-wal`): orphan-WAL option is
  `with_orphan_wal_policy`, default `Replay`, ours
  `Discard { empty: ZeroBytes, read_only: Ignore }`; see Open path.

### 2026-10-02

Implementation-time decisions.

- Q: Should the SDK keep a path-based constructor for hosts that hand
  over a directory? — A: No. `EventSorcererNode::new(id, url, &Path)`,
  with its `create_dir_all`, `PlatformIO` construction and
  `{root}/group.db` naming, is removed. The SDK should never know
  whether its filesystem is real. The `Storage`-taking constructor,
  formerly `open`, is renamed `new` and is the only one. The hosts
  build the reference layout (`api::platform_storage`), and
  `cluster.rs` changes only its construction (Acceptance 5).
- Q: How does the freshness rule tolerate projection tables? — A: Core
  tables are prefixed `es_` (`es_raft_log`, `es_raft_log_meta`,
  `es_raft_state_machine_meta`, `es_events`, and the
  `es_events_topic_log_index` / `es_events_delete_after_id` indexes).
  An empty schema is `Created`. Every core table with no other `es_`
  table is `Opened`, and non-prefixed tables are allowed. Anything else
  is an error: a partial core set, an unknown `es_*` table, or a
  non-empty schema with no core tables. The rule is the place to relax
  or extend for core-schema migrations. See Open path and Acceptance 1.
- Q: The checked raw-SQL newtype checks only the leading keyword, so
  a multi-statement string such as `"SELECT 1; COMMIT"` gets past it.
  Close that now? — A: Accepted for now. The typed SQL builder
  (`issues/issue-01a0da47-70bd-7085-b2b9-1f2d1b0ec806-typed-sql-builder.md`)
  closes it.

### 2026-10-05

- Q: Does `CheckpointFailed` from `COMMIT` mean the commit failed? —
  A: No; turso raises it only for IO errors during the post-commit
  checkpoint, after the WAL is durable, and means to skip rollback
  (`turso@4769a4b:core/vdbe/mod.rs:1738-1752`). The WAL frames are written, fsynced under
  the default `SyncMode::Full` and published before the commit is
  marked for auto-checkpoint (`turso@4769a4b:core/storage/pager.rs:4286-4397`).
  The guard treats it as committed and poisons only if a
  transaction remains open. Pinned by
  `claim_checkpoint_failed_is_durable.rs` so an upstream change is
  caught at the next pin bump.

  The claim is red at `4769a4b`. `abort()` does try to roll back
  (`turso@4769a4b:core/vdbe/mod.rs:2750-2755`), `Pager::rollback_tx` releases the WAL write
  lock a second time (`turso@4769a4b:core/storage/pager.rs:3166`), and the always-on
  `turso_assert!` in `WalFile::end_write_tx` (`turso@4769a4b:core/storage/wal.rs:3367`)
  panics, so `COMMIT` panics instead of returning `CheckpointFailed`.
  The commit is durable regardless. Only an IO that reports write errors
  through the completion (io_uring, a host-supplied IO) reaches that
  path. Unix `PlatformIO` returns them directly, `commit_tx` swallows
  the checkpoint error (`turso@4769a4b:core/storage/pager.rs:3100-3106`), and `COMMIT`
  returns `Ok`; that case is pinned green in the same file.

### 2026-11-25

- The turso pin in this repo moved from `4b59a37` to `ff6103c3`
  (`issues/issue-01a2132e-bee6-77bc-8f28-1f66d8740ac4-update-turso-to-latest-fork.md`).
  The orphan-WAL policy is present at `ff6103c3` and was not present
  at `4b59a37`: `DatabaseOpts::with_orphan_wal_policy(OrphanWalPolicy)`,
  default `Replay`, with
  `Discard { empty: EmptyDb::{ZeroBytes, OneByte, InvalidHeader}, read_only: ReadOnlyOrphanWal::{Ignore, Replay} }`
  (`core/database.rs`). So the pin-bump prerequisite under "Blocked by"
  is met. Merged into this branch, which had pinned `4769a4b`;
  `ff6103c3` contains `4769a4b`, so the branch takes the newer pin.
- The `{name}-log` MVCC log rename has not landed at `ff6103c3`:
  `turso@ff6103c:core/storage/journal_mode.rs:61,90` still use
  `db_path.with_extension("db-log")`. It needs another fork change and
  another pin bump.
- Q: The control test `control_replay_resurrects_the_wiped_db` fails at
  `ff6103c3`: after the reopen the tables are `[]`, not
  `["old_t", "old_v"]`. Why, and what should we do? — A: Upstream
  commit 3b59d4cc (tursodatabase#7995) closes the hazard for absent and
  0-byte dbs. On a read-write open it discards a WAL with frames beside
  such a db, whatever the `OrphanWalPolicy` (fork
  `core/database.rs`, the `HeaderValidationState::OpenWal` arm). The
  probe still builds a real orphan WAL, but the open truncates it. We
  flipped the control so that it pins the upstream behaviour:
  `replay_discards_an_orphan_wal_beside_an_absent_db` and
  `replay_discards_an_orphan_wal_beside_a_zero_byte_db` assert that
  under `Replay` the old tables do not come back. Their purpose is to
  catch an upstream regression at the next pin bump. We keep the
  `discard_*` tests and keep `Discard` on the open path as a second
  layer of defence, although at `ff6103c3` those tests no longer
  distinguish the two policies for absent or 0-byte dbs.
- The first test in `claim_checkpoint_failed_is_durable.rs`
  (`checkpoint_failed_from_commit_leaves_a_durable_commit`), which was
  red at `4769a4b` (see 2026-10-05), is green at `ff6103c3`.
- Merging `origin/main` brought in #24, which adds the `link_edges`
  reverse index over `es-links`. In this branch it is `es_link_edges`
  (with index `es_link_edges_source_id`), it is created with the other
  core tables, and it is part of the core set that `classify_schema`
  checks, so a db that lacks it is a partial core set and is refused.
  Its inserts take the caller's `&Conn`, so they land in the same part
  savepoint as the event insert they accompany, and `replace_all`
  rebuilds them inside the install transaction. Main put
  `PRAGMA foreign_keys = ON` in the init SQL, which here runs only on
  creation, so `turso_db::open` now runs the pragma on its connection
  before the init transaction, on every open.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
