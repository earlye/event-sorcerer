# One turso db per group: merge `raft_log.db` and `state_machine.db`

## Context

A group's storage is two turso files today —
`{storage_root}/raft_log.db` and `{storage_root}/state_machine.db`,
opened independently by `LogStore::open` and `StateMachineStore::open`
(`event-sorcerer-sdk/src/node.rs:76-77`). This issue makes it **one turso db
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

The only written rationale refutes itself. `turso_db.rs:4-7` says the
stores "each get their own file per `vision.md`'s 'one file per group'
framing (here: one file per store, per node)" — while `vision.md:2603`
actually says:

> SQLite is single-writer-per-file even in WAL mode — not obviously a
> problem since RAFT already serializes writes through one leader per
> group (**one file per group** matches `8245` cleanly)

quoted forward into `docs/adr/0004-one-shared-event-store-table-per-group.md:17`.
So the code cites the doc while inverting it, and the comment is stale
on its own terms.

Surfaced 2026-09-21 while grilling
`issues/issue-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`,
where the two-file layout forces the freshness rule for instance
identity to be a conjunction across two independently-wipeable stores.

## Relationship to the per-group storage layout issue

`issues/issue-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
already made the one-file decision. Its line 6 records that it began as
exactly this question — "What started as 'does a group's log and state
machine need separate files' grew into a full per-group storage
design" — and its line 86 settles it:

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
  `storage/log.rs:36-37`
- `sm_meta(key TEXT PRIMARY KEY, value_json BLOB NOT NULL)` —
  `storage/state_machine.rs:39`
- `events(id, log_index, part, topic, event_kind, headers, body,
  ingested_at, delete_after)` plus `events_topic_log_index` and
  `events_delete_after_id` — `storage/event_store.rs:37-49`, already
  concatenated into the state machine's init SQL at
  `state_machine.rs:71`

The placeholder `applied(log_index, payload)` table that other issues
cite at `state_machine.rs:35` is already gone (removed by `87c4bbc`,
increment two); the state machine file holds only `sm_meta` and
`events`.

**Decision — rename the RAFT tables, keep two meta tables, one writer
each** (grill Q7, Q8):

| today | merged | writer | keys |
| --- | --- | --- | --- |
| `log` | `raft_log` | log store | — |
| `meta` | `raft_log_meta` | log store | `vote`, `last_purged` (`log.rs:42-43`) |
| `sm_meta` | `raft_state_machine_meta` | state machine | `last_applied_log`, `last_membership`, `current_snapshot` (`state_machine.rs:44-46`) |
| `events` | `events` (unchanged) | state machine | — |

Keys are disjoint so a merge of the meta tables was safe, but
one-writer-per-table keeps ownership structural once consumers get
their own connections. The `raft_` prefix is on both meta tables
because both are RAFT bookkeeping. No installed base, so renames are
free. Where the identity row lives is `retire-instance-flag`'s call.

## Concurrency

openraft 0.9 runs the log and the state machine on **different tasks**:
log IO on the `RaftCore` task, the state machine on its own spawned
worker (`openraft/src/core/sm/worker.rs:43-55`, and
`src/docs/internal/threading.md:5-9,28-30`). So `append` and `apply`
genuinely interleave.

Each store holds its own `Arc<Mutex<Arc<turso_core::Connection>>>`
(`log.rs:46-47`, `state_machine.rs:64-65`), and a turso `Connection` has
one transaction state, so today's two bare `BEGIN`/`COMMIT` sites
cannot see each other once they share a file. Both stores use raw SQL
transaction control — `log.rs:195-218` (`append`),
`state_machine.rs:208-225` (`apply`), `state_machine.rs:247-280`
(`install_snapshot`), and `demux.rs:83,104-109`
(`SAVEPOINT`/`ROLLBACK TO`/`RELEASE` nested inside `apply`'s `BEGIN`).

The two options considered:

1. **One file, one shared connection.** Correct — the mutex prevents
   interleaved `BEGIN` — but log appends wait behind a slow `apply`.
2. **One file, two connections.** Needs `PRAGMA journal_mode = mvcc` and
   `BEGIN CONCURRENT`. turso's WAL write lock is per-file
   (`core/storage/wal.rs:885-890`), our open path sets no pragma at all
   (`turso_db.rs:9-16`), and MVCC "is controlled only by the database
   header" (`turso core/lib.rs:1854`). Upstream-experimental; the
   turso-conformance crate guards it (`turso-conformance/src/lib.rs:15-25`,
   `tests/claim_mvcc_granularity.rs`).

**openraft already serializes the worst case.** 0.9.24 queues appends
and vote saves behind an in-progress `install_snapshot`
(`raft_core.rs:880-896,1600-1609`), so a shared mutex adds no new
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
  keyword is `BEGIN`, `COMMIT`, `ROLLBACK`, `END` or `SAVEPOINT` —
  robust to leading whitespace, case and leading comments. Validation
  lives in the constructor, so an invalid statement is unrepresentable
  at the call.
- **Savepoints** go through `tx.savepoint()`, a nested guard with the
  same release-or-rollback-on-drop behaviour. `demux.rs`'s raw
  `SAVEPOINT`/`ROLLBACK TO`/`RELEASE` move onto it.
- **Failure modes**, each of which **logs** the error (including the
  destructor, which cannot return it):
  1. `COMMIT` fails → `ROLLBACK`, unlock, return `Err`.
  2. Drop without commit (`?`, early return, panic) → log, `ROLLBACK`,
     unlock.
  3. Cancelled future → same path as (2).
  4. `ROLLBACK` fails → log, mark the handle **poisoned**; every later
     `begin()` errors, so the group's storage is dead until reopened.
     tokio mutexes don't poison, so poisoning is ours.

  Unverified: that turso can run `ROLLBACK` synchronously from `Drop`.
  If not, (2)/(3) degrade to poison-on-uncommitted-drop — still safe,
  harsher.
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

- ADR 0007:41-58 forbids in-place recovery of a damaged member — it is
  removed and re-added by membership change with a fresh identity.
- No code rebuilds the state machine from the local log.
- The default snapshot policy purges the log, so after the first
  compaction there is nothing to replay.

A corrupt merged db costs one member re-added, which is ADR 0007's
prescription for any lost storage. Single-member groups (`dev-single`)
lose the group on corruption either way — with two files and a purged
log, losing either file already did — so the merge makes nothing worse.

## Open path

`turso_db::open` (`turso_db.rs:8-18`) is rewritten (grill Q6, Q8, Q10,
Q12):

- **`storage = { io, name }`**, supplied by the host per
  `vision.md:1063` and matching turso's own
  `Database::open_file(io, path)`. `io` is the live
  `Arc<dyn turso_core::IO>` at the SDK; the serializable config for it
  exists only in the api crate, resolved through its registry
  (RI:55-63). `name` — deliberately not `path` — is **opaque and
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
- **Sidecars.** turso derives them by suffixing `name` (`{name}-wal`,
  and MVCC's log once enabled). The SDK documents them on `storage`, so
  a host copying or wiping the db takes them too.
- **`open` returns `Created | Opened`** alongside the db. Freshness is
  **schema presence**, checked inside the init transaction, not file
  existence — turso creates the file on open, so a crash between
  creation and init, or a stray empty file, leaves a file that exists
  but is fresh:
  - no event-sorcerer tables in `sqlite_schema` → create them, `Created`;
  - exactly our tables → `Opened`;
  - anything else — foreign tables, or a partial set of ours → **error**.
    Init is one transaction, so a partial set is never ours; writing our
    tables into a stranger's db is the wrong-path mistake
    `retire-instance-flag`'s guard exists for.

  This issue only reports the signal; the identity row and what to do
  with the signal belong to `retire-instance-flag`.
- The stale `turso_db.rs:4-7` comment is **deleted**, not reworded.
- **The SDK makes no directories.** The per-store
  `std::fs::create_dir_all(storage_root)` calls (`log.rs:52`,
  `state_machine.rs:70`) are **deleted**; a parent that must exist is
  the IO's or the host's concern.
- Unverified: that turso discards an orphan `-wal` left beside a wiped
  db file (SQLite does). The schema-presence check depends on it.
- Unverified: that turso opens the WAL/MVCC sidecars through
  `io.open_file` rather than `std::fs`. If not, non-filesystem IOs
  break. See Acceptance 7.

## Acceptance

1. `open`: nonexistent name → `Created`; reopen → `Opened`; empty file →
   `Created`; foreign tables, or a partial set of ours → error.
2. Uncommitted drop, and panic inside a transaction: the row is absent
   and the next `begin()` succeeds.
3. Cancellation: `JoinHandle::abort` on a task holding an open guard
   leaves no partial rows and no stuck mutex. Non-negotiable — it is
   what justifies the guard.
4. The checked raw-SQL newtype's constructor rejects
   `BEGIN`/`COMMIT`/`ROLLBACK`/`END`/`SAVEPOINT` through leading
   whitespace, mixed case and leading comments. A nested `savepoint()`
   rolls back independently of its enclosing transaction.
5. `api/tests/cluster.rs` passes unchanged.
6. Commit failure and poisoning: against real turso only if turso
   offers a cheap fault-injection seam (check; don't build one).
   Otherwise poisoning is unit-tested against a fake behind the
   handle's internal trait, and the real-turso path is marked untested
   in the PR.
7. New turso-conformance claim: turso opens the WAL (and, under MVCC,
   the MVCC log) sidecars through `io.open_file` on the supplied IO,
   never `std::fs` — e.g. a `MemoryIO`-backed db leaves nothing on
   disk and its sidecars appear as `{name}`-suffixed files in the IO.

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
  concurrent writer alongside `replace_all`'s full `DELETE FROM events`
  + reinsert.
- **`fs` for file-backed bundle storage** (grill Q12 follow-up). If
  `issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  is accepted, `storage` expands to `{ io, fs, name }`: `fs` is a
  second trait (directories, atomic rename, hardlinks and link count,
  enumeration, fsync), in the same per-group struct because db and
  bundle files must agree after a crash and snapshot together. Not a
  turso-`IO` adapter over one `fs` — RI:96-112 rejected wrapping
  `turso_core::IO`. `fs` is added with that proposal, not now; still
  per-member, never replicated.
- **Revisiting the foreign-schema rule** if a turso port of
  `earlye/schemify` lands. YAGNI until then.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs:4-7` — the stale comment
  that is the whole stated rationale, to delete; `:8-18` the open path,
  no pragmas, no created/opened signal.
- `event-sorcerer-sdk/src/storage/log.rs:36-37,42-43,46-47,52-53,195-218`
  (`:52` and `state_machine.rs:70` are the `create_dir_all` calls to
  delete)
- `event-sorcerer-sdk/src/storage/state_machine.rs:39,44-46,64-65,70-72,208-225,247-280`
- `event-sorcerer-sdk/src/storage/event_store.rs:37-49`
- `event-sorcerer-sdk/src/storage/demux.rs:83,104-109` — savepoints
  nested inside `apply`'s transaction.
- `event-sorcerer-sdk/src/node.rs:61,76-77` — both stores opened from
  the same `storage_root`.
- `api/tests/cluster.rs` — must pass unchanged.
- `turso-conformance/src/lib.rs:15-25`,
  `turso-conformance/tests/claim_savepoint_rollback_to.rs`,
  `claim_mvcc_granularity.rs` — the MVCC incantation and standing claims.
- `docs/adr/0007-group-creation-requires-peer-agreement.md:41-58` — no
  in-place recovery of a damaged member.
- `vision.md:1063` (caller-supplied storage), `vision.md:2603`,
  `docs/adr/0004-one-shared-event-store-table-per-group.md:17` ("one file
  per group").

## Migration

None needed. There is no Dockerfile, compose file, k8s manifest or CI in
the repo; the only deployment artifacts are `dev-single/tmprocs.yml` and
`dev-cluster/tmprocs.yml`, and `dev-single/data` and `dev-cluster/data`
are both gitignored (`.gitignore:3-4`). There is no installed base.

## Blocking

- `issues/issue-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
  — that issue must define when a group's storage is "fresh" to decide
  whether to mint a new identity. With two independently-wipeable
  stores the rule was a conjunction across both, rejected in its
  2026-09-21 grill. This issue's `open` returns `Created | Opened` by
  schema presence, which is the single answer it needs.

## Blocked by

- Nothing. Precedes
  `issues/issue-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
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
  (`raft_core.rs:880-896,1600-1609`), so the shared mutex adds no new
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
  `retire-instance-flag` needs (RI:167-172)? — A: Yes — this issue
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
  isn't. Keys are disjoint (`log.rs:42-43`, `state_machine.rs:44-45`)
  so a merge was safe, but one-writer-per-table keeps ownership
  structural once consumers get their own connections. No installed
  base, so renames are free. The identity row's home is
  `retire-instance-flag`'s call.
- Q: Names for the log table and the file? — A: Table `log` →
  `raft_log`. The file name is **not event-sorcerer's concern**: the
  per-group `storage` config field (RI's
  `{ groups: [ { id, instance-id, storage, peers } ] }`) is the
  database *file* path, supplied by the host, per `vision.md:1063`'s
  "the library takes a path". The reference server may default it to
  `group.db`. The SDK names only the sidecars turso can't avoid
  (`{path}-wal`, MVCC's log), and `storage`'s docs must say so, so a
  host copying or wiping the file takes them too. Rejected:
  `group_{id}.db` — an id in the filename *selects* storage by
  identity instead of *checking* it, so a mistyped group id or two
  groups sharing a directory open fresh files, `open` reports
  `Created`, and RI's refuse-on-mismatch guard never fires. For `ls`
  legibility the host names the path. The stale `turso_db.rs:4-7`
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
  ADR 0007:41-58 forbids in-place recovery of a damaged member — it is
  removed and re-added by membership change with a fresh identity; no
  code rebuilds the state machine from the local log; and the default
  snapshot policy purges the log, leaving nothing to replay after the
  first compaction. A corrupt `group.db` costs one member re-added,
  which is ADR 0007's prescription for any lost storage. Single-member
  groups (`dev-single`) lose the group on corruption either way — with
  two files and a purged log, losing either file already did — so the
  merge makes nothing worse. RI:386's "can be discarded and rebuilt by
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
  Decision 1 (RI:55-128) made it a live `turso_core::IO` trait object —
  and storage may not be a filesystem at all. Reconcile? — A:
  `storage = { io, name }`, matching turso's own
  `Database::open_file(io, path)`. `io` is the live
  `Arc<dyn turso_core::IO>` at the SDK; the serializable
  config-for-a-trait exists only in the api crate, resolved through its
  registry (RI:55-63). `name` — deliberately not `path` — is an opaque,
  IO-interpreted name: a filesystem path for `PlatformIO`, a map key
  for `MemoryIO`, a lookup key for an embedded store. turso derives
  sidecars by suffixing it (`{name}-wal`, MVCC's log); the SDK names
  nothing else. The SDK makes no directories: `create_dir_all`
  (`log.rs:52`, `state_machine.rs:70`) is deleted; a parent that must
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
  `fs` with a turso-`IO` adapter on top: RI:96-112 already rejected
  wrapping `turso_core::IO` (completion-based `File` makes the adapter
  costly). `fs` is added with that proposal, not now. Its backend set
  is narrower (object stores lack atomic rename/hardlinks) and its
  "one filesystem" constraint becomes "one `fs` instance".
