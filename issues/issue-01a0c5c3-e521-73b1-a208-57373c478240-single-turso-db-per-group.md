# One turso db per group: merge `raft_log.db` and `state_machine.db`

## Context

A group's storage is two turso files today —
`{storage_root}/raft_log.db` and `{storage_root}/state_machine.db`,
opened independently by `LogStore::open` and `StateMachineStore::open`
(`event-sorcerer-sdk/src/node.rs:76-77`). This issue is to make it one
`group.db`.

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
already made this decision. Its line 6 records that it began as exactly
this question — "What started as 'does a group's log and state machine
need separate files' grew into a full per-group storage design" — and
its line 86 settles it:

> **Storage layout: one shared turso file per group, many tables, not
> one file per topic/type.** Considered and rejected: physically
> separate files … this buys write-lock isolation but loses cross-table
> atomicity (an event write and its Atomic-tier projection update can't
> be one transaction across two files).

Lines 149-150 list `log.rs`, `state_machine.rs` and `turso_db.rs` as
"current two-file-per-node layout, to be superseded."

**This issue is the extracted, focused merge** — the file consolidation
and its concurrency consequences only, not the wider layout design
(per-topic tables, projection storage, bundle storage) that `019f67cd`
also carries. If that issue is worked first, this one is subsumed.

## Schema is not the problem

The union is clean. Four distinct table names and two distinct index
names, zero collisions:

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

Concatenating the three init strings is valid SQL today. The
`meta`/`sm_meta` naming is the tell: someone picked non-colliding names
across two files that never required it.

## Concurrency is the problem

openraft 0.9 runs the log and the state machine on **different tasks**:
log IO on the `RaftCore` task, the state machine on its own spawned
worker (`openraft/src/core/sm/worker.rs:43-55`, and
`src/docs/internal/threading.md:5-9,28-30`). So `append` and `apply`
genuinely interleave.

Each store holds its own `Arc<Mutex<Arc<turso_core::Connection>>>`
(`log.rs:46-47`, `state_machine.rs:63-64`), and a turso `Connection` has
one transaction state, so today's two bare `BEGIN`/`COMMIT` sites
cannot see each other. Both stores use raw SQL transaction control —
`log.rs:195-218` (`append`), `state_machine.rs:208-225` (`apply`),
`state_machine.rs:247-280` (`install_snapshot`), and `demux.rs:83,104-109`
(`SAVEPOINT`/`ROLLBACK TO`/`RELEASE` nested inside `apply`'s `BEGIN`).

Two options, both with costs:

1. **One file, one shared connection.** Correct — the mutex prevents
   interleaved `BEGIN` — but it puts log appends behind a slow `apply`,
   `install_snapshot`'s full `replace_all` included. A snapshot install
   becomes a log-append stall rather than an isolated one.
2. **One file, two connections.** Needs `PRAGMA journal_mode = mvcc` and
   `BEGIN CONCURRENT`. turso's WAL write lock is per-file
   (`core/storage/wal.rs:885-890`), our open path sets no pragma at all
   (`turso_db.rs:9-16`), and MVCC "is controlled only by the database
   header" (`turso core/lib.rs:1854`). This is the upstream-experimental
   path that the turso-conformance crate exists to guard —
   `turso-conformance/src/lib.rs:15-25` shows the incantation and
   `tests/claim_mvcc_granularity.rs` is the standing verification.
   `019f67cd:104-120` already banked on `BEGIN CONCURRENT` for the
   merged layout and flagged it as experimental.

## What the split buys, which the merge must not silently discard

**Independent fates.** A corrupt or truncated `state_machine.db` can be
discarded and rebuilt by replaying `raft_log.db`, because the two files
fail independently. Nobody wrote this down as the reason for the split,
but it is the strongest real defence of the current layout, and a merged
file loses it — one corrupt `group.db` loses the log too. Whether that
matters depends on whether log replay from a peer is considered
sufficient recovery.

`issues/issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
is circling adjacent territory: "one physical copy per member,
referenced by both the RAFT log and the event store under independent
lifetimes."

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs:4-7` — the stale comment
  that is the whole stated rationale; `:9-16` the open path, no pragmas.
- `event-sorcerer-sdk/src/storage/log.rs:36-37,46-47,53,195-218`
- `event-sorcerer-sdk/src/storage/state_machine.rs:39,63-64,72,208-225,247-280`
- `event-sorcerer-sdk/src/storage/event_store.rs:37-49,53`
- `event-sorcerer-sdk/src/storage/demux.rs:83,104-109` — savepoints
  nested inside `apply`'s transaction.
- `event-sorcerer-sdk/src/node.rs:76-77` — both opened from the same
  `storage_root`.
- `turso-conformance/src/lib.rs:15-25` — the MVCC incantation and why
  two connections are the point.
- `vision.md:2603`, `docs/adr/0004-one-shared-event-store-table-per-group.md:17`
  — "one file per group", which the code does not do.

## Migration

None needed. There is no Dockerfile, compose file, k8s manifest or CI in
the repo; the only deployment artifacts are `dev-single/tmprocs.yml` and
`dev-cluster/tmprocs.yml`, and `dev-single/data` and `dev-cluster/data`
are both gitignored (`.gitignore:3-4`). There is no installed base.

## Blocking

- `issues/issue-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
  — that issue must define when a group's storage is "fresh", in order
  to decide whether to mint a new instance identity. With two
  independently-wipeable stores the rule has to be a conjunction across
  both, which was rejected during the 2026-09-21 grill as problematic.
  One `group.db` makes freshness a single unambiguous answer and the
  question disappears.

## Blocked by

- Nothing, but see the relationship to `019f67cd` above: that issue
  subsumes this one if worked first.
