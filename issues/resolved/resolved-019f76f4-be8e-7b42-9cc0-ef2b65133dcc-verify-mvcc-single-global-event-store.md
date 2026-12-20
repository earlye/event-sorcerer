# Verify MVCC conflict detection works with a single global per-group event store

> **Verified 2026-09-03 — both claims hold. No NQAF ask needed.**
> `turso-conformance` is written and passing against turso `4b59a37`:
> conflict detection is genuinely **row-granular** (first-committer-wins,
> per row key) for batched adjacent-key appends, for concurrent
> time-ordered-key upserts, and for scattered-key upserts; and
> `FOREIGN KEY ... ON DELETE CASCADE` fires in both directions. A
> same-row control test conflicts as expected, so the passes are not a
> false green from a probe that never overlapped. Run with
> `just conformance`. Details in the Results section below; the suite
> stays in place as a regression guard against NQAF re-mirrors, which
> is why it is permanent rather than a spike.

## Context

Surfaced while grilling `resolved-019f3da9` (implement admin UI)'s
Events-tab UI design, which led to reconsidering
`issue-019f6bef-...-event-topic-index.md`'s scope (expanding from a
thin `id -> topic` pointer into a genuine global per-group event store
holding full event content). `per-group-storage-layout`'s original
per-topic-table split was specifically motivated by turso's MVCC
(`BEGIN CONCURRENT`) giving real, non-contending concurrent writers
when different topics touch disjoint *tables*. If everything collapses
into one shared table (different topics as disjoint *rows* within it,
not disjoint tables), the open question is whether turso's actual MVCC
conflict-detection operates at row granularity (preserving the same
non-contention property) or something coarser (e.g. page or
table-level), which would reintroduce the write-contention problem the
per-topic split was built to avoid.

**Commitment, matching the precedent already set for `BEGIN CONCURRENT`
itself in `per-group-storage-layout`:** verify this empirically — not
assumed either way, consistent with this project's "trust but verify
the storage engine's own claims" practice already applied to turso
repeatedly throughout this design. If real row-level conflict detection
does *not* hold, commit to using NQAF (`standards.md`) to
request/patch that behavior into `earlye-forks/turso`, rather than
reverting to per-topic tables by default.

This was **not** blocked on "once there's code to test," as originally
written. Every claim here is a property of the dependency, not of
event-sorcerer: two `turso_core` connections and a table are enough.
That deferral is what had kept the issue idle, and dropping it is what
let verification finish in the same sitting, ahead of the global-store
implementation it gates.

## The concurrent writer set

Granularity only needs to hold for writer pairs that genuinely overlap
in time. Enumerating them corrects the original framing:

**Funneled — not concurrent, regardless of table layout.** Every
*published* event, however it arrives. Many **Event apprentices** on
many connections, or many ordinary publishers, all converge on the
group's single authoritative writer: a group's RAFT log is a total
order, openraft's `RaftCore` is one task, and both `append_to_log` and
`apply` are serialized by it (`state_machine.rs:722@840631dfed67` — `apply(&mut
self, entries)`; `apply_entries` at `:812@840631dfed67` iterates in commit
order). Upstream connection count multiplies concurrency *before*
storage, then funnels. So **topic-vs-topic contention never
materialises for published events** — which is the specific rationale
`per-group-storage-layout` gave for the per-topic split, and it does
not survive contact with the applier being serial.

**Genuinely concurrent — these are what the probe must model.**

- **External-tier projection writes**, which
  `topic-projection-unification-consequences` (open question 1) records
  as "skip RAFT consensus entirely" today. They arrive on arbitrary
  connections and write projection tables directly, never passing
  through the applier — concurrent with each other *and* with
  `apply()`. This, not topic diversity, is the real source of
  concurrent writers.
- **`apply()`'s own transaction vs. openraft's log append** —
  `raft_events` vs. the demuxed tables, different tables in one file.
- **TTL-eviction chunks vs. `apply()`** — the chunked, self-paced
  `DELETE` loop from `per-group-storage-layout`.
- **`recalculateExisting` bulk `UPDATE` vs. everything** — the
  retroactive-TTL recalculation from `global-per-group-event-store`.

Multiple **sorcerer groups** co-resident on one **Instance** are also
concurrent, but across separate per-group files — irrelevant to
in-file table/row granularity.

## What the probe tests, and why that shape

**Concurrent appends with adjacent keys, not updates of well-separated
rows.** SQLite's own `BEGIN CONCURRENT` detects conflicts at *database
page* granularity, and its documented worst case is exactly
monotonically-increasing-key appends into a single table: every writer
targets the same rightmost B-tree leaf page, so they conflict
unconditionally. An event store is the canonical monotonic-append
workload, so it sits directly on that pathology. Turso's MVCC is a
separate, row-versioned implementation rather than SQLite's page-set
approach, so row granularity is plausible — but a probe that contends
*updates to rows far apart in the table* would pass under page
granularity too, and hand back a false green. The append case is the
load-bearing one.

**Batching sharpens this rather than relaxing it.** `apply_entries`
is expected to gain a policy that commits a whole batch of entries in
one turso transaction for throughput, rather than one transaction per
entry. That reduces transaction count but widens each transaction's
write set to N rows, which under coarse granularity makes overlap with
a concurrent writer near-certain and makes each retry cost the whole
batch. The probe should therefore contend *batched* appends, matching
the intended write shape, not single-row ones.

**Assertion shape: boolean, not throughput.** "Did the second
concurrent transaction commit, or come back with a conflict?" — open
two connections, `BEGIN CONCURRENT` on both, batched adjacent-key
inserts in both, commit both, assert both succeed. Deterministic under
a controlled interleaving, with no timing and no flake. Explicitly
*not* "measure writes/sec," which would be flaky and would not isolate
granularity anyway.

## Where verification lives: `turso-conformance`

A dedicated crate, a workspace `exclude` rather than a member, whose
claim tests are **allowed to be red** whenever a pinned property does
not hold — the NQAF backlog in runnable form. Run it with
`just conformance`, deliberately not part of `just test`. Full
rationale, alternatives, and consequences in
`docs/adr/0003-turso-conformance-crate.md`; the standing convention in
`standards.md`. Mechanics confirmed by trial, not assumed: the root
build never compiles it (`cargo metadata` lists only
`event-sorcerer-sdk` and `api`), a red claim shows up only when the
suite is run on purpose, and the smoke-green/claim-red split is
distinguishable from a compile failure (which reports zero tests
rather than a passing smoke test).

Both current claims are green as of 2026-09-03 — see Results.

The reason it must be a permanent suite rather than a one-time spike
is `standards.md`'s own NQAF mechanism: mirror-then-reapply resets the
fork to fresh upstream and replays patch prompts through an agent to
reconstruct changes from scratch. That reconstruction is lossy and
agent-mediated, so a patched-in property can silently vanish on
re-mirror — and the failure mode is not a compile error but a
throughput regression under concurrent load, invisible to every other
test. The same exposure exists even if turso is row-granular natively,
since `BEGIN CONCURRENT` is tagged experimental upstream.

**Claims to pin, gathered here rather than spread across issues.**
They differ in severity — see below.

1. **MVCC conflict-detection granularity** — row, not page or table:
   can two connections write one table at once without blocking each
   other, given they touch different rows? One probe, two motivating
   pairs, because only the second one actually occurs:
   - **1a — monotonic-key batched appends** (the event store).
     *Informational.* That table has one latency-sensitive writer, so
     the layout holds either way (see Severity, below).
   - **1b — concurrent upserts from two connections, with both
     scattered and time-ordered keys** (per-type projection tables).
     *The load-bearing case.* Two External-tier projectors writing
     different entities of the same projection type genuinely happen
     at once and, unlike every other contending pair here, cannot be
     made to take turns — serializing them behind `apply()` would
     surrender the whole reason that tier skips consensus. Time-ordered
     keys matter as a separate shape because uuidv7 entity ids cluster
     newly-created rows on the rightmost leaf page, so under page
     granularity a burst of new same-type entities would conflict on
     nearly every commit.
2. **`FOREIGN KEY ... ON DELETE CASCADE`** — folded in from
   `global-per-group-event-store`, whose `link_edges` two-FK cleanup
   design depends on it entirely. Turso's `COMPAT.md` confirms general
   `FOREIGN KEY` / `PRAGMA foreign_keys` support, but not the cascade
   *action* specifically. *Blocking.*

Both shared the same fallback had they failed: NQAF-patch
`earlye-forks/turso`, not redesign around the gap. Neither failed, so
the fallback went unused.

## Severity, as assessed before the results came in

Recorded because it shaped what got tested and how hard: the MVCC
claim was judged informational and the cascade claim blocking. Both
then passed, so the severity split changed nothing in the end — but it
is the reasoning that would have governed if either had failed.

The original framing had this issue gating
`global-per-group-event-store` outright. It no longer does, because
the shared event-store table turns out to have **exactly one
latency-sensitive writer**. Walking the contending pairs against that
table specifically: `apply()` is the only writer that inserts events,
and it is serial; TTL-eviction chunks and `recalculateExisting` also
write it but are background, latency-insensitive and already chunked,
so they may simply take the same connection lock `apply()` uses —
`per-group-storage-layout`'s nicety duration already exists to stop
such a run starving publish traffic. Log append writes `raft_events`,
a different table. External-tier projection writes are the genuinely
concurrent, latency-sensitive ones, but they write
`{type-id}_projections`, which stay separate per projection type and
are not being collapsed by this design.

So **the single-shared-table layout is correct even under table-level
granularity** (`docs/adr/0004-one-shared-event-store-table-per-group.md`).
Row granularity was still worth having — it is what lets eviction
proceed without pausing appends — but as a performance property, not a
design prerequisite. (Turso turned out to provide it, so eviction does
run concurrently and the lock-sharing arrangement above is available
but unnecessary.)

**But the granularity question moved rather than disappearing.** What
was informational was granularity *for the event store*. Retargeted at
concurrent same-type projection upserts (claim 1b), it was the most
consequential unverified property in the design — the one contending
pair with no serialization escape hatch. That is why 1b, not 1a, is
what the probe was built around.

**No latency guarantee is owed to a projector, but optimizing this was
an explicit goal.** Had concurrent same-type upserts conflicted, they
would retry; retry is correctness-safe (a `PUT` is an idempotent
upsert, so running twice is harmless) and the External tier promises a
projector no bound on how long its write takes. Sustained retry under
load would therefore have been the projector's problem in the
contractual sense — but still a throughput ceiling worth raising, which
is why 1b was treated as an optimization target and a legitimate NQAF
ask rather than shrugged off because no promise was broken. It passed,
so there is no ceiling to raise.

`ON DELETE CASCADE` moved the other way and was the one blocking
claim: collapsing into one table is exactly what makes native cascade
possible for `link_edges`, and there is no graceful degradation if it
is absent, only a return to the custom `AFTER DELETE` trigger that
per-event `delete-after` was celebrated for eliminating. It passed in
both directions.

Also note the pre-committed fallback's premise had shifted before any
of this ran. "NQAF-patch rather than reverting to per-topic tables by
default" framed NQAF as the better of two options; with topic-vs-topic
contention shown not to exist, reverting to per-topic tables was never
a fix for the pairs that actually contend. NQAF was the only option,
not the preferred one — and in the event, not needed.

**Checked and clear:** the subscribe/ack path adds no writer. Ack/nack
and follow-on events travel back over the same WebSocket and are
ordinary publishes — `vision.md` (Wire protocol, `vision.md#publish-assigns-raft-sequence`): "the
service assigns the RAFT-log-ordered sequence" — so they funnel through
the leader and serial `apply()` like anything else.

**Flagged, not resolved:** `vision.md`'s per-subscription
**ack-durability** axis (`vision.md#per-subscription-ack-durability`) implies persisted cursor state
whose write path is not designed yet. That is a candidate concurrent
writer, but to subscription state rather than the event store, so it
does not bear on this issue's claims.

## Results (2026-09-03, turso `4b59a37`)

Both claims pass. `just conformance` → 9 tests, all green.

**How turso implements it, read before testing and then confirmed by
test:** `core/mvcc/database/mod.rs` has `check_rowid_for_conflicts`,
documented as validating "commit-time write-write conflicts **for one
table row key**," returning `LimboError::WriteWriteConflict` under
first-committer-wins, with a parallel `check_index_for_conflicts` for
index keys. This is a real row-versioned MVCC store, not SQLite's
page-set approach — which is why the page-granularity pathology does
not apply. `BEGIN CONCURRENT` is gated on MVCC being on
(`core/vdbe/execute.rs`: "Concurrent transaction mode is only
supported when MVCC is enabled"), and MVCC "is controlled only by the
database header (set via `PRAGMA journal_mode`)" (`core/lib.rs`), with
`JournalMode::Mvcc` accepting `mvcc` or `experimental_mvcc`.

- **Claim 1a, adjacent-key batched appends** — PASS. Two connections,
  `BEGIN CONCURRENT` each, interleaved disjoint odd/even keys, both
  commit.
- **Claim 1b, concurrent upserts, time-ordered keys** — PASS. The
  load-bearing case, and the one that would have failed under page
  granularity.
- **Claim 1b, concurrent upserts, scattered keys** — PASS.
- **Claim 2, `ON DELETE CASCADE`** — PASS in both directions: deleting
  the target event and deleting the source event each cascade the
  `link_edges` row away. Requires `PRAGMA foreign_keys = ON`.
- **Control, same row in both transactions** — conflicts as expected.
  Without this the passes above would be unfalsifiable: they could
  equally mean the interleaving never overlapped and conflict detection
  was never exercised.

**Consequences.** The concurrency worry that motivated this issue is
closed: eviction and `recalculateExisting` may run genuinely
concurrently with `apply()` rather than serializing behind it, and
concurrent External-tier projection writes to one per-type table do
not contend. Claim 1b's optimization target is satisfied as-is, so
there is nothing to ask NQAF for. `link_edges`' two-FK design is
confirmed, unblocking `global-per-group-event-store`.

**One mechanical finding worth keeping.** The root manifest's
`exclude` is not sufficient by itself. Cargo walks *up* from the
crate directory looking for a workspace, and git worktrees under
`.claude/worktrees/` sit inside the main checkout — so it finds the
parent repo's manifest and fails with "current package believes it's
in a workspace when it's not." An empty `[workspace]` table in
`turso-conformance/Cargo.toml` settles it regardless of ancestors.
Consequence: the crate has its own `target/` (gitignored) as well as
its own `Cargo.lock`, which is what the revision-drift smoke test
guards.

## Relevant files

- `issues/issue-019f6bef-...-global-per-group-event-store.md` — the
  table whose expansion motivates this, and the source of the
  `ON DELETE CASCADE` rider.
- `issues/resolved-019f67cd-...-per-group-storage-layout.md` — original
  per-topic-table MVCC rationale; TTL-eviction chunking/pacing.
- `issues/issue-019f6c82-...-topic-projection-unification-consequences.md`
  — External-tier writes' consensus bypass, the actual concurrent-writer
  source.
- `event-sorcerer-sdk/src/storage/state_machine.rs`, `log.rs`,
  `turso_db.rs` — the serial applier and the single
  `Arc<Mutex<Arc<Connection>>>` per store.
- `docs/adr/0003-turso-conformance-crate.md` — where and why these
  claims are pinned.
- `docs/adr/0004-one-shared-event-store-table-per-group.md` — why the
  per-topic MVCC rationale is retired and the layout no longer depends
  on row granularity.
- `vision.md` (Wire protocol, `vision.md#publish-assigns-raft-sequence` — ack/nack and follow-on
  events are ordinary RAFT-sequenced publishes; `vision.md#per-subscription-ack-durability` —
  per-subscription ack-durability, the undesigned cursor-state write
  path).
- `standards.md` (Vendored dependency: Turso; Unverified engine claims
  go in `turso-conformance`; Patching forked dependencies via NQAF).
- `turso-conformance/` — the suite itself: `tests/smoke.rs`,
  `tests/claim_mvcc_granularity.rs`, `tests/claim_on_delete_cascade.rs`.
- `justfile` (`conformance` recipe, deliberately not part of `test`).

## Next steps

This issue's own question is answered and its deliverable exists, so
nothing here blocks. What it hands off:

- **`global-per-group-event-store` is unblocked** — `link_edges`' two-FK
  `ON DELETE CASCADE` design is confirmed, and per-topic tables are
  settled as not surviving.
- **Row granularity is available to spend.** TTL eviction and
  `recalculateExisting` can be implemented as genuinely concurrent
  writers rather than taking `apply()`'s connection lock. Whoever
  implements the eviction loop should take that path; the nicety
  duration stays useful for I/O politeness, not for lock contention.
- **`apply_entries`' batch-commit policy** is still unimplemented, and
  is the one place where a future regression here would bite hardest.
  It is referenced in the probe's design rationale, not built.
- **Add the next unverified turso claim to the suite when one appears** —
  `standards.md` still lists unconfirmed BETA caveats (missing
  `synchronous` pragma modes, no `wal_autocheckpoint`/
  `journal_size_limit`) that have never been pinned. Not done here,
  since none of them is load-bearing for the global store.
- **Nothing runs it automatically.** ADR 0003 notes the suite decays
  if nothing invokes it; today the only invocation is the `just
  conformance` recipe, run by hand. Tracked as
  `issues/issue-01a06d04-...-run-turso-conformance-in-ci.md`, which
  also records that this repo has no CI configuration at all yet, so
  that job is either the change introducing one or waits on it.

## Grill Log

### 2026-09-03

- Q: Is the MVCC premise load-bearing at all — who are the actual
  concurrent writers to a group's event store? — A: The premise is
  real but the original *rationale* for it is not. Many apprentices
  forwarding over many connections do create genuine upstream
  concurrency, but it funnels through the group's single authoritative
  RAFT writer and serial `apply()`, so topic-vs-topic contention never
  materialises for published events — retiring the per-topic split's
  stated motivation. The real concurrent writers are writes that
  *bypass* the applier: External-tier projection writes (which skip
  consensus entirely today), plus TTL-eviction chunks, the
  `recalculateExisting` bulk update, and log-append vs. `apply()`.
- Q: Does batching entries into one turso transaction change the
  picture? — A: Yes, it makes granularity matter *more*. `apply_entries`
  is expected to gain a batch-commit policy for throughput; that widens
  each transaction's write set to N rows, so under coarse (page)
  granularity overlap becomes near-certain and each retry costs the
  whole batch. The probe must therefore contend *batched* appends with
  adjacent keys — the monotonic-append case that is SQLite
  `BEGIN CONCURRENT`'s documented page-granularity worst case — because
  a probe contending updates to well-separated rows would pass under
  page granularity and give a false green.
- Q: One-time spike, permanent green characterization test, or
  something else — and does verification really have to wait for "code
  to test"? — A: Neither of the first two, and no. A separate
  `turso-conformance` crate, workspace-`exclude`d so it never blocks
  the root build, holding one test per unverified claim and
  **deliberately red until the claim holds** — the NQAF backlog in
  runnable form (`docs/adr/0003-turso-conformance-crate.md`). A green
  characterization test hides the project's biggest risks in passing CI
  output; a red workspace member blocks unrelated work and trains
  everyone to ignore it. Verification is not blocked on event-sorcerer
  code either, since every claim is a property of the dependency alone.
- Q: What breaks the excluded-crate approach? — A: An excluded crate
  resolves its own `Cargo.lock` (confirmed by trial), and the
  workspace pins turso by bare `git =` URL with no `rev`, so the
  conformance crate can silently drift onto a different commit than
  the product uses — a green suite then attests a property of an
  unused revision. Guarded by a **smoke** tier that must always be
  green: engine opens, and the turso rev in
  `turso-conformance/Cargo.lock` equals the workspace's. Smoke green
  with claims red is a healthy known issue; smoke red, or zero tests
  reported at all, is suite rot and invalidates every claim result
  until fixed.
- Q: Given the event store has only one real writer, is the MVCC claim
  still *blocking* — or only informational? — A: Informational. The
  shared event-store table has exactly one latency-sensitive writer
  (`apply()`); eviction and `recalculateExisting` are background and
  can take the same connection lock; log append hits a different
  table; and the genuinely concurrent External-tier writes go to
  per-type projection tables, which are not being collapsed. So the
  layout is correct even under table-level granularity, and this issue
  stops gating `global-per-group-event-store`. Row granularity stays a
  pinned claim and an NQAF ask as a *performance* property — it is
  what would let eviction run without pausing appends.
  `ON DELETE CASCADE` moves the other way and stays **blocking**:
  collapsing into one table is what makes native cascade possible for
  `link_edges`, and its absence has no graceful degradation, only a
  return to the retired custom trigger. Consequence recorded in
  `docs/adr/0004-one-shared-event-store-table-per-group.md`, which
  also retires `per-group-storage-layout`'s per-topic-table rationale
  and resolves `global-per-group-event-store`'s "do per-topic tables
  survive?" in the negative — the only remaining justification was
  per-topic ordering, which is a secondary index on the shared table.
  Also noted: the fallback's premise shifted, since reverting to
  per-topic tables was never a fix for the pairs that actually
  contend, making NQAF the only option rather than the preferred of
  two. Checked and clear: the subscribe/ack path adds no writer
  (`vision.md#publish-assigns-raft-sequence` — ack/nack and follow-on events are ordinary
  RAFT-sequenced publishes). Flagged, not resolved: per-subscription
  ack-durability (`vision.md#per-subscription-ack-durability`) implies undesigned persisted
  cursor state — a candidate concurrent writer, but to subscription
  state, not the event store.
- Q: Should the granularity claim be retargeted rather than just
  downgraded, given it moves to projections rather than disappearing?
  — A: Yes. Split into 1a (monotonic-key appends, event store,
  informational) and 1b (concurrent upserts to one per-type projection
  table, both scattered and time-ordered keys) — one probe, two
  motivating pairs, since only 1b actually occurs. 1b is the one
  contending pair with no serialization escape hatch: two External-tier
  projectors writing different entities of the same type cannot be made
  to take turns without surrendering the reason that tier skips
  consensus, and uuidv7 entity ids cluster new rows on the rightmost
  leaf page, so page granularity would conflict on nearly every commit
  during a burst.
- Q: Does 1b's severity stop at performance — is any latency bound
  owed to a projector? — A: No bound is owed. A conflict retries, and
  retry is correctness-safe since `PUT` is an idempotent upsert, so
  sustained retry under load is contractually the projector's problem.
  But optimizing it is an explicit goal, not a shrug: 1b stays a
  standing optimization target and a legitimate NQAF ask. The design
  question it feeds is `topic-projection-unification-consequences`'
  open consequence 1 (the consensus-bypass axis), cross-linked rather
  than spawned as a third issue.
- Q: So what's the actual answer — run it. — A: **Both claims hold.**
  Wrote `turso-conformance` and ran it against turso `4b59a37`: row
  granularity confirmed for adjacent-key batched appends, for
  time-ordered-key concurrent upserts, and for scattered-key upserts;
  `ON DELETE CASCADE` confirmed in both directions. A same-row control
  conflicts as expected, so the passes are real rather than a probe
  that never overlapped. Corroborated by reading the engine:
  `check_rowid_for_conflicts` validates conflicts "for one table row
  key" under first-committer-wins — a row-versioned MVCC store, not
  SQLite's page-set scheme, which is why the page-granularity
  pathology never applied. Nothing to ask NQAF for. Eviction and
  `recalculateExisting` may therefore run concurrently with `apply()`
  rather than serializing behind it, and claim 1b's optimization
  target is already satisfied. Mechanical finding: the root
  `exclude` alone is insufficient, since cargo walks up and finds the
  parent repo's manifest from a `.claude/worktrees/` worktree — an
  empty `[workspace]` in the crate's own manifest is what makes it
  independent.

### 2026-09-12 (carried in from grilling `event-bundle-mechanism`)

- Note: a second consumer of this verification arrived from the bundle
  grill while it was still open, and is now satisfied. An event's
  address is `(group, index, part)` — the RAFT entry index plus an
  ordinal within the bundle, deliberately *not* a per-topic counter,
  which would have been a hot row read-modify-written on every append
  and the one genuinely contended row in the design. Row-granular
  conflict detection passing means that choice costs nothing it was not
  already prepared to pay, and the per-topic-table fallback the bundle
  work had leaned away from is retired rather than merely unused.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
