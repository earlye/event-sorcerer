# TTL eviction must be deterministic across members

> **Resolved 2026-09-16 — design complete, mechanism pinned, no code
> owed here.** Routine TTL eviction is an ordinary log-anchored event
> carrying a leader-stamped cutoff, recorded in
> `docs/adr/0005-log-driven-ttl-eviction.md`, whose Follow-ups
> discharge the consequences it left open. The chunk's SQL shape is
> pinned by `turso-conformance/tests/claim_bounded_eviction_chunk.rs`
> against the revision `turso-conformance/Cargo.lock` names
> (`4b59a37f`), green as of this date: the subselect spelling; the
> chunk's result identical across all three index shapes; the
> `ORDER BY delete_after, id` shown load-bearing by a falsifier per
> clause, since the production shape `(delete_after, id)` catches
> neither omission on its own; and convergence-not-idempotence. The
> vocabulary is in `CONTEXT.md` (**log-anchored**, **apply-visible
> state**); `vision.md` `6924` records refresh-on-read as ruled out;
> `gc_requested` is struck from `events-evict-immediately`;
> `generational-archival` is re-scoped to bytes-only.
>
> **The Rust implementation is not owed by this issue, which had no
> schema to write it against.** The `events.ttl_chunk` /
> `projection-entry.ttl_chunk` handlers need an event-store schema
> carrying `delete_after` and an event-kind demux to dispatch from,
> and both are increment two of
> `resolved-019f8c19-...-event-bundle-mechanism.md` — the increment this
> issue was blocking. That block is now lifted, and the mechanism is
> recorded there, along with the chunk-size benchmark, which has
> nothing to measure until the handlers exist.
>
> Open by choice, not outstanding: the upstream NQAF ask for
> `DELETE ... ORDER BY ... LIMIT` is **deferred, not filed** — the
> refusal is one guard in turso's translator, `claim_4b` is already
> the reproducer, and nothing here depends on it landing.

## Context

TTL eviction is specified as a local, self-paced, wall-clock
background sweep. Gate 2 dedup reads the rows that sweep deletes.
Those two facts together make the same bundle apply differently on
different members, which is divergence of replicated state from a
deterministic input.

**The dedup half.** Duplicate detection is `INSERT ... ON CONFLICT
(id) DO NOTHING` against the live event rows, and the dedup window is
deliberately the event's own retention rather than the log's:
`resolved-019f6760-...-events-api.md#dedup-against-live-event-rows` — "Not against
`raft_events` — against the target topic's own `{topic-id}_events`
table, whose retention matches that topic's own TTL rather than RAFT's
independent compaction cadence." (Written before
`docs/adr/0004-one-shared-event-store-table-per-group.md` retired
per-topic tables; the substrate argument carries over unchanged to the
one shared table.) Nothing outlives the event row for dedup purposes —
there is no tombstone table, no id index, no bloom filter.

**The eviction half.** Eviction is a chunked loop, each chunk its own
small transaction, paced by a configurable **nicety duration** and
falling back to an idle cadence when caught up
(`resolved-019f67cd-...-per-group-storage-layout.md#eviction-always-chunks`), executing
`DELETE WHERE delete_after < now()` (`resolved-019f67cd-...-per-group-storage-layout.md#uniform-eviction-delete`). `now()` is read by
whichever process runs the sweep, at whatever moment it runs.
`docs/adr/0004-...#eviction-is-a-background-writer` names eviction explicitly as a writer
distinct from `apply()` — "The shared event-store table has exactly
one latency-sensitive writer (`apply()`); its other writers — chunked
TTL eviction and `recalculateExisting` — are background and
latency-insensitive" — and `0004-one-shared-event-store-table-per-group.md#row-granularity-is-a-performance-property` records that turso's row-granular
conflict detection lets it "run genuinely concurrently with `apply()`".
So the event store has a second writer that is unsynchronised with the
log.

**The defect.** A bundle arrives carrying an `es-id` whose earlier
copy has expired but not yet been swept everywhere. Member A has not
run its sweep: the row is present, the insert conflicts, the part
reports `Duplicate`. Member B swept a minute earlier: the row is gone,
the insert succeeds, the part reports `Applied`. Same log index, same
bytes, different state and different `AppResponse`. Nothing in the
input distinguishes the two outcomes.

**What this contradicts.**
`resolved-019f8c19-...-event-bundle-mechanism.md#gate-2-is-deterministic` places dedup at
Gate 2 on the grounds that apply-time state is identical everywhere:
dedup conflicts "are perfectly deterministic at
Gate 2 since the state they read is an Atomic-tier projection
maintained by the same `apply()` — every replica sees identical state
at that exact log index." Two things are wrong with that as applied to
the event store. The state is not maintained by `apply()` alone —
`docs/adr/0004-...#eviction-is-a-background-writer` names two other writers. And the claim was
widened without argument from the one it derives from:
`resolved-019f67cd-...#apply-time-validation-is-deterministic` establishes it for **topic and authz
state** — "every replica reads identical topic/authz state at the same
log index, so an apply-time rejection is a consistent decision rather
than a divergence." Topic and authz state have no TTL and no
background deleter. The event store has both. The Gate 2 argument is
sound for the state it was written about and unsound for the state it
was extended to.

**The vocabulary for this already exists in the repo, twice, without
being pointed here.**
`resolved-019f6bef-...-global-per-group-event-store.md#ingestion-time-is-leader-assigned` fixes a
sibling defect: `delete_after = ingestion_time + ttl` is
replicated state, so `ingestion_time` "must be **leader-assigned
pre-commit and carried inside the log entry**, never `now()` read in
`apply()` — or members compute different `delete_after` values and
diverge." That makes the *value* replicated. It says nothing about the
*moment of deletion*, which is the remaining half.
`resolved-019f80ab-...-events-evict-immediately.md#atomic-tier-argument` argues its
surgical eviction is a legitimate Atomic-tier computation precisely
because it has "no ambient nondeterminism (no wall-clock dependency if
deleting directly rather than setting `delete_after`)". The
contrapositive — that `delete_after`-driven routine eviction *does*
carry a wall-clock dependency and is therefore not Atomic-tier-safe —
is never drawn.

## Filtering reads on `delete_after` does not fix it

The obvious repair is to stop caring when the physical delete happens
and make expiry a read-side predicate: an expired-but-present row is
invisible, so physical divergence stops mattering. It does not work
for dedup. The predicate is `delete_after > now()`, and evaluating it
inside `apply()` is a wall-clock read inside `apply()` — exactly what
`resolved-019f6bef-...#ingestion-time-is-leader-assigned` forbids, for exactly the same reason.
Members applying the same entry at different wall-clock moments get
different answers. The nondeterminism is relocated from the sweep into
the predicate, not removed.

Comparing against the entry's own leader-stamped `es-ingested-at`
instead of `now()` is deterministic, but only sound if physical
retention is guaranteed to be a superset of logical retention for
every entry still to be applied — which is a constraint on the sweep,
so the sweep still has to be governed. It does not avoid the
resolution below; it presupposes it.

## Resolution: eviction is an ordinary event

Routine TTL eviction is triggered by an ordinary event carrying a
leader-stamped cutoff timestamp. Every member executes
`DELETE WHERE delete_after < {carried cutoff}` when it applies that
entry, at that log index, whatever its wall clock reads. The event
store becomes a deterministic function of the log prefix again, and
Gate 2 dedup's justification becomes true rather than nearly true.

This deletes from the **event store only**. The RAFT log is untouched:
log entries are discarded wholesale by compaction on RAFT's own
cadence, and the decoupling of compaction from TTL is preserved intact.

`resolved-019f80ab-...-events-evict-immediately.md#gc-requested` already
proposes an event in this shape — `es-event-kind:
events.gc_requested`, "an explicit, on-demand 'run the eviction loop
now, bypassing the normal nicety-duration throttling' trigger" — but
frames it purely as a promptness optimisation over a sweep that
remains the real mechanism. Carrying a cutoff and making it the
mechanism is the change. **`gc_requested` does not survive as a
concept**: it existed to bypass the nicety-duration throttle, the
throttle is retired below, and "run gc now" is a local wake of
ttl-manager — an RPC or channel poke, not a log entry. The name is
wrong for what replaces it, too, since "requested" carries exactly the
advisory framing this resolution removes.

The pattern is established and named.
`issue-01a08744-...-plugin-lifecycle.md#log-anchored-trigger` states it in general
form for checkpointing: "an ordinary event whose `apply()` handler
fires the local trigger. Because apply is ordered, every member fires
it at exactly the same *state* — applying entry N means the state
machine is precisely post-N, whatever the wall-clock time or however
far behind the member was." The same file, `issue-01a08744-...-plugin-lifecycle.md#convention-worth-naming`, observes that
this is "Not a one-off pattern" and is "Worth naming as a convention
rather than inventing twice." Routine TTL eviction is the third
instance.

## The mechanism

<a name="ttl-chunk-event-kinds"></a>
**Two event kinds, one per target table**, since the event store and
the projection store have deliberately independent TTLs
(`vision.md#two-ttls`) and so may want independent chunk sizing and
cadence:

```
events.ttl_chunk           { cutoff, max_events }
projection-entry.ttl_chunk { cutoff, max_events }
```

Each applies, on every member, at its own log index:

```sql
DELETE FROM {target} WHERE id IN (
    SELECT id FROM {target}
     WHERE delete_after < {carried cutoff}
     ORDER BY delete_after, id
     LIMIT min({carried max_events}, config.ttl_chunk_max)
)
```

**The subselect is the design, not a workaround** — and the direct
form is one guard away from working, not absent. This issue was
drafted expecting the stock-SQLite situation, where
`DELETE ... ORDER BY ... LIMIT` is real but gated behind
`SQLITE_ENABLE_UPDATE_DELETE_LIMIT`. Turso has no such flag, and
returns `ParseError("ORDER BY clause is not supported in DELETE")`,
which invites the conclusion that its grammar lacks the clause. It
does not: `turso@4b59a37:sqlite/parser/src/parser.rs:4639-4659` parses `order_by`
and `limit` into `Stmt::Delete` and even enforces SQLite's coupling
rule ("ORDER BY without LIMIT on DELETE"). The refusal is an
unconditional guard in the **translator**,
`turso@4b59a37:core/translate/mod.rs:287-289`, and reads as a `ParseError` only
because `bail_parse_error!` is the macro it uses.

So an NQAF ask *is* possible here, contrary to what this issue first
recorded — and it is **deferred rather than filed** (2026-09-16). ADR 0003
(`docs/adr/0003-turso-conformance-crate.md#failing-test-is-the-nqaf-ask`) calls a failing conformance test "the strongest form of
the NQAF ask ... the patch prompt ships with its own reproducer, and
the same test becomes the acceptance check when the patch lands", and
`claim_4b`'s `direct_chunk` already is that reproducer: the grammar
exists, `translate_delete` already receives `limit`, and one guard
stands between. But nothing on the critical path wants it — the
subselect form needs no flag and no upstream change, and is pinned
green as both bounded and correctly ordered — and upstream is expected
to reach this on its own. The avenue is open and unused.

- **The `ORDER BY` is mandatory, not cosmetic.** An unordered
  `DELETE ... LIMIT n` takes whatever rows the scan reaches first,
  which is a property of the *plan*, not of the data. `id` breaks
  ties, so a burst of a million rows sharing one `delete_after` still
  has a well-defined chunk boundary. Wants an index on
  `(delete_after, id)`.
- **The index makes the omission invisible, which is the trap, and it
  hides each half of the clause on a different shape.** Measured at
  turso `4b59a37f`, where `none` omits the `ORDER BY` entirely and
  `da` omits only the tiebreak:

  ```
  index shape              none          da            da, id
  (no index)               5,10,15       10,20,30      10,20,30
  (delete_after, id)       10,20,30      10,20,30      10,20,30
  (delete_after)           10,20,30      10,20,30      10,20,30
  (delete_after, id DESC)  40,50,60      40,50,60      10,20,30
  ```

  Read against the correct answer, `10,20,30`: dropping the clause
  altogether is caught by two shapes, the un-indexed one and the
  descending-id one; dropping only `, id` is caught by the
  descending-id shape alone, because a rowid scan and an ascending
  range scan both visit a tie cohort in ascending id order and so
  agree with `ORDER BY delete_after` by construction. Note what that
  leaves: `(delete_after, id)`, the shape production actually has,
  catches neither omission. So
  the ordering must come from the query rather than be inherited from
  the plan — the plan being exactly what can differ between members
  (an index not yet built on a member replaying from a snapshot, a
  planner choosing between candidate indexes, a future turso costing
  the choice differently). `claim_bounded_eviction_chunk.rs` asserts
  the chunk across all three shapes; the trio is the property.
- **The chunk skips never-evict rows by ordinary SQL, and that is
  explicitly not a turso claim.** `delete_after = NULL` is the
  never-evict marker, and `generational-archival` now leans on it too,
  since a bytes-only archive keeps the row with `delete_after = NULL`.
  `resolved-019f6bef-...#null-delete-after-never-evicts` settles the semantics and declines to
  pin them: "any comparison against `NULL` evaluates to `NULL`, not
  `TRUE`, so `WHERE delete_after < now()` naturally excludes
  null-`delete_after` rows ... This is ANSI SQL behavior, not a
  turso-specific claim — doesn't need the same verify-don't-assume
  treatment." `claim_bounded_eviction_chunk.rs` seeds NULL rows for
  *fixture realism* rather than as a pinned claim — the production
  column is nullable, so a `NOT NULL` fixture would test a schema the
  design does not have, in the only test that touches the eviction
  predicate.
- **The `LIMIT` is a hard bound evaluated at execution**, which is why
  it beats carrying a precomputed boundary tuple: a boundary is chosen
  from the leader's state at mint time, and a `topic.changed
  { recalculateExisting, mode: absolute }` committing between mint and
  apply stamps rows *backwards* past it, with nothing at apply time to
  stop the overrun.
- **`config.ttl_chunk_max` is safe to consult inside `apply()` only
  because member configuration is replicated**, being itself a
  projection of `configured{}` events — settled in this issue's grill
  (2026-09-14) rather than cited from anywhere: `configured{}` appears
  nowhere else in the repo yet, and chunk size is neither a topic nor a
  group entity under `vision.md`'s existing metadata projections
  (`vision.md#group-bootstrap-metadata-projections`). It is the one place this mechanism lets member-held
  state into the delete predicate, so it is worth flagging what it
  rests on. **If member configuration turns out not to be replicated,
  the clamp moves to mint time** — ttl-manager reads its local config,
  clamps, and stamps the clamped number, leaving `apply()` to obey the
  carried value blindly. That costs only the oddity of a setting that
  has effect solely on whichever member is leader, and it is how this
  was written before the grill established `configured{}`.
- **Repeating a chunk is safe by convergence, not idempotence.** A
  chunk run twice removes up to 2n rows, not n. What makes a duplicate
  harmless is that every chunk removes only rows whose `delete_after`
  is already below the carried cutoff, so an extra chunk advances the
  sweep rather than doing wrong work — pinned by `claim_4d`.

**The driver is `ttl-manager`**, an ordinary client:

```
loop:
  if EXISTS(SELECT 1 FROM {target} WHERE delete_after < now() LIMIT 1):
      submit {target}.ttl_chunk { cutoff: now(), max_events }   # await AppResponse
      continue
  sleep, or wait for a wake
```

- **The probe is outside `apply()`, and that is the load-bearing
  property.** A local wall-clock read decides only whether another
  entry is *proposed*; what any entry *does* is fixed by the carried
  cutoff. Nondeterminism in the trigger is harmless, nondeterminism in
  the effect is the defect.
- **`EXISTS`, not `count(*)`** — the branch is only zero/nonzero, and
  `count(*)` scans the whole backlog in exactly the
  post-TTL-reduction case the loop exists to handle.
- **The probe's predicate and the chunk's predicate must be the same
  predicate.** They are written in two different places — the probe in
  ttl-manager, the chunk in `apply()` — so they can drift, and the
  drift is not symmetric. A probe stricter than the chunk makes the
  loop stop early while the chunk would still have taken rows: silent
  over-eviction of exactly the rows sitting on the cutoff boundary,
  and it hides itself, because the loop exits before a chunk can reach
  them. A probe looser than the chunk makes the loop spin, reporting
  work no chunk will do. `claim_4d` pins the agreement by running one
  further chunk after the probe goes quiet and requiring it to remove
  nothing — without that, a `<=` chunk against a `<` probe passes
  every test in the file.
- **Not leader-only, and not required to be a singleton.** It submits
  like any publisher and forwards. Two managers racing produce
  duplicate chunk events, and the property that makes those harmless
  is **convergence, not idempotence** — a chunk run twice removes 2n
  rows, not n, but every chunk removes only rows whose
  `delete_after` is already below the carried cutoff, so an extra chunk advances the sweep rather than
  doing wrong work. So racing managers raise the eviction *rate*, not
  the waste; at-most-one is a cost property rather than a correctness
  one, and the HA mechanism needs no fencing token. The probe may
  likewise read any member, including a lagging one, since a stale
  read either finds work already done or misses it until the next
  tick.
- **Nothing here relies on a chunk being replayable.** A chunk applied
  twice would delete the *next* n rows and diverge, which is safe only
  because `last_applied_log` and the data it describes advance under a
  single outer commit (the premise
  `turso-conformance/tests/claim_savepoint_rollback_to.rs` is built
  on): a crash commits both or neither, so no entry applies twice.
- **Wakes** come from a timer and from `topic.changed
  { recalculateExisting }`, which writes `delete_after` backwards
  across many rows and manufactures a backlog instantly.

**The nicety duration is retired, not ported.** It existed because
eviction was a concurrent second writer (`docs/adr/0004-...#row-granularity-is-a-performance-property`)
contending for the table with no shared queue to arbitrate. There is
now a shared queue and it arbitrates: everything funnels through one
serial applier (`state_machine.rs apply()`), a FIFO, so a publish
submitted while chunk N applies lands between N and N+1
automatically. The loop is closed on the `AppResponse`
(`node.rs submit() :407@840631dfed67`), so at most one eviction entry is ever in flight —
sequential submission is its own backpressure, so eviction never
queues ahead of itself. That bounds concurrency rather than share —
with no competing publishers eviction gets the whole applier, with N
saturating publishers roughly 1/(N+1) of it — and the bound holds only
while a backlog exists. Applier throughput is not measured anywhere on
this branch.

**Its replacement knob is chunk size, answering a different
question.** The nicety duration traded eviction's *share of
throughput* against publish latency; chunk size trades *per-chunk
stall length* against *log traffic*. A million-row backlog at chunk
1000 is 1000 entries and 1000 bounded stalls; at chunk 100, 10000
entries and shorter stalls. The old knob's
group-default-with-per-topic-override scoping
(`resolved-019f67cd-...#nicety-duration`) does not carry over either, since one
chunk sweeps a whole shared table against a group-wide cutoff and has
no per-topic meaning.

**Filesystem work stays off the applier.** Under
`issue-01a09fd3-...-file-backed-bundle-storage.md`, hardlinks make the
store's name and the log's name independent (`st_nlink` is the
refcount), and which files exist on a member's disk is explicitly not
replicated state. So the row delete goes inside the transaction and
the `unlink` is local cleanup draining off a queue — the mirror of
that issue's write carve-out (writes precede the transaction and leave
a collectable orphan on rollback; deletes follow the commit and leave
one on crash; same reaper). In the **compact** shape there is no
`unlink` at all: eviction destroys the per-part key held in the row,
so deleting the row *is* the deletion.

## The invariant this generalises to

Enumerating Gate 2's readers goes stale on every new feature. The
standing rule instead, now in `CONTEXT.md` as **apply-visible state**:
**everything `apply()` reads must be a deterministic function of the
log prefix**, with **log-anchored** naming the trigger half — a name
`issue-01a08744-...#convention-worth-naming` explicitly asked for.

The line is *what the log determined*, not where the bytes live. An
event's body and headers arrived through the log and are apply-visible
wherever the member stored them, including in a file. All projection
state is apply-visible regardless of placement tier, since a
projection write is itself an ordinary event
(`projection-entry.upserted`, `vision.md#projection-writes-are-events`). Not apply-visible:
paths, mounts, inodes, permissions, size-on-disk, mtime, storage shape,
the orphan-reaper's queue, the wall clock, member name/id.

Two operative rules fall out:

- **Read the event, not the file.** Payload access goes through an
  accessor resolving from the row, returning body and headers and
  exposing nothing about the container — and **gated on the row's
  existence**, so an evicted-but-unreaped file is unreadable. Without
  the gate, the reaper's lag is itself a readable divergence: the row
  vanishes at the same log index everywhere, but the bytes drain on
  each member's own schedule.
- **`apply()` may read bodies only from the entry it is applying.**
  Anything wanting historical bodies at apply time is asking for a
  possible cold-storage fetch inside the state machine, and a *failed*
  fetch is worse than divergence — an `apply()` that errors is the one
  genuine poison pill (`resolved-019f8c19-...#apply-must-be-total`). Nothing in the
  plugin contract hands a plugin a historical body today —
  `issue-01a08744-...#plugins-invoked-per-part` scopes the invocation *input* to the
  bundle being applied — but it describes what a plugin is given
  rather than forbidding it to reach further, which is why this is
  stated as a rule here rather than cited as one there.

## Accepted costs

- **Eviction promptness becomes coupled to leader liveness.** No
  leader means no eviction events, which means data outliving its TTL
  for the duration of an election or an outage. This is
  compliance-relevant rather than merely operational, given the
  secrets-in-a-topic scenario motivating
  `resolved-019f80ab-...-events-evict-immediately.md`. A bounded window
  is defensible; it needs stating rather than discovering.
- **Eviction work moves onto `apply()`'s critical path.** The
  chunking and pacing design at
  `resolved-019f67cd-...-per-group-storage-layout.md#eviction-always-chunks` assumed
  eviction was off to the side and latency-insensitive. Under this
  resolution eviction occupies the applier instead. That design has
  now been revisited rather than merely flagged: chunking survives as
  one event per chunk, the nicety duration is retired, and chunk size
  replaces it answering a different question — see **The mechanism**.
- **Every chunk costs a log entry**, and therefore quorum
  participation and log space, for work that was previously local. The
  multiplier is backlog ÷ chunk size, so the knob that bounds stall
  length is the same one that inflates log traffic.
- **`{type}_projections` needs the same treatment**, which widened
  this issue's scope. `vision.md#two-ttls` defines projection TTL as a
  second, independent TTL, and `vision.md#conditional-ordering-guard` gives the demux
  path a conditional-ordering guard — "only apply if the incoming
  write's source event outranks whatever's already stored" — that
  reads the stored row. Unswept member: ranks compared, write possibly
  skipped. Swept member: no row, write applies unconditionally. Same
  defect, second table.

## Open questions

All four of the original open questions are resolved in the
2026-09-14 Grill Log entry and folded into the sections above.
~~What remains is verification and downstream propagation, not
design:~~ **Both are now done too (2026-09-16) — the verification is
`claim_bounded_eviction_chunk.rs`, and the propagation is the edits
listed in the banner. Kept for the record — except the last, which
is deferred rather than answered:**

- ~~**Does turso support `DELETE ... ORDER BY ... LIMIT`?**~~
  **Answered: no — but corrected twice, and this bullet recorded the
  middle version.** ~~Turso rejects it in the parser, so
  `SQLITE_ENABLE_UPDATE_DELETE_LIMIT` never comes into it and there is
  no NQAF ask here.~~ Turso rejects it in the **translator**, not the
  parser: the grammar does parse `order_by` and `limit` into
  `Stmt::Delete`, and the refusal is an unconditional guard that reads
  as a `ParseError` only because of the macro it uses. So
  `SQLITE_ENABLE_UPDATE_DELETE_LIMIT` indeed never comes into it, but
  an NQAF ask **is** available — deferred, not filed, with `claim_4b`
  already serving as its reproducer. See the banner, the 2026-09-16
  correction under **The mechanism**, and
  `turso-conformance/tests/claim_bounded_eviction_chunk.rs`. The
  subselect form is the design either way.
- **`generational-archival` needs re-scoping to bytes-only**, which is
  an edit to that issue rather than a question here. As written,
  "removed from the current/active file" reads as deleting rows, and
  that version carries the defect. See the Grill Log entry and the
  note now in that file.
- **`events-evict-immediately` needs `gc_requested` struck**, since it
  no longer exists as a concept. Its surgical
  `events.evict_immediately` half is unaffected — it deletes directly
  rather than setting `delete_after`, which is why its own Atomic-tier
  argument (`resolved-019f80ab-...-events-evict-immediately.md#atomic-tier-argument`) held all along.
- **What chunk size is actually right?** Currently reasoned about but
  not measured, and it is the knob trading stall length against log
  traffic. Wants a benchmark, in the same category as
  `file-backed-bundle-storage`'s exploded-vs-compact threshold.
  **Deferred to increment two rather than filed separately**, because
  there is nothing to measure until then: the number is a property of
  applier throughput against a real event-store schema, and neither
  exists yet (`state_machine.rs` creates only `applied` and
  `sm_meta`). Filing it now would produce an issue whose first line is
  that it cannot be started. It travels with the handlers, which is
  also where the adjacent unmeasured number lives — applier throughput
  is not measured anywhere on this branch either.

## Relevant files

- `issues/issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` —
  dedup's substrate and window (`resolved-019f6760-...-events-api.md#dedup-against-live-event-rows`).
- `issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
  — the chunking and pacing design (`resolved-019f67cd-...-per-group-storage-layout.md#eviction-always-chunks`), the uniform eviction
  query (`resolved-019f67cd-...-per-group-storage-layout.md#uniform-eviction-delete`), and the Atomic-tier determinism argument this
  extends (`resolved-019f67cd-...-per-group-storage-layout.md#apply-time-validation-is-deterministic`).
- `issues/issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
  — `delete_after`, the governing TTL, and the `ingestion_time`
  determinism fix (`resolved-019f6bef-...-global-per-group-event-store.md#ingestion-time-is-leader-assigned`) that is this issue's precedent.
- `issues/resolved/resolved-019f80ab-b8db-7821-91e9-bbeb5f196b1e-events-evict-immediately.md`
  — `events.gc_requested` (`resolved-019f80ab-...-events-evict-immediately.md#gc-requested`) and the Atomic-tier
  argument whose contrapositive is this issue
  (`resolved-019f80ab-...-events-evict-immediately.md#atomic-tier-argument`).
- `issues/issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`
  — the ordinary-event-fires-a-local-trigger convention
  (`issue-01a08744-...-plugin-lifecycle.md#log-anchored-trigger`, `issue-01a08744-...-plugin-lifecycle.md#convention-worth-naming`).
- `issues/resolved-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`
  — a second wall-clock trigger, resolved here as safe once re-scoped
  to bytes-only (`resolved-019f80ae-...-generational-archival.md#the-proposal`, `resolved-019f80ae-...-generational-archival.md#grace-period`).
- `issues/resolved/resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — hardlinked lifetimes, the two storage shapes, and the
  no-replicated-state-depends-on-shape invariant this issue's
  apply-visible rule generalises.
- `vision.md` — projection TTL as a second independent TTL
  (`vision.md#two-ttls`), projection writes as ordinary events
  (`vision.md#projection-writes-are-events`), the conditional-ordering guard
  (`vision.md#conditional-ordering-guard`), the three placement tiers
  (`vision.md#placement-tiers`), and open `6924`, whose refresh-on-read arm this
  issue closes.
- `CONTEXT.md` — **Log-anchored** and **Apply-visible state**, added by
  this grill.
- `docs/adr/0004-one-shared-event-store-table-per-group.md` — names
  eviction as a concurrent second writer (`0004-one-shared-event-store-table-per-group.md#eviction-is-a-background-writer`).
- `docs/adr/0005-log-driven-ttl-eviction.md` — the decision recorded
  here. Its "that design needs revisiting on its own terms" and
  "`generational-archival` is left inconsistent" consequences are both
  discharged by this grill.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — `apply()`, the
  single serial applier whose FIFO ordering
  retires the nicety duration.
- `event-sorcerer-sdk/src/node.rs` — `submit()` returning
  `AppResponse` (`:407@840631dfed67`), which closes ttl-manager's loop and
  makes sequential submission its own backpressure.

## Blocking

- ~~`issues/resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — increment two implements Gate 2, whose dedup path is the thing
  this defect breaks. The demux loop cannot be written against a
  substrate whose contents differ per member at a given log index, so
  this resolves first.~~

  **Discharged 2026-09-16 — the block is lifted.** The event store is
  now a deterministic function of the log prefix, so the substrate
  Gate 2's dedup reads is identical on every member at a given log
  index and the demux loop can be written. Increment two additionally
  carries this mechanism's own implementation, since it is what builds
  the schema and the demux the handlers need.

## Grill Log

### 2026-09-16

- Q: Is there code owed by this issue? — A: **No, and there could not
  be.** The `events.ttl_chunk` / `projection-entry.ttl_chunk` handlers
  delete from a table that does not exist yet and dispatch from a demux
  that does not exist yet: `state_machine.rs` `INIT_SQL` creates only
  `applied` and `sm_meta`, and `apply_entries` carries a comment where
  Gate 2 will go. Both are increment two of `event-bundle-mechanism`,
  the increment this issue blocks. So the sequencing is not
  "design then implement here" but "design here, implement there",
  and the block this issue lifts is what lets that increment start.
- Q: Where does the chunk-size benchmark live, given it is the one
  open-questions item not done? — A: **Recorded in increment two, not
  filed as its own issue.** It measures per-chunk stall against log
  traffic, which requires an applier running against a real
  event-store schema; neither exists. A separate issue would open with
  the sentence that it cannot be started. The same is true of applier
  throughput, unmeasured on this branch — and they are the same
  benchmark, since the number chunk size trades against is exactly
  applier occupancy.
- Q: Does `generational-archival`'s superseded lead sentence get
  rewritten now that the re-scoping is settled? — A: **No.** The
  correction beneath it quotes that sentence verbatim in order to date
  it ("written before `file-backed-bundle-storage`"). Rewriting the
  quoted text would break the quotation, which is the failure
  `resolved-01a0ab3e-...-citations-by-anchor-not-line.md` exists to stop.
  Preserve-and-layer is the house convention precisely for this.

### 2026-09-14

- Q: One event per chunk, or one event per sweep? — A: **One event per
  chunk.** The deciding argument is where a pause can physically live.
  Eviction now occupies the single serial applier (`apply` is
  `&mut self`, `state_machine.rs apply() :722@840631dfed67`), so sleeping inside `apply()`
  stalls the whole log — strictly worse than what the pacing was
  protecting against. A pause can only live *between* entries, which
  makes one-event-per-chunk the only shape that can pace at all.
  Supporting: splitting work across entries carries no
  partial-application hazard, because `last_applied_log` and the data
  it describes advance under a single outer commit — a crash commits
  both or neither, so no chunk applies twice. (Corrected 2026-09-15
  while writing `claim_bounded_eviction_chunk.rs`: this was first
  argued from chunks being *idempotent*, which they are not — a chunk
  run twice removes up to 2n rows, not n. The conclusion holds; the reason
  is the single outer commit, not idempotence.)
- Q: Does the **nicety duration** survive? — A: **No, retired.** It
  existed because eviction was a concurrent second writer
  (`docs/adr/0004-...#row-granularity-is-a-performance-property`) contending for the table with no shared
  queue to arbitrate. There is now a shared queue and it arbitrates: a
  publish submitted while chunk N applies lands between N and N+1
  automatically. The driving loop is closed on the `AppResponse`
  (`node.rs submit() :407@840631dfed67`), so at most one eviction entry is ever in flight —
  sequential submission is its own backpressure, so eviction
  never queues ahead of itself. That bounds concurrency, not share:
  with no competing publishers eviction gets the whole applier, and
  with N saturating publishers roughly 1/(N+1) of it. Nothing here
  measures applier throughput. Its replacement knob (chunk size) answers a different
  question; see below.
- Q: Who injects the eviction event, and on what cadence? — A: A
  **ttl-manager** loop: probe locally for expired rows; if any, submit
  one chunk event and repeat; otherwise sleep or wait for a trigger.
  The load-bearing property is that the probe is **outside `apply()`**
  — a local, wall-clock read decides only whether another entry is
  *proposed*, never what any entry *does*, which is fixed by the
  carried cutoff. Nondeterminism in the trigger is harmless;
  nondeterminism in the effect is the defect. The probe should be
  `SELECT 1 ... WHERE delete_after < now() LIMIT 1`, not `count(*)` —
  the branch is only zero/nonzero, and `count(*)` scans the whole
  backlog in exactly the post-TTL-reduction case the loop exists for.
- Q: What wakes ttl-manager besides the timer? — A: Principally
  `topic.changed { recalculateExisting }`, which writes `delete_after`
  backwards across many rows and manufactures a backlog instantly.
- Q: What is the event called, and what becomes of `gc_requested`? —
  A: `events.ttl_chunk { cutoff, max_events }`. Not
  `events.gc_requested` (`resolved-019f80ab-...#gc-requested`): "requested"
  connotes the advisory framing ADR 0005 replaced with "the carried
  cutoff is authoritative." **`gc_requested` disappears as a concept**
  — it existed to bypass the nicety-duration throttle, and with the
  throttle gone, "run gc now" is a local wake of the manager (an RPC
  or channel poke), not a log entry.
- Q: Can a **locally-configured** cap on `max_events` diverge members?
  — A: **No.** Member configuration is itself a projection of
  `configured{}` events, so it is replicated state and identical at a
  given log index; `min(carried, config_cap)` evaluated inside
  `apply()` is deterministic. Only genuinely member-local values
  (directory prefixes, volume mounts, member name/id) differ, and none
  of them may influence what `apply()` deletes.
- Q: Should the event carry a **boundary tuple** (`(delete_after, id) <
  boundary`, a pure predicate with no `LIMIT`) instead of a limit? —
  A: **No — `LIMIT` survives.** A boundary is chosen from the leader's
  state at *mint* time but executes against every member's state at
  *apply* time. Normally harmless, since new publishes get
  `delete_after = ingestion_time + ttl` and land above a past
  boundary — but a `topic.changed { recalculateExisting, mode:
  absolute }` committing in between stamps existing rows *backwards*,
  dropping an arbitrary number of extra rows below the boundary with
  nothing at apply time to stop it. `LIMIT` is a hard bound evaluated
  at execution; a boundary is a prediction an intervening entry can
  invalidate. For a mechanism whose purpose is bounding a stall, that
  decides it.
- Q: Is `DELETE WHERE ...` O(1)? — A: No, O(rows matched) plus index
  maintenance, which is why the bound must be enforced at execution.
  ~~The chunk query is `DELETE WHERE delete_after < cutoff ORDER BY
  delete_after, id LIMIT min(max_events, config.ttl_chunk_max)`.~~
  (Superseded 2026-09-15 — turso rejects that form in the parser; the
  chunk is the subselect spelling in **The mechanism**. The rest of
  this answer stands.)
  **The `ORDER BY` is mandatory, not cosmetic**: an unordered `DELETE
  ... LIMIT n` picks whatever rows the scan reaches first, and
  `issue-01a09fd3-...-file-backed-bundle-storage.md` establishes that
  members may legitimately differ in physical storage shape. `id`
  breaks ties so a burst of a million rows sharing one `delete_after`
  still has a well-defined chunk boundary. Wants an index on
  `(delete_after, id)` — the same one the existence probe uses.
- Q: Does `DELETE ... ORDER BY ... LIMIT` work on turso? — A:
  ~~**Unverified.** It requires `SQLITE_ENABLE_UPDATE_DELETE_LIMIT` in
  stock SQLite. This belongs in `turso-conformance` (ADR 0003). The
  portable fallback needs no flag: `DELETE WHERE id IN (SELECT id FROM
  events WHERE delete_after < cutoff ORDER BY delete_after, id LIMIT
  n)`.~~
  **Answered 2026-09-15 by `claim_bounded_eviction_chunk.rs`: no, and
  the expectation above was wrong about why.** Turso rejects the clause
  in the *parser* — `ParseError("ORDER BY clause is not supported in
  DELETE")` — so `SQLITE_ENABLE_UPDATE_DELETE_LIMIT` never comes into
  it and there is no NQAF ask. The subselect spelling is consequently
  **the design, not a fallback**; the word is retired.
- Q: Events are files or parts of files — does eviction's filesystem
  work land on the applier? — A: **No, and in one shape it does not
  exist.** Per `issue-01a09fd3-...-file-backed-bundle-storage.md`,
  hardlinks make the store's name and the log's name independent
  (`st_nlink` is the refcount), so unlinking the store's name cannot
  change what log entry N contains; and which files exist on a
  member's disk is explicitly *not* replicated state ("members may
  legitimately differ on it the way they differ on page layout"). So
  the row delete goes inside the transaction and the `unlink` is local
  cleanup draining off a queue — the mirror of that issue's write
  carve-out (writes precede the transaction and leave a collectable
  orphan on rollback; deletes follow the commit and leave a
  collectable orphan on crash; same reaper). In the **compact** shape
  there is no `unlink` at all: eviction destroys the per-part key held
  in the row, so deleting the row *is* the deletion. Corollary: real
  per-chunk work is storage-shape-dependent and shape is a local
  decision, so no carried number could bound actual work identically
  across members — `max_events` bounds rows, which is the part that
  must be identical.
- Q: What replaces the nicety duration as the operator knob? — A:
  **Chunk size**, answering a different question. The nicety duration
  traded eviction's *share of throughput* against publish latency;
  chunk size trades *per-chunk stall length* against *log traffic*.
  A million-row backlog at chunk 1000 is 1000 entries and 1000 bounded
  stalls; at chunk 100 it is 10000 entries and shorter stalls. Same
  total work, different distribution. This is the revisiting
  `docs/adr/0005-...` called for, not a rename: the old knob's
  group-default-with-per-topic-override scoping
  (`resolved-019f67cd-...#nicety-duration`) does not carry over either, since one
  chunk sweeps the whole shared table against a group-wide cutoff and
  has no per-topic meaning.
- Q: Is ttl-manager leader-only? — A: **No.** It submits like any other
  publisher and its submission forwards; nothing requires it to be
  co-located with the leader. It can be a singleton thread in the
  member process, a singleton on the box, or an HA service. Two
  consequences: **at-most-one is a cost property, not a correctness
  one** — two managers racing produce duplicate chunk events, which
  are harmless by **convergence, not idempotence** (a chunk run twice
  removes up to 2n rows, not n, but every chunk removes only rows whose
  `delete_after` is already below the carried cutoff, so an extra
  chunk advances the sweep rather than doing wrong work), meaning
  racing managers raise the
  eviction *rate* rather than wasting entries, and the HA mechanism
  needs to be *mostly* right with no fencing token or
  lease-correctness argument; and **the probe may read any member,
  including a lagging one**, since it is advisory and decides only
  whether to propose — a stale read either finds work already done or
  misses work briefly (next tick catches it).
- Q: Is "a member falling behind on eviction" an operational signal
  worth surfacing (the issue's original open question)? — A: **It no
  longer has a separate existence to signal.** Eviction is a point in
  the log, so eviction lag *is* log lag, which RAFT already measures.
  What remains of the leader-liveness coupling is only what ADR 0005
  records — no leader, no commits — which is true of every write, not
  something eviction-specific.
- Q: Does anything other than dedup read state the sweep mutates
  (the issue's original open question)? — A: **Don't enumerate Gate 2's
  readers; state the invariant and make it standing** — the
  enumeration goes stale on every new feature, which is the failure
  the question itself predicts.
  `issue-01a09fd3-...-file-backed-bundle-storage.md` independently
  reaches for the same framing. The invariant: **everything `apply()`
  reads must be a deterministic function of the log prefix**, now
  named **apply-visible state** in `CONTEXT.md`, alongside
  **log-anchored** for the trigger half (a name
  `issue-01a08744-...#convention-worth-naming` explicitly asked for).
- Q: Are files on disk excluded from apply-visible state? — A: **No —
  the line is what the log determined, not where the bytes live.** An
  event's body and headers came through the log and are apply-visible
  wherever the member stored them. Excluded is everything about *how*
  this member stored it and what else is happening to it: paths,
  mounts, inodes, permissions, size-on-disk, mtime, storage shape,
  reaper queue state, wall clock, member name/id. Operative rule:
  **read the event, not the file.**
- Q: Does the orphan reaper's lag create a readable divergence? — A:
  **Yes, and the accessor closes it.** Once eviction is log-anchored
  the row disappears at the same log index everywhere, but the bytes
  do not — the local unlink queue drains on its own schedule, so for a
  window an evicted event's file exists on some members and not
  others. Anything reaching the filesystem before checking the row
  reads an evicted payload on one member and nothing on another: the
  same defect one layer down. The payload accessor is therefore
  **row-gated** — no row, no bytes, however long the file lingers.
  Shape-independence is already guaranteed by that issue's own
  invariant ("reads return identical bytes either way").
- Q: Is projection state apply-visible, and does it need qualifying by
  placement tier? — A: **Yes, and no qualification is needed.**
  `vision.md#projection-writes-are-events` makes a projection write an ordinary event
  (`es-event-kind: projection-entry.upserted`) demuxed by `apply()`
  into `{type}_projections`, with no separate `PUT` route. So Atomic,
  Durable-Relayed and External all reach projection state by
  committing entries, and every member's projection state is identical
  at a given log index.
- Q: **Does `{type}_projections` have the same defect?** — A: **Yes,
  and it is not in this issue's original scope.** `vision.md#two-ttls`
  defines two independent TTLs, the second being **projection TTL** —
  "how long a projection remains valid/served before it expires," per
  projected entity type, deliberately decoupled from the source
  events' TTL. And `apply()` reads that table: `vision.md#conditional-ordering-guard`
  gives the demux path a **conditional-ordering guard**, "only apply
  if the incoming write's source event outranks whatever's already
  stored," which is an apply-time read whose answer depends on whether
  the row is still there. Member A unswept: row present, ranks
  compared, write possibly skipped. Member B swept: no row, write
  applies unconditionally. Identical entry, divergent state —
  structurally identical to the dedup defect. Everything in ADR 0005
  transfers: log-anchored trigger, carried cutoff, bounded and
  deterministically-ordered chunk.
- Q: Does this settle `vision.md`'s open `6924` (projection TTL
  semantics: absolute vs. sliding/refresh-on-read/write)? — A:
  **Refresh-on-read is ruled out.** `GET /projections/...` is served by
  any member independently, outside consensus. A read that refreshes
  `delete_after` mutates replicated state from unreplicated,
  member-local traffic, so each member's copy drifts by which reads it
  happened to serve — worse than the sweep defect, which at least
  converged. Refresh-on-**write** is fine (writes are events, already
  in the log); absolute expiry is fine. Refresh-on-read could only
  work by making the read itself an event, defeating the point of a
  cheap read.
- Q: Does this issue absorb projection TTL, or spin it out? — A:
  **Absorb the determinism half; push the semantics half back to
  `vision.md`.** Splitting costs more than it saves: a separate issue
  would restate ADR 0005, reach the identical resolution, and land in
  the same increment, since `event-bundle-mechanism`'s increment two
  implements the demux and the conditional-ordering guard sits in that
  same demux beside the dedup insert. The two sweeps differ only in
  which table and which cutoff — one mechanism, two targets. The
  broader `6924` questions (absolute vs. refresh-on-write, per-type
  configuration, what "valid/served" means when a projection expires
  while its source events live on) stay in `vision.md`.
- Q: Refresh-on-read for projection TTL — keep or rule out? — A:
  **Ruled out**, recorded in `vision.md`'s `6924` as a partial
  resolution rather than left in this log.
- Q: One event kind per target, or one kind carrying a `target`
  discriminator? — A: **One kind per target:
  `events.ttl_chunk { cutoff, max_events }` and
  `projection-entry.ttl_chunk { cutoff, max_events }`.** Matches the
  repo's established `{entity}.{verb}` naming and its existing choice
  of `projection-entry.upserted` over an `upserted { target }`, and
  lets the two evolve independently — their TTLs are already
  deliberately decoupled (`vision.md#two-ttls`), so their chunk sizing
  and cadence can diverge too.
- Q: Does `generational-archival` need the same promotion (the issue's
  original open question)? — A: **No — provided it is re-scoped to
  move bytes rather than rows**, which is a change to that issue, not
  just a reading of it. As written (`resolved-019f80ae-...#the-proposal`, predating
  `file-backed-bundle-storage`) "removed from the current/active file"
  most naturally means deleting rows, and *that* version has the
  defect: dedup is row existence, so an archived and an unarchived
  member answer `ON CONFLICT (id)` differently for the same entry.
  Bytes-only archival keeps the row (`id`, `delete_after = NULL`,
  metadata, a pointer to the generation holding the body) and moves
  only the body, so dedup is untouched — and rows are small and these
  events are never-TTL by definition, so retaining them costs little.
  `file-backed-bundle-storage` already frames archival as a file-level
  operation ("rewrite-and-rename into a new generation... standard LSM
  compaction", composing with archival). The grace period may then stay
  wall-clock, and may even differ per member, because it governs only
  physical placement — member-local under that issue's standing
  invariant.
- Q: What would break bytes-only archival? — A: **`apply()` reading an
  archived body.** Cold storage makes a read slow or failing; a fetch
  inside `apply()` is ambient nondeterminism, and a *failed* fetch is
  worse than divergence — it is an `apply()` that errors, which
  `resolved-019f8c19-...#apply-must-be-total` names as the one genuine poison pill.
  The plugin contract does not currently hand a plugin anything
  archivable: `issue-01a08744-...#plugins-invoked-per-part` describes the invocation
  input as the bundle being applied — "invoked per-part, with the
  whole bundle as context — what came before (already applied), what
  comes after (not yet)", where "what came before" means earlier parts
  of *this* bundle rather than arbitrary history — and the current
  entry's bytes are always warm. But that passage describes what a
  plugin is *given*, not a prohibition on reaching past it, so the
  rule needs stating rather than inferring: **`apply()` may read
  bodies only from the entry it is applying.** Anything wanting
  historical bodies at apply time is asking for a cold-storage fetch
  inside the state machine, and the answer is no regardless of
  archival.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
