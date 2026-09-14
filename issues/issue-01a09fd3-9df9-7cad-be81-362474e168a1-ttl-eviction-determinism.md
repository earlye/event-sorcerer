# TTL eviction must be deterministic across members

## Context

TTL eviction is specified as a local, self-paced, wall-clock
background sweep. Gate 2 dedup reads the rows that sweep deletes.
Those two facts together make the same bundle apply differently on
different members, which is divergence of replicated state from a
deterministic input.

**The dedup half.** Duplicate detection is `INSERT ... ON CONFLICT
(id) DO NOTHING` against the live event rows, and the dedup window is
deliberately the event's own retention rather than the log's:
`issue-019f6760-...-events-api.md:162-165` — "Not against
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
(`issue-019f67cd-...-per-group-storage-layout.md:185-209`), executing
`DELETE WHERE delete_after < now()` (`:235`). `now()` is read by
whichever process runs the sweep, at whatever moment it runs.
`docs/adr/0004-...:45-47` names eviction explicitly as a writer
distinct from `apply()` — "The shared event-store table has exactly
one latency-sensitive writer (`apply()`); its other writers — chunked
TTL eviction and `recalculateExisting` — are background and
latency-insensitive" — and `:55-56` records that turso's row-granular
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
`issue-019f8c19-...-event-bundle-mechanism.md:303-310` places dedup at
Gate 2 on the grounds that apply-time state is identical everywhere:
dedup conflicts "are perfectly deterministic at
Gate 2 since the state they read is an Atomic-tier projection
maintained by the same `apply()` — every replica sees identical state
at that exact log index." Two things are wrong with that as applied to
the event store. The state is not maintained by `apply()` alone —
`docs/adr/0004-...:45-47` names two other writers. And the claim was
widened without argument from the one it derives from:
`issue-019f67cd-...:140-145` establishes it for **topic and authz
state** — "every replica reads identical topic/authz state at the same
log index, so an apply-time rejection is a consistent decision rather
than a divergence." Topic and authz state have no TTL and no
background deleter. The event store has both. The Gate 2 argument is
sound for the state it was written about and unsound for the state it
was extended to.

**The vocabulary for this already exists in the repo, twice, without
being pointed here.**
`issue-019f6bef-...-global-per-group-event-store.md:414-420` fixes a
sibling defect: `delete_after = ingestion_time + ttl` is
replicated state, so `ingestion_time` "must be **leader-assigned
pre-commit and carried inside the log entry**, never `now()` read in
`apply()` — or members compute different `delete_after` values and
diverge." That makes the *value* replicated. It says nothing about the
*moment of deletion*, which is the remaining half.
`issue-019f80ab-...-events-evict-immediately.md:17-23` argues its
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
`issue-019f6bef-...:414-420` forbids, for exactly the same reason.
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

`issue-019f80ab-...-events-evict-immediately.md:30-37` already
proposes the event — `es-event-kind: events.gc_requested`, "an
explicit, on-demand 'run the eviction loop now, bypassing the normal
nicety-duration throttling' trigger" — but frames it purely as a
promptness optimisation over a sweep that remains the real mechanism.
Carrying a cutoff and making it the mechanism is the change; the event
itself is already designed.

The pattern is established and named.
`issue-01a08744-...-plugin-lifecycle.md:118-124` states it in general
form for checkpointing: "an ordinary event whose `apply()` handler
fires the local trigger. Because apply is ordered, every member fires
it at exactly the same *state* — applying entry N means the state
machine is precisely post-N, whatever the wall-clock time or however
far behind the member was." The same file, `:126-130`, observes that
this is "Not a one-off pattern" and is "Worth naming as a convention
rather than inventing twice." Routine TTL eviction is the third
instance.

## Accepted costs

- **Eviction promptness becomes coupled to leader liveness.** No
  leader means no eviction events, which means data outliving its TTL
  for the duration of an election or an outage. This is
  compliance-relevant rather than merely operational, given the
  secrets-in-a-topic scenario motivating
  `issue-019f80ab-...-events-evict-immediately.md`. A bounded window
  is defensible; it needs stating rather than discovering.
- **Eviction work moves onto `apply()`'s critical path.** The
  chunking and pacing design at
  `issue-019f67cd-...-per-group-storage-layout.md:185-209` assumed
  eviction was off to the side and latency-insensitive, and the nicety
  duration exists to stop a catch-up run starving publish traffic.
  Under this resolution, eviction competes with publishes by occupying
  the applier rather than by contending for the table. That design
  needs revisiting on its own terms; it is not silently invalidated,
  but its central assumption no longer holds.
- **Every sweep costs a log entry**, and therefore quorum
  participation and log space, for work that was previously local.

## Open questions

- **Who injects the eviction event, and on what cadence?** A timer on
  the leader is the obvious answer, and the mechanism is indifferent
  to the source — anything that can submit an event will do. What
  needs deciding is whether a member falling behind on eviction is an
  operational signal worth surfacing.
- **Does chunking survive as one event per chunk, or one event per
  sweep?** One event per chunk preserves the bounded-transaction
  property directly but multiplies log traffic. One event per sweep
  keeps the log quiet and puts an unbounded `DELETE` on the applier,
  which is what chunking was introduced to prevent. A carried chunk
  limit, with the applier looping until caught up, is a third shape.
- **`generational-archival` has the same hazard, undiscussed.**
  `issue-019f80ae-...-generational-archival.md:29-37` resolves "how
  does the system know an event has already been projected?" with a
  configurable grace period (archive after N days) — a second
  non-log-anchored wall-clock trigger that moves rows out of the
  active store. Whether archival needs the same promotion, or whether
  it is safe because archived rows remain readable, is not settled
  here.
- **Does anything other than dedup read state the sweep mutates?**
  Dedup is the case that forces this. If a plugin verdict at Gate 2
  can also depend on the presence of an expired row, the same argument
  applies to it and the resolution already covers it — but the scope
  of what Gate 2 reads is worth enumerating once rather than
  rediscovering per feature.

## Relevant files

- `issues/issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` —
  dedup's substrate and window (`:162-177`).
- `issues/issue-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
  — the chunking and pacing design (`:185-209`), the uniform eviction
  query (`:235`), and the Atomic-tier determinism argument this
  extends (`:140-145`).
- `issues/issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
  — `delete_after`, the governing TTL, and the `ingestion_time`
  determinism fix (`:414-420`) that is this issue's precedent.
- `issues/issue-019f80ab-b8db-7821-91e9-bbeb5f196b1e-events-evict-immediately.md`
  — `events.gc_requested` (`:30-37`) and the Atomic-tier argument
  whose contrapositive is this issue (`:17-23`).
- `issues/issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`
  — the ordinary-event-fires-a-local-trigger convention
  (`:118-130`).
- `issues/issue-019f80ae-7e8e-7523-a46e-54a55fb6f56b-generational-archival.md`
  — a second wall-clock trigger with the same hazard (`:29-37`).
- `docs/adr/0004-one-shared-event-store-table-per-group.md` — names
  eviction as a concurrent second writer (`:44-58`).
- `docs/adr/0005-log-driven-ttl-eviction.md` — the decision recorded
  here.

## Blocking

- `issues/issue-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — increment two implements Gate 2, whose dedup path is the thing
  this defect breaks. The demux loop cannot be written against a
  substrate whose contents differ per member at a given log index, so
  this resolves first.
