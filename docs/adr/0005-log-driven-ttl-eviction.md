# TTL eviction is triggered by an event in the log, not by a local sweep

An event's retention is replicated state, and
`resolved-019f6bef-...-global-per-group-event-store.md#ingestion-time-is-leader-assigned` already
ensures its *value* is: `delete_after = ingestion_time + ttl`, with
`ingestion_time` "leader-assigned pre-commit and carried inside the
log entry, never `now()` read in `apply()` — or members compute
different `delete_after` values and diverge." The *moment of deletion*
was left to a local mechanism: a chunked, self-paced background sweep
running `DELETE WHERE delete_after < now()`
(`resolved-019f67cd-...-per-group-storage-layout.md#eviction-always-chunks`, `resolved-019f67cd-...-per-group-storage-layout.md#uniform-eviction-delete`),
named in `docs/adr/0004-...#eviction-is-a-background-writer` as a writer distinct from `apply()`
and, per `0004-one-shared-event-store-table-per-group.md#row-granularity-is-a-performance-property`, able to "run genuinely concurrently with it".

That is sound only while nothing inside `apply()` reads what the sweep
deletes. Gate 2 dedup does. Duplicate detection is `ON CONFLICT (id)
DO NOTHING` against the live event rows, with the dedup window
deliberately tracking the event's retention rather than the log's
(`resolved-019f6760-...-events-api.md#dedup-against-live-event-rows`), and nothing outlives an
event row for dedup purposes. So a bundle carrying an `es-id` whose
earlier copy has expired but not been swept everywhere applies as a
duplicate on a member that has not yet swept and as a fresh insert on
one that has: divergent state and divergent `AppResponse` from
identical input at an identical log index.

Routine TTL eviction is therefore triggered by an ordinary event
carrying a leader-stamped cutoff timestamp. Every member executes
`DELETE WHERE delete_after < {carried cutoff}` when it applies that
entry, at that log index, regardless of its own clock. This deletes
from the event store only; RAFT log entries continue to be discarded
wholesale by compaction on RAFT's own cadence, and the decoupling of
compaction from TTL is unaffected.

The mechanism is not new to the project.
`issue-01a08744-...-plugin-lifecycle.md#log-anchored-trigger` states it generally
for checkpointing — "an ordinary event whose `apply()` handler fires
the local trigger. Because apply is ordered, every member fires it at
exactly the same *state* ... whatever the wall-clock time or however
far behind the member was" — and `issue-01a08744-...-plugin-lifecycle.md#convention-worth-naming` notes it is "not a
one-off pattern" and is "worth naming as a convention rather than
inventing twice."
`resolved-019f80ab-...-events-evict-immediately.md#gc-requested` already
proposes the event itself, `events.gc_requested`, but frames it as a
way to bypass throttling rather than as the mechanism. Carrying a
cutoff and making it authoritative is the change.

## Considered Options

- **Keep the local wall-clock sweep** — rejected. It is cheaper, needs
  no log traffic, and keeps eviction off the applier, but it makes
  event-store contents a function of each member's timer phase rather
  than of the log prefix. Any apply-time decision reading those rows
  is then nondeterministic, and dedup is such a decision by design.
  The failure is silent: members diverge without erroring, and the
  divergence surfaces later as inconsistent read results rather than
  as a detected fault.
- **Filter reads on `delete_after` and let physical deletion lag** —
  rejected. Making an expired-but-present row invisible would render
  physical divergence harmless, but the predicate is
  `delete_after > now()`, and evaluating it inside `apply()` is a
  wall-clock read inside `apply()` — precisely what the
  `ingestion_time` fix forbids, for precisely the same reason. It
  relocates the nondeterminism from the sweep into the predicate.
  Comparing against the entry's own leader-stamped `es-ingested-at`
  instead is deterministic, but is sound only if physical retention is
  guaranteed to exceed logical retention for every entry still to be
  applied — a constraint on the sweep, so the sweep must still be
  governed and this becomes the chosen option with extra steps.
- **Give dedup a substrate the sweep does not touch** (an id
  tombstone table, or retaining whole entries) — rejected. It fixes
  dedup specifically while leaving the general property broken, so
  every future apply-time read of the event store has to rediscover
  the hazard and argue its own exemption. It also reintroduces
  retention of identifiers past the point where the events they name
  were deleted, which the per-event `delete_after` design exists to
  avoid.
- **Trigger eviction from an ordinary event carrying a cutoff** —
  chosen. It restores the event store to being a deterministic
  function of the log prefix, which is what every apply-time read
  depends on, and it reuses a convention the project has already named
  twice.

## Consequences

- **Eviction promptness is coupled to leader liveness.** With no
  leader there are no eviction events, so data outlives its TTL for
  the duration of an election or outage. Given that the motivating
  scenario for prompt eviction is secrets discovered in a topic
  (`resolved-019f80ab-...-events-evict-immediately.md`), this is
  compliance-relevant rather than merely operational. A bounded window
  is defensible; it is recorded here so it is a known property rather
  than a discovered one.
- **Eviction competes with publishing for the applier.**
  `resolved-019f67cd-...#eviction-always-chunks` designed chunking and a **nicety
  duration** on the assumption that eviction was a background,
  latency-insensitive second writer that at worst contended for the
  table — an assumption `docs/adr/0004-...#eviction-is-a-background-writer` then relied on. Under
  this decision eviction occupies the single serial applier instead.
  That design needs revisiting on its own terms: the chunk bound is
  still wanted, but pacing between chunks now means pacing the log,
  not pacing a background loop.
- **Each sweep costs a log entry**, with the quorum round-trip and log
  space that implies, for work that was previously local and free.
- **Row-granular MVCC conflict detection loses its remaining
  purpose here.** `docs/adr/0004-...#row-granularity-is-a-performance-property` keeps it as a performance
  property because it lets eviction run without pausing appends. With
  eviction inside `apply()` there is nothing to run concurrently with;
  the claim remains pinned in `turso-conformance`, but the event store
  is no longer the reason.
- **`generational-archival` is left inconsistent with this and should
  be reconciled.** `resolved-019f80ae-...#grace-period` triggers archival on a
  configurable grace period — a second non-log-anchored wall-clock
  mechanism that moves rows out of the active store. Whether it needs
  the same promotion depends on whether archived rows stay readable to
  `apply()`, which that issue does not yet say.
- **A member that has not applied the eviction entry still holds the
  rows**, which is correct and worth stating plainly: eviction is now
  a point in the log, so "has this been evicted?" is answered by a log
  position rather than by a wall clock, and a lagging member is behind
  rather than wrong.

## Follow-ups

Recorded after this decision, from the grill and verification in
`issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md` (2026-09-14/15).
The decision above is unchanged; these discharge consequences it left
open and correct one expectation it carried.

- **The chunk's query shape is fixed, and it is not the obvious one.**
  `DELETE ... ORDER BY ... LIMIT` does not work in turso, and there is
  no `SQLITE_ENABLE_UPDATE_DELETE_LIMIT` to turn it on as in stock
  SQLite. It is however **one guard away from working, not absent**:
  the grammar parses `order_by` and `limit` into `Stmt::Delete`
  (`turso@4b59a37:sqlite/parser/src/parser.rs:4639-4659`), and the refusal is an
  unconditional check in the translator
  (`turso@4b59a37:core/translate/mod.rs:287-289`) that reads as a `ParseError` only
  because `bail_parse_error!` is the macro it uses. An NQAF ask is
  therefore available and would be cheap — ADR 0003
  (`docs/adr/0003-turso-conformance-crate.md#failing-test-is-the-nqaf-ask`) makes the
  failing conformance test itself "the strongest form" of one — but it
  is **deferred, not filed** (2026-09-16): nothing here depends on it
  landing, and upstream is expected to reach it unprompted. The
  reproducer stays in `claim_4b` if that changes. The chunk is `DELETE FROM {target} WHERE id IN (SELECT id ...
  ORDER BY delete_after, id LIMIT n)`. The `ORDER BY` is load-bearing
  rather than cosmetic: members may legitimately differ in physical
  storage shape, so an unordered `LIMIT n` is not a group-wide
  constant. Pinned by
  `turso-conformance/tests/claim_bounded_eviction_chunk.rs`.
- **"Pacing between chunks now means pacing the log" is withdrawn.**
  The nicety duration is retired outright rather than ported. It
  existed because eviction was a concurrent second writer with no
  shared queue to arbitrate; the single serial applier is a FIFO that
  interleaves publishes between chunks on its own, and a driver loop
  closed on the `AppResponse` keeps at most one eviction entry in
  flight. Its replacement, chunk size, trades per-chunk stall against
  log traffic — a different question from the throughput-share one the
  nicety duration answered.
- **`{type}_projections` needs the same treatment.** Projection TTL is
  a second, independent TTL (`vision.md#two-ttls`), and the demux
  path's conditional-ordering guard (`vision.md#conditional-ordering-guard`) reads rows it
  expires. Hence two event kinds, `events.ttl_chunk` and
  `projection-entry.ttl_chunk`. This also rules out refresh-on-read
  for projection TTL, recorded in `vision.md`'s open `6924`.
  Amended by `0018-ttl-expiry-tombstones-a-projection-row.md`: the
  projection chunk turns an expired live row into a tombstone, which
  it announces as a delete, and deletes only expired tombstones.
  Amended by `0023-ttl-expiry-tombstones-an-event.md`: the events
  chunk does the same for events, so the dedup window is now the
  event's retention plus its topic's `tombstoneTtl`, not the
  retention alone.
- **`generational-archival` is reconciled**, discharging the
  consequence above that left it inconsistent. It needs no promotion
  once re-scoped to move **bytes, not rows**: keeping the row leaves
  dedup untouched, and physical placement is member-local. Guarded by
  a standing rule — `apply()` may read bodies only from the entry it
  is applying — since a cold-storage fetch inside the state machine
  risks an `apply()` that errors, the one genuine poison pill.
- **A chunk is convergent, not idempotent.** Run twice it removes up to 2n
  rows at a time, not n. Duplicates are harmless because every chunk
  removes only
  rows whose `delete_after` is already below the carried cutoff, so an
  extra chunk advances the sweep rather than doing wrong work. Nothing
  relies on a chunk being replayable: `last_applied_log` and the data
  it describes advance under a single outer commit, so no entry applies
  twice.
- **The vocabulary is now in `CONTEXT.md`** — **log-anchored** for the
  trigger convention (a name `issue-01a08744-...#convention-worth-naming` asked for)
  and **apply-visible state** for the invariant this generalises to:
  everything `apply()` reads must be a deterministic function of the
  log prefix.
