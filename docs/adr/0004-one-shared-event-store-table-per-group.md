# A group's events live in one shared table, not one table per topic

`per-group-storage-layout` split committed events into per-topic tables
(`{topic-id}_events`) for a stated reason: turso's `BEGIN CONCURRENT` gives
non-contending concurrent writers when those writers touch disjoint *tables*, so
per-topic tables would let different topics be written in parallel. That reason
does not survive contact with the write path. A group's RAFT log is a total
order with one authoritative writer; openraft's `RaftCore` is a single task, and
`apply` is `&mut self` (`state_machine.rs apply() :722@840631dfed67`) iterating entries in commit order
(`state_machine.rs apply_entries() :812@840631dfed67`). Publishers, and **Event apprentices** forwarding
over any number of connections, multiply concurrency *upstream* of storage and
then funnel into that one serial applier. Topic-vs-topic write contention never
materialises, so disjoint tables buy nothing against it.

<a name="vision-one-file-per-group"></a>
`vision.md` had already stated this, in the storage-engine discussion that chose
turso: SQLite being single-writer-per-file is "not obviously a problem since RAFT
already serializes writes through one leader per group (one file per group
matches `8245` cleanly)" (`vision.md#one-file-per-group-matches-8245`). The per-topic split's concurrency
rationale contradicted the vision document's own model of the write path; this
ADR restores the agreement rather than establishing something new.

Events therefore live in one shared per-group table — the global event store of
`issue-019f6bef-...-global-per-group-event-store.md` — and per-topic tables do
not survive. Per-topic ordering for cursor-based subscribe becomes a secondary
index (`topic_id`, `log_index`) on that table.

## Considered Options

- **Keep per-topic tables for write concurrency** — rejected: the concurrency it
  protects does not exist, and the cost is real. An unbounded, dynamically-grown
  set of tables cannot be the target of a foreign key, which is what forced the
  custom `AFTER DELETE` trigger design that per-event `delete-after` later
  eliminated, and it makes any corpus-wide query (notably the reverse-link
  lookup the admin UI's `es-event-card` needs) a scan across every table.
- **Keep per-topic tables for TTL boundaries** — already retired independently:
  per-event `delete-after`, computed once at ingestion, makes eviction a single
  uniform `DELETE WHERE delete_after < now()` with no per-topic lookup.
- **One shared table** — chosen. Enables the native two-FK `ON DELETE CASCADE`
  cleanup for `link_edges`, makes reverse-link queries tractable, and gives up
  nothing that was actually being used.

## Consequences

<a name="eviction-is-a-background-writer"></a>
- The design no longer depends on turso's MVCC conflict detection being
  row-granular. The shared event-store table has exactly one latency-sensitive
  writer (`apply()`); its other writers — chunked TTL eviction and
  `recalculateExisting` — are background and latency-insensitive, and may simply
  take the same connection lock `apply()` uses. `per-group-storage-layout`'s
  nicety duration already exists to keep such a run from starving publish
  traffic. **The layout is correct even under table-level granularity.**

<a name="row-granularity-is-a-performance-property"></a>
- Row granularity remains worth having, but as a performance property rather
  than a design prerequisite: it is what lets eviction proceed without pausing
  appends. It is pinned in `turso-conformance` (ADR 0003), no longer a blocker
  on the global store. **Verified 2026-09-03: turso does provide it**
  (`check_rowid_for_conflicts`, first-committer-wins per row key), so eviction
  and `recalculateExisting` may run genuinely concurrently with `apply()`
  rather than sharing its connection lock. The lock-sharing fallback described
  above is therefore available but unnecessary.
- `FOREIGN KEY ... ON DELETE CASCADE` becomes *more* load-bearing, not less,
  since collapsing into one table is precisely what makes native cascade
  possible for `link_edges`. It was the one blocking conformance claim, with no
  graceful degradation available short of returning to the custom trigger —
  **verified 2026-09-03**, firing on both the source and the target event's
  deletion, with `PRAGMA foreign_keys = ON`.
- The genuinely concurrent, latency-sensitive writers in the system are
  External-tier projection writes, which
  `issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md` records as
  skipping consensus entirely. They write `{type-id}_projections`, which remain
  separate per projection type — so if MVCC granularity matters anywhere for
  latency, it is there, not in the event store.
  **Updated 2026-11-29:** projection writes no longer skip consensus by
  default. They go through consensus like any event, and skipping it is a
  per-projection-type opt-out (`consensus: bypass`); see
  `docs/adr/0010-topics-and-projection-types-are-one-concept.md`. The point
  above still holds for the projection types that opt out.
- This ADR contradicts a documented earlier conclusion in
  `per-group-storage-layout`, which is why it is recorded here rather than only
  as an issue edit: a reader finding that issue's per-topic reasoning needs to
  know it was superseded and why.
