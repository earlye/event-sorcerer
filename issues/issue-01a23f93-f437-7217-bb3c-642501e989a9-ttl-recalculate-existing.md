# `topic.changed { recalculateExisting }`: retroactive TTL recalculation

## Context

Split out of
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
by its 2026-12-03 grill. That issue built the topic registry and
`topic.changed { ttlMillis }` for future ingestions only. The topic TTL
lives in the topic's `es_topics` registry row, and ingestion applies
`effective = min(es-ttl, topic ttl, governing)`, with an absent value
counting as infinity.

This issue adds an opt-in retroactive change. An operator publishes
`topic.changed` with a `recalculateExisting` object on the group-topic:

```
es-event-kind: topic.changed
es-id: 01a24c7e-5b10-7a3c-9f21-6d0e8b4a1c55
es-topic: <group id>
content-type: application/json

{
  "name": "orders",
  "ttlMillis": 86400000,
  "recalculateExisting": {
    "mode": "absolute",
    "deleteAfter": 1767225600000
  }
}
```

## Design (settled by the 2026-12-06 grill)

### Wire format

- If `recalculateExisting` is absent, the event behaves as it does
  today. Today `TopicChangedBody` uses `deny_unknown_fields`, so the
  new field must be added to the body struct, which Gate 1 and
  `apply()` both decode.
- `{ "mode": "relative" }` recomputes live rows from the new
  `ttlMillis`, and projection tombstones from the resulting tombstone
  TTL. It refuses `deleteAfter` and `tombstonePurgeAfter`.
- `{ "mode": "absolute", "deleteAfter"?, "tombstonePurgeAfter"? }` sets
  fixed epoch-millisecond timestamps.
  - `deleteAfter` applies to live rows: every events row, and live
    projection rows.
  - `tombstonePurgeAfter` applies to projection tombstones. Like
    `tombstoneTtlMillis`, it is allowed only on a projection type.
  - Each field is optional, but at least one is required. An absent
    field leaves that class of rows alone. `null` is rejected.

### How each row is recomputed

- **Events, relative:** `ingested_at + min(es-ttl, new topic ttl,
  governing)`.
  - `es-ttl` is parsed in Rust from the row's `headers`.
  - The governing TTL is the one stamped on the chunk's own log entry.
    It is deterministic, and it is the current ceiling rather than the
    one at ingestion, which is not stored.
- **Events, absolute:** `min(deleteAfter, ingested_at + governing)`.
- **Projections, relative:** `upserted_at + ttl` for live rows, and
  `upserted_at + tombstone ttl` for tombstones. Projection TTL is not
  capped by the governing TTL, as at upsert.
- **Projections, absolute:** `deleteAfter` for live rows, and
  `tombstonePurgeAfter` for tombstones.
- Each chunk selects up to `max_rows` rows with a plain bounded
  `SELECT`, computes the new values in Rust, and updates each row with
  `UPDATE ... WHERE id = ?`. That avoids the
  `UPDATE ... WHERE id IN (SELECT ... LIMIT)` form, so no new
  turso-conformance claim is needed.

### Schema

- `{type}_projections` gains `upserted_at` (the upsert entry's
  `ingested_at`), `upserted_log_index` and `upserted_part`: the
  position `(log_index, part)` of the part that wrote the row. There are
  no production databases, so old rows need no fallback.
- A new `es_ttl_recalcs` table holds one row for each ongoing
  recalculation.
  - Its key is `(log_index, part)` of the `topic.changed` entry.
  - It also records the topic, the mode, the new TTLs, `deleteAfter`,
    `tombstonePurgeAfter`, and a cursor.
  - `topic.changed` inserts the row in `apply()`, inside the same
    savepoint as its other writes, following ADR 0008's pattern.
  - The checkpoint `Contents` carries the table, as it already carries
    `es_evict_purges`. The table also goes in the DDL and in `TABLES`.

### Chunks

- There is one chunk kind, `topic.ttl_recalc_chunk`, with the body
  `{ recalc_log_index, recalc_part, max_rows }`.
  - The body names the recalculation row and carries no values, so a
    client can't forge them. `max_rows` is clamped.
  - A chunk whose row is missing is stale, and it is applied as a
    no-op.
  - When a chunk updates fewer than `max_rows` rows, it deletes the row
    and stores `topic.ttl_recalc_completed`, as `events.evict_completed`
    does for purges.
- **Cursor and upper bound:**
  - The upper bound is the `topic.changed` event's own position
    `(log_index, part)`. Rows from earlier parts of the same bundle
    were ingested before the change, so they are recalculated.
  - Events use the cursor `(log_index, part)` within the topic, with
    the existing `(topic, log_index)` index. Rows at or after the
    `topic.changed` event's position `(log_index, part)` are skipped,
    because they already have the new TTL.
  - Projections use a cursor by `id`. Rows whose
    `(upserted_log_index, upserted_part)` is at or after the bound
    position are skipped.
- **Proposer:** `TtlManager::run_once` proposes recalculation chunks
  first, oldest row first, and then runs its eviction sweeps in the
  same pass. Rows that a recalculation makes due are evicted in that
  pass. No new wake mechanism is needed, and none exists today.
- **Overlapping recalculations on one topic** run one after another in
  log order. A newer one does not cancel an older one.

### Settled constraints that are unchanged

- Every `delete_after` change derives from the log, never from
  `now()` (`docs/adr/0005-log-driven-ttl-eviction.md`,
  `issues/resolved/resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`).
- Recalculation is chunked and self-paced. Each chunk is a log entry,
  with a bounded size and a deterministic boundary.

## Out of scope

- Per-row TTL specification, which the 2026-12-03 grill mentioned as a
  possible future direction.

## Relevant files

- `event-sorcerer-sdk/src/ttl.rs` (`TtlChunkBody`, `TtlManager`)
- `event-sorcerer-sdk/src/evict.rs` (`PurgeManager`, `es_evict_purges`)
- `event-sorcerer-sdk/src/storage/event_store.rs` (`chunk`, `probe`)
- `event-sorcerer-sdk/src/storage/demux.rs` (`run_chunk`, `effective_ttl`)
- `docs/adr/0005-log-driven-ttl-eviction.md`, `docs/adr/0008-chain-purge.md`
- `turso-conformance/tests/claim_bounded_eviction_chunk.rs`

## Grill Log

### 2026-12-06

- Q: Relative mode must respect each row's own `es-ttl`, but `es-ttl`
  is stored only in the `headers` blob, and the governing TTL at
  ingestion is not stored. How should the chunk compute the new
  `delete_after`? — A: In Rust, row by row. The chunk selects up to n
  rows by cursor with a plain bounded `SELECT`. `apply()` parses each
  row's `es-ttl` from `headers`, computes `ingested_at + min(es-ttl,
  new topic ttl, governing)`, and runs `UPDATE ... WHERE id = ?` for
  each row. The governing ceiling is the one stamped on the chunk's own
  log entry. That value is deterministic, and it is the current ceiling
  rather than the one at ingestion. This approach avoids the
  `UPDATE ... WHERE id IN (SELECT ... LIMIT)` form, so no new
  turso-conformance claim is needed. Rejected: a `requested_ttl` column
  plus a backfill (more schema and migration work), and ignoring
  `es-ttl` (lengthening a topic TTL would keep rows longer than their
  producer asked for).
- Q: Should this issue cover projection-entry TTL
  (`{type}_projections`), whose rows have no `ingested_at` or
  `log_index`? — A: Yes, both modes. Add an `upserted_at` column to
  `{type}_projections`, set from the upsert entry's `ingested_at`, as
  the base time for relative mode. No fallback is needed for rows
  without it, because there are no production databases today.
  Rejected: leaving projections out of scope, and supporting absolute
  mode only.
- Q: What is the wire format, and how are tombstones handled? — A:
  `recalculateExisting` is an object with a `mode`. Example:
  `{ "name": "orders", "ttlMillis": 86400000, "recalculateExisting":
  { "mode": "absolute", "deleteAfter": 1767225600000 } }`. An absent
  `recalculateExisting` behaves as today. In `relative` mode, live rows
  are recomputed from the new `ttlMillis`, and projection tombstones
  from the resulting tombstone TTL. `absolute` mode carries
  `deleteAfter` (live rows: all events rows and live projection rows)
  and `tombstonePurgeAfter` (projection tombstones only; allowed only
  on a projection type, like `tombstoneTtlMillis`). Both are epoch
  milliseconds. Each is optional, but at least one is required. An
  absent field leaves that class of rows alone, and `null` is
  rejected. For events, the absolute value is still capped per row at
  `ingested_at + governing`. `relative` mode refuses both fields.
- Q: Progress row, chunk kind, cursor, proposer, and overlapping
  recalculations? — A: All as recommended. An `es_ttl_recalcs` row is
  keyed by the `topic.changed` entry's `(log_index, part)` and carried
  by checkpoints. One chunk kind, `topic.ttl_recalc_chunk { recalc_log_index,
  recalc_part, max_rows }`, carries no values. A stale chunk is a no-op.
  A short chunk deletes the row and stores `topic.ttl_recalc_completed`.
  The events cursor is `(log_index, part)`, bounded by the
  `topic.changed` log index. The projection cursor is by `id`, bounded
  by a new `upserted_log_index` column. `TtlManager::run_once`
  proposes recalculation chunks before its eviction sweeps, which
  replaces the "wake `TtlManager`" requirement. Overlapping
  recalculations run in log order, and a newer one does not cancel an
  older one. Rejected: a sibling `RecalcManager` (more code, and still
  no wake), and cancelling older recalculations (needs per-field
  logic).

### 2026-12-07

- Correction: the upper bound is the `topic.changed` event's position
  `(log_index, part)`, not its log index alone, because rows from
  earlier parts of the same bundle were ingested before the change and
  must be recalculated. Projection rows gain `upserted_part` so that
  they can be bounded on the pair.
