# `topic.changed { recalculateExisting }`: retroactive TTL recalculation

## Context

Split out of
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
by its 2026-12-03 grill. That issue built the topic registry and
`topic.changed { ttlMillis }` for future ingestions only. The topic TTL
lives in the topic's `es_topics` registry row, and ingestion applies
`effective = min(es-ttl, topic ttl, governing)`, with an absent value
counting as infinity.

This issue adds the opt-in retroactive change. An operator publishes
`topic.changed { ttlMillis, recalculateExisting: relative | absolute }`:

- `relative` recomputes each row from its own ingestion time:
  `delete_after = ingested_at + new_ttl`.
- `absolute` sets every matching row to one fixed timestamp that the
  `topic.changed` event carries: `delete_after = fixed_timestamp`.

Both modes stay under the governing TTL ceiling, computed from each
row's own `ingested_at`, as at ingestion.

Constraints that are already settled:

- Every `delete_after` change derives from the log, never from
  `now()` (`docs/adr/0005-log-driven-ttl-eviction.md`,
  `issues/resolved/resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`).
- Recalculation is chunked and self-paced. Each chunk is proposed as a
  log entry, with a bounded size and a deterministic boundary.
- An `UPDATE` chunk does not shrink its own work set the way an
  eviction `DELETE` does. It needs a saved position, or a predicate
  that skips rows that are already done.
- The pattern of ADR 0008 (chain purge) fits: `topic.changed` writes an "ongoing
  recalculation" row in its own `apply()`. That row is carried by
  checkpoints, and a stateless leader loop (like `PurgeManager`,
  `event-sorcerer-sdk/src/evict.rs`) proposes chunks from the oldest
  row.
- The chunk body names the work and does not carry the values. The
  new TTL and the absolute timestamp come from the recorded row, so a
  client can't forge them.
- The turso translator refuses `ORDER BY`/`LIMIT` directly on DML, so
  the chunk needs the `WHERE id IN (SELECT ... ORDER BY ... LIMIT n)`
  form. The `UPDATE` variant of that form needs a new
  `turso-conformance` claim.
- After a recalculation, `TtlManager` should be woken, because rows
  may now be due.

## Open

- The event kind and body for a recalculation chunk (precedent
  suggests `events.ttl_recalc_chunk`), and whether `TtlManager` or a
  sibling loop proposes it.
- The ordering key. `(delete_after, id)` is unsuitable because the
  chunk changes `delete_after`. The existing `(topic, log_index)` index
  suggests a `(log_index, part)` cursor within the topic, with the
  `topic.changed` entry's own log index as the upper bound. Rows
  applied after it already have the new TTL.
- Whether projection-entry TTL (`{type}_projections`) needs the same
  treatment.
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
