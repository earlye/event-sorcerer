# Decide whether to enable turso MVCC and per-consumer connections

## Context

Split out of
`issues/resolved/resolved-01a25141-0d49-747a-9982-33a60b064935-turso-mvcc-not-enabled.md`.

MVCC is not switched on in turso today. Every read and write on a member,
except the checkpoint read view, takes turns on one database connection
behind one `tokio::sync::Mutex`. That includes `apply()`, `/ws/v1` page
reads, and the bypassed projection writes that the leader stores outside
the log
(`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`).
The checkpoint read view (`View`) already reads on a connection of its
own. A
bypassed write saves the consensus round trip and the log fsync, but it
still waits behind every other read and write on the leader's connection.

ADR 0010 decision 1 says that "turso's row-granular MVCC means that
concurrent bypassed writes to different entities of one type do not
contend". That only holds once MVCC is on and each writer has its own
connection.

### What the earlier issue found

- The pinned turso (`turso_core` 0.8.0, fork commit `ff6103c`) supports
  MVCC: `PRAGMA journal_mode = mvcc` per connection, and `BEGIN
  CONCURRENT` requires it. The conformance suite already opens
  connections that way (`turso-conformance/src/lib.rs`, `open_mvcc`), and
  `claim_mvcc_granularity` pins that conflicts are detected per row.
- Turso still calls MVCC experimental. Its `COMPAT.md` says that all
  statements on one connection share one MVCC transaction, so two
  consumers cannot share a connection under MVCC any more than they can
  today.
- Enabling MVCC alone would not remove the queueing. `GroupDb::handle()`
  gives every consumer a clone of the same `Arc<Mutex<Conn>>`
  (`event-sorcerer-sdk/src/storage/turso_db.rs:518@47c4891`), so each
  consumer would also need its own connection. The module doc already
  names per-consumer handles as the seam for that
  (`event-sorcerer-sdk/src/storage/turso_db.rs:4@812c758`).
- Under MVCC, turso keeps a logical log beside the db, which a host must
  copy and wipe with it
  (`event-sorcerer-sdk/src/storage/turso_db.rs:41@812c758`).

### What has changed since

- The ordering guard is now one statement: `upsert_row` runs `INSERT …
  ON CONFLICT(id) DO UPDATE … WHERE excluded.source_index >
  {table}.source_index RETURNING id`
  (`event-sorcerer-sdk/src/storage/projection.rs:263@578efed`). There is
  no gap between the comparison and the write, so concurrent writers on
  separate connections cannot break the guard. The conformance test
  `turso-conformance/tests/claim_conditional_upsert.rs` pins that a
  skipped `DO UPDATE` returns no `RETURNING` row. That test opens its
  connection with MVCC on, while the product runs without it; if MVCC is
  enabled, the two match.
- `just bench` measures projection write throughput and p50/p99 latency
  on an in-process three-member cluster, under `consensus: required` and
  `consensus: bypass`
  (`event-sorcerer-sdk/tests/projection_write_bench.rs`). The first
  numbers are in the resolved issue above.

### What MVCC would mean for `apply()`

`apply()` (`event-sorcerer-sdk/src/storage/state_machine.rs:638@47c4891`)
runs each batch in one transaction on the shared connection. With its own
connection and `BEGIN CONCURRENT`, it could commit at the same time as a
bypassed write (`store_bypassed`,
`event-sorcerer-sdk/src/storage/demux.rs:624@47c4891`) on another
connection. Two questions follow:

- A bypassed write and `apply()` that touch the same row would get a
  commit-time `WriteWriteConflict`. `apply()` must stay total: an
  `apply()` that errors would fail again on every retry. So either
  `apply()` retries on a conflict, or writes to bypass types never go
  through `apply()` (ADR 0020 already routes them only through the
  leader, but projection TTL chunks still change rows of those tables
  inside `apply()`).
- Every member must reach the same state from the same log. A conflict
  that one member sees and another does not must not change what
  `apply()` stores.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs` — `GroupDb`, `Handle`,
  the single shared connection, and the `View` that already has its own
  connection.
- `event-sorcerer-sdk/src/storage/projection.rs` — `upsert_row`, the
  single-statement guard.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — `apply()` and the
  async `store_bypassed` wrapper.
- `event-sorcerer-sdk/src/storage/demux.rs` — `store_bypassed`, which
  runs a bypassed write in its transaction.
- `event-sorcerer-sdk/tests/projection_write_bench.rs` — the benchmark.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` —
  decision 1 and its MVCC claim.
- `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md` —
  why bypass has a single writer.
- `turso-conformance/tests/claim_mvcc_granularity.rs` and
  `turso-conformance/tests/claim_conditional_upsert.rs` — what turso is
  pinned to do under MVCC.

## Next steps

1. The baseline in the resolved issue (three runs) shows that bypass
   does 15–31% more writes per second than required (about 2,230–2,340
   vs 1,700–1,960), with a lower p99 (9–10 ms vs 13–18 ms). Decide
   whether testing MVCC is worth turso's experimental status.
2. Prototype MVCC behind a switch: `PRAGMA journal_mode = mvcc`, one
   connection per consumer from `GroupDb::handle()`, and `BEGIN
   CONCURRENT` for bypassed writes. Run `just bench` against it and
   compare with the baseline.
3. Decide how `apply()` handles a `WriteWriteConflict`, as described
   above, before enabling MVCC for real.
4. Check what enabling MVCC means for existing dbs and checkpoints (the
   logical log sidecar), and for the checkpoint read view.
5. Record the decision in an ADR, and correct ADR 0010 decision 1 to
   match it.
