# Turso MVCC is not enabled, so writers on a member take turns

## Context

MVCC is not switched on in turso today. Every read and write on a
member takes turns on one database connection behind one
`tokio::sync::Mutex`. That includes `apply()`, the checkpoint read
view, `/ws/v1` page reads and, since PR #63, bypassed projection
writes on the leader.

ADR 0010 decision 1 promised that "turso's row-granular MVCC means
that concurrent bypassed writes to different entities of one type do
not contend." That promise depends on MVCC being enabled.

PR #63 (per-type `consensus: bypass`) chose a design that does not
need MVCC: the leader is the only writer of bypassed rows, and it
pushes them to followers
(`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`).
So bypass works without MVCC. But a bypassed write saves only the
consensus round trip and the log fsync. It still queues behind every
other read and write on the leader's single connection, so its
throughput may be no better than that of a consensus write.

A side agent raised this during PR #63, and the user asked to track it.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs:4@840631dfed67` — module doc:
  every `Handle` points at one connection behind one mutex.
- `event-sorcerer-sdk/src/storage/turso_db.rs:54@840631dfed67` — "under MVCC
  (not enabled today)".
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` —
  decision 1, the MVCC claim, and the note that PR #63 added about it.
- `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md` —
  why bypass has a single writer.
- `issues/resolved/resolved-01a23f8a-5342-75fd-b32a-e6f15b063a29-per-type-consensus-bypass.md`
  — lists enabling MVCC as out of scope.

## Findings (grill, 2026-12-07)

- The pinned turso (`turso_core` 0.8.0, fork commit `ff6103c`) has
  MVCC: `PRAGMA journal_mode = mvcc` per connection, and `BEGIN
  CONCURRENT` requires it. Turso still calls it experimental (its
  COMPAT.md: all statements on one connection share one MVCC
  transaction).
- Enabling MVCC alone would not remove the queueing:
  `GroupDb::handle()` gives every consumer a clone of the same
  `Arc<Mutex<Conn>>`. Each consumer would also need its own
  connection.
- No benchmark harness exists in the repo.

## Plan (this issue)

1. **Single-statement ordering guard.** `upsert_row`
   (`event-sorcerer-sdk/src/storage/projection.rs`) becomes one
   `INSERT … ON CONFLICT(id) DO UPDATE SET <all five non-key columns>
   WHERE excluded.source_index > {table}.source_index RETURNING …`.
   The rule is unchanged (equal or older writes are no-ops). The
   returned bool is "a `RETURNING` row came back". `put_row` stays
   unguarded. Update the `upsert_row` doc comment, which explains the
   old read-then-write. Add a conformance test in
   `turso-conformance/tests/claim_conditional_upsert.rs` pinning that
   a skipped `DO UPDATE … WHERE` returns no `RETURNING` row. The
   existing guard tests in `projection.rs`, `demux.rs` and
   `state_machine.rs` should pass unchanged.
2. **Baseline benchmark.** An `#[ignore]`d test in `event-sorcerer-sdk`
   plus a `just bench` recipe. It starts an in-process three-member
   cluster, drives one projection type with N concurrent writers for a
   fixed time under `consensus: required` and then `consensus: bypass`,
   and prints writes per second with p50/p99 latency.
3. **Record the baseline.** Run `just bench` once locally. Tests
   normally run only in CI, but this benchmark is ignored there, so
   someone has to run it by hand to get the first numbers. Put the
   numbers in this issue's resolution and the PR body.
4. **File a follow-up issue** for the MVCC decision: enabling
   `journal_mode = mvcc`, one connection per consumer, turso's
   experimental caveats, and what that means for `apply()`. It points
   at this benchmark as the baseline.

## Resolution (2026-12-07)

- `upsert_row` is one `INSERT … ON CONFLICT(id) DO UPDATE … WHERE …
  RETURNING id` statement. A new conformance test pins `RETURNING`
  under the guard.
- `just bench` runs `event-sorcerer-sdk/tests/projection_write_bench.rs`.
  It declares two types (`bench_required`, `bench_bypass`), because a
  type's `consensus` cannot change after `topic.created`. Writers call
  `node.submit()` on the leader in-process, so the client HTTP hop is
  not measured. A bypassed write counts as done once the leader stores
  it; pushes to followers are not in its latency.
- The MVCC decision moved to
  `issues/issue-01a2538a-8271-7dee-b10a-69e71739a837-turso-mvcc-decision.md`.

Baseline, Apple M4 Max (16 cores), 3 members, 16 writers, 10 s per
mode, release build:

| run | mode     | writes | writes/s | p50 ms | p99 ms | failed |
|-----|----------|--------|----------|--------|--------|--------|
| 1   | required | 19,269 | 1,925    | 8.0    | 13.8   | 0      |
| 1   | bypass   | 23,463 | 2,344    | 6.7    | 9.0    | 0      |
| 2   | required | 17,020 | 1,701    | 8.8    | 17.9   | 0      |
| 2   | bypass   | 22,344 | 2,233    | 7.1    | 10.3   | 0      |
| 3   | required | 19,602 | 1,959    | 7.9    | 13.1   | 0      |
| 3   | bypass   | 22,609 | 2,259    | 6.9    | 10.0   | 0      |

Bypass gets 15–31% more writes per second than required, and its p99
latency is lower in every run. Runs 2 and 3 installed a warn-level log
subscriber. Neither printed the leader's warning for dropped pushes to
followers (`MAX_PUSHES_IN_FLIGHT`); the only warnings were openraft
election messages at startup. Run 1 had no subscriber.

## Grill Log

### 2026-12-07

- Q: What does this run deliver: a baseline benchmark only, the
  benchmark plus the single-statement ordering guard, the full MVCC
  change, or no code? — A: The benchmark plus the single-statement
  ordering guard (`upsert_row` moves to `INSERT … ON CONFLICT(id) DO
  UPDATE … WHERE`). Enabling MVCC and giving each consumer its own
  connection stay out of scope.
- Q: How does the single-statement guard report whether it wrote,
  and what is its rule? — A: The rule stays "write only when the
  incoming `source_index` is strictly greater" (equal indexes occur
  on replay, racing projector replicas and TTL tombstones). The bool
  comes from `RETURNING`, run through `run_with_row_callback`, because
  the wrapper does not expose `changes()`. `SET` covers all five
  non-key columns, including clearing `deleted_by`. `put_row` stays
  unguarded. A new conformance test pins that a skipped `DO UPDATE …
  WHERE` returns no `RETURNING` row; no turso test covers that today.
- Q: What shape does the benchmark take? — A: An `#[ignore]`d test in
  `event-sorcerer-sdk`, run by a `just bench` recipe. It starts an
  in-process three-member cluster, drives one projection type with N
  concurrent writers for a fixed time under `consensus: required` and
  then `consensus: bypass`, and prints writes per second with p50/p99
  latency. Three members, because one member has no network hop and
  would hide most of what bypass saves.
- Q: Who runs the benchmark to record the first numbers? — A: Run
  `just bench` once locally, and record the numbers in the resolved
  issue and the PR body.

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
