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

- `event-sorcerer-sdk/src/storage/turso_db.rs:4@812c758` — module doc:
  every `Handle` points at one connection behind one mutex.
- `event-sorcerer-sdk/src/storage/turso_db.rs:41@812c758` — "under MVCC
  (not enabled today)".
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` —
  decision 1, the MVCC claim, and the note that PR #63 added about it.
- `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md` —
  why bypass has a single writer.
- `issues/resolved/resolved-01a23f8a-5342-75fd-b32a-e6f15b063a29-per-type-consensus-bypass.md`
  — lists enabling MVCC as out of scope.

## Next steps

- Measure the throughput of a busy projection type with
  `consensus: required` and with `consensus: bypass`, before any MVCC
  work, so that later changes have a baseline.
- Decide whether to enable turso MVCC, or otherwise allow concurrent
  writers on a member, and what that would mean for `apply()` and for
  the ordering guard. The guard is a read in Rust followed by a write.
  The conformance claim says that concurrent writers would need it in
  one SQL statement (`turso-conformance/tests/claim_conditional_upsert.rs`).

## Grill Log

### 2026-12-07

- Q: What does this run deliver: a baseline benchmark only, the
  benchmark plus the single-statement ordering guard, the full MVCC
  change, or no code? — A: The benchmark plus the single-statement
  ordering guard (`upsert_row` moves to `INSERT … ON CONFLICT(id) DO
  UPDATE … WHERE`). Enabling MVCC and giving each consumer its own
  connection stay out of scope.
