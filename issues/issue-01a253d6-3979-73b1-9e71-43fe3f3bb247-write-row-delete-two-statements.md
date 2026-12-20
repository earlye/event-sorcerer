# write_row's guarded delete takes two statements

## Context

PR #68 moved the projection ordering guard into SQL so that, if a
member ever has concurrent writers, a write and its guard cannot be
separated. `upsert_row` is one `INSERT … ON CONFLICT(id) DO UPDATE …
WHERE … RETURNING id` statement.

PR #70 (event-ttl-tombstones) added `write_row`. For a type whose
tombstone TTL is `0`, a delete removes the row outright instead of
writing a tombstone. On main, that path read `stored_source_index` in
Rust and then ran an unguarded `DELETE`. When main was merged into PR
#68 (`c782496`), the delete path changed to two statements in the
caller's transaction:

1. `DELETE FROM {table} WHERE id = ? AND source_index < ?`. The guard
   is part of the delete.
2. `SELECT 1 FROM {table} WHERE id = ?`. The return value is "no row
   with that id remains". A delete that loses the guard leaves the row,
   so it returns false. A delete of an id with no stored row returns
   true.

The write itself is guarded in one statement. Only the return value
comes from a second statement. Both run on the same connection, inside
the caller's transaction, so the read sees only the state that the
`apply()` transaction sees. The return value decides whether the write
is announced: `demux.rs` skips it, and `state_machine.rs` (a follower
storing a push) announces only on true.

A single `DELETE … RETURNING id` would remove the second statement. But
it returns no row for a delete of an id that has no stored row, so that
delete would return false and stop being announced. That changes the
behaviour that #70 chose.

## Relevant files

- `event-sorcerer-sdk/src/storage/projection.rs:417@840631dfed67` —
  `write_row`; the guarded `DELETE` is at line 362 and the `SELECT` at
  line 368.
- `event-sorcerer-sdk/src/storage/projection.rs:987@840631dfed67` —
  `a_type_without_tombstones_deletes_under_the_guard`, which covers the
  equal, older, newer and missing-id cases.
- `event-sorcerer-sdk/src/storage/demux.rs:728@840631dfed67` — the caller in
  `apply()` and bypassed writes.
- `event-sorcerer-sdk/src/storage/state_machine.rs:242@840631dfed67` — a
  follower storing a pushed write.
- `issues/resolved/resolved-01a25141-0d49-747a-9982-33a60b064935-turso-mvcc-not-enabled.md`
  — why the guard moved into SQL.
- `issues/issue-01a2538a-8271-7dee-b10a-69e71739a837-turso-mvcc-decision.md`
  — the MVCC decision, which is when concurrent writers would make this
  matter.

## Next steps

Decide between:

1. Keep two statements. This is correct as long as both run in one
   transaction, which they do today.
2. Switch to `DELETE … RETURNING id`, and decide whether a delete of an
   id with no stored row should still be announced. If it should, the
   caller needs another way to tell "nothing to delete" apart from
   "lost the guard".

This matters only once a member allows concurrent writers (the MVCC
decision issue). Until then, every write on a member takes turns on one
connection.
