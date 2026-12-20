# State machine drops a transaction uncommitted

## Context

A single dev node started with `just run-single` writes this warning to its
log again and again:

```
transaction dropped uncommitted; rolling back consumer="state machine"
```

The `Drop` impl of the transaction type `Tx` in `turso_db.rs` writes it when
a transaction goes away without a commit. Some code path that opens a
transaction for the state machine therefore ends without committing. Nobody
has looked for the cause yet. This issue only records the observation.

It was seen on 2026-12-07 while trying out the admin-ui scaffold branch
(`earlye/90ebf2488c95/admin-ui-crate-scaffold`). That branch does not change
any node code, so the warning probably also appears on `main`, but nobody
has checked that.

## Root cause hypothesis

A quick code search, not yet confirmed by a run, points at
`discard_stale_checkpoint` in `state_machine.rs`. It opens a write
transaction only to read the checkpoint residue. When the staging area is
not stale, which is the normal case, it returns `Ok(None)` without
committing or calling `rollback()`, so the `Drop` impl logs the warning. The
evict loop calls it on every tick on every member, through
`clean_up_evicted_copies`, so an idle node logs it about once per tick.

If that holds, the warning is noise, because nothing was written. The noise
does hide the same warning on real failure paths, where a `?` drops a `Tx`
after a failed statement. The callers still log those errors.

Likely fix: call `tx.rollback()` on the not-stale branch, or use a read
transaction there.

The early return arrived with the evicted-copies cleanup in `250ae8b`
(2026-12-02), so the noise probably started then.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs:967-987@840631dfed67`: the `Drop`
  impl for `Tx`, which logs the warning and rolls back.
- `event-sorcerer-sdk/src/storage/mod.rs:92@840631dfed67`: where the handle gets
  the `"state machine"` label.
- `event-sorcerer-sdk/src/storage/state_machine.rs discard_stale_checkpoint()`: the suspected
  early return in `discard_stale_checkpoint`.
- `event-sorcerer-sdk/src/node.rs:1293@840631dfed67` and
  `event-sorcerer-sdk/src/evict.rs:267-273@840631dfed67`: the per-tick call path.
