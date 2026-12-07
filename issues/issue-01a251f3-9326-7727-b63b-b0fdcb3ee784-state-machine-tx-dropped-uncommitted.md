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

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs:740-760@7cbc204`: the `Drop`
  impl for `Tx`, which logs the warning and rolls back.
