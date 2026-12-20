# Evict pass logs a spurious "transaction dropped uncommitted" warning

## Context

Running `just run` (the 3-node dev cluster) on 2026-12-14 printed this
line about once per second:

```
WARN event_sorcerer_sdk::storage::turso_db: transaction dropped uncommitted; rolling back consumer="state machine"
```

Cause, found by reading the code (not reproduced): `discard_stale_checkpoint`
opens a write transaction, reads the checkpoint staging state, finds that
nothing is stale, and returns `Ok(None)` without a commit or an explicit
`rollback()`. `Drop for Tx` then logs the warning and rolls the transaction
back. No error is swallowed. The path is a harmless no-op, but it is noisy,
and it takes the write lock on every pass.

The caller is `clean_up_evicted_copies`, run by the evict task on an
interval. I did not confirm that the dev cluster sets that interval to one
second.

## Relevant files

- `event-sorcerer-sdk/src/storage/state_machine.rs:232@840631dfed67` —
  `discard_stale_checkpoint` begins the transaction and returns early.
- `event-sorcerer-sdk/src/storage/turso_db.rs:966@840631dfed67` —
  `Drop for Tx`, which logs the warning.
- `event-sorcerer-sdk/src/node.rs:1295@840631dfed67` —
  `clean_up_evicted_copies`, the caller.
- `event-sorcerer-sdk/src/evict.rs:258@840631dfed67` — `run(interval)`,
  the evict task loop.

## Proposed fix

Read the residue through a read view (`self.db.read()`, as `read_events`
does). Open a write transaction only when staging is stale, and check
staleness again inside it, because the state can change between the read
and the begin.

A smaller change is `tx.rollback()?; return Ok(None);` before the early
return. That removes the warning but still takes the write lock on every
pass.

For hygiene, `install_snapshot` has an early `return Err(...)` that also
relies on `Drop`. Add `tx.rollback()` there. That path is rare.

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
