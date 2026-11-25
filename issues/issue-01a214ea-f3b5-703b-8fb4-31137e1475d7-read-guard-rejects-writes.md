# Make the storage `Read` guard reject writes

## Context

PR #23 (single-turso-db-per-group, merged) gives each group one turso
db, with one shared connection behind a `Handle`
(`event-sorcerer-sdk/src/storage/turso_db.rs`). `Read`, `Tx` and
`Savepoint` all expose the same `Conn`, and the write helpers take
`&Conn`. So a write through `Read` compiles and runs in autocommit,
outside any transaction. The only thing that forbids it is `Read`'s
doc comment. No code does this today. The PR #23 description records
it as an open self-review suggestion.

Filed at the request of the single-turso-db-per-group session, on the
user's behalf.

## Chosen approach

The turso fork (`earlye-forks/turso`, through nqaf) will provide a way
for a connection to reject writes. It will be either `PRAGMA
query_only` support or a read-only connection on the same `Database`.
Once that lands and event-sorcerer's turso pin is bumped to include
it, `Read` uses it, so a write through `Read` fails with an error
instead of silently autocommitting.

## Considered alternative

PR #23's self-review suggested a compile-time `WriteConn` type that
only `Tx` and `Savepoint` hand out, with the write helpers taking
`&WriteConn`. That would catch the mistake at compile time with no
fork change. The user preferred the fork route.

## Acceptance

- A test shows that a write through `Read` is refused while reads
  through it still work.
- A `turso-conformance` claim pins the fork behaviour `Read` relies on
  (per `standards.md` and ADR 0003).
- `Read`'s doc comment describes the enforced behaviour rather than a
  convention.

## Blocked by

- `earlye/nqaf`
  `issues/issue-01a214ea-e6d4-7448-82a9-701af272e82c-turso-read-only-connection-guard.md`
  (ticket `701af272e82c`). It records two options:
  1. `PRAGMA query_only`, if turso at the current pin `ff6103c3`
     already honours it. In that case no fork change is needed, and
     neither is a pin bump. nqaf-secretary is checking this.
  2. A read-only `Connection` on the same `Database`, which needs a
     fork change.
- If option 2 is needed, a turso pin bump that includes the fork
  change.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs`: `Conn` (:325),
  `Handle` (:441), `Tx` (:506), `Savepoint` (:630), `Read` (:752).
