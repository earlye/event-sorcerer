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

Use turso's connection-level write rejection so that a write through
`Read` fails with an error instead of silently autocommitting. The
user's choice was either `PRAGMA query_only` or a read-only connection
on the same `Database`, whichever the fork (`earlye-forks/turso`,
through nqaf) provides. `query_only` turns out to be available already
at the current pin (see Blocked by).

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
- A test takes a `Read` and then a `Tx` on the same handle, and checks
  that the `Tx` can write. In other words, `query_only` never leaks
  from a `Read` into a later writer.
- `Read`'s doc comment describes the enforced behaviour rather than a
  convention.

## Blocked by

None. Can start immediately.

**Update 2026-11-25:** nqaf-secretary found, by reading the source
(nothing was built or run), that turso at the current pin `ff6103c3`
already honours `query_only` per connection. So no fork change or pin
bump is needed. The details are in `earlye/nqaf`
`issues/resolved/resolved-01a214ea-e6d4-7448-82a9-701af272e82c-turso-read-only-connection-guard.md`
(ticket `701af272e82c`, resolved with no fork change in `fa7e240`):

- `turso_core::Connection::set_query_only(bool)` is public
  (`turso@ff6103c:core/connection.rs:3925`). `PRAGMA query_only = 1` and `= 0` are
  equivalent.
- While it's on, INSERT, UPDATE, DELETE, DDL, VACUUM, REINDEX and
  writing pragmas fail when the statement is compiled, with "Cannot
  execute write statement in query_only mode"
  (`turso@ff6103c:core/translate/mod.rs:164-196`). Cached statements are prepared
  again, so they're refused too.
- It does no IO, so it works with `MemoryIO`.
- Upstream tests cover it (`turso@ff6103c:bindings/rust/tests/integration_tests.rs:1082`).
- Limits: any code holding the connection can turn it off again, so it
  guards against mistakes, not hostile callers. No VDBE-level check
  backs it up.

The `turso-conformance` claim in Acceptance is what turns this
source-reading into a verified dependency. If the claim goes red, this
issue is blocked again, on option 2 of the nqaf issue (a read-only
`Connection` on the same `Database`).

## Implementation note

`Read` and `Tx` share one `Conn` behind `Handle`'s mutex
(`turso_db.rs`, `Handle::read` / `Handle::begin`), so they never hold
the connection at the same time, and toggling `query_only` on it is
safe. Set it whenever the guard is acquired, in both directions:
`set_query_only(true)` in `Read::new` and `set_query_only(false)` in
`Tx::begin`. Then a `Read` that is dropped or panics without resetting
can't leave a later `Tx` read-only, and a `Tx` never inherits
read-only mode. `Savepoint` borrows its `Tx`, so it inherits the
writable state.

**Caveat: a write that doesn't start with `Tx::begin`.** The
single-turso-db-per-group session raised this from how the plan is
shaped. Nobody has verified it against the code. The plan turns
`query_only` off only in `Tx::begin`. So once any `Read` has turned it
on, every write on the connection that doesn't go through
`Tx::begin` is refused. Check each write path that bypasses it:

- the init transaction in `turso_db::open`;
- the `PRAGMA foreign_keys = ON` that `open` runs on every open (added
  when #24 was merged into PR #23);
- any rollback or cleanup that `Handle` runs while poisoning itself,
  or from `Tx::drop` / `Savepoint`.

If all of these run before the first `Read` can exist, or start with
`Tx::begin`, the plan holds as written. Otherwise, either turn
`query_only` off at the start of each one, or move the toggle into the
handle's lock and unlock: set the mode when the mutex is acquired, for
whichever guard is being handed out, rather than in the two
constructors.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs`: `Conn` (:325),
  `Handle` (:441), `Tx` (:506), `Savepoint` (:630), `Read` (:752).
