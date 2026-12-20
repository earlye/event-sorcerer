# Adopt eaux-sql-builder in place of the checked `Sql` string

## Context

Every storage consumer runs SQL through the transaction guard in
`event-sorcerer-sdk/src/storage/turso_db.rs`, as a `Sql` value: a
string that `Sql::new` has checked (`turso_db.rs:421@840631dfed67`). The
check looks only at the first keyword, so `"SELECT 1; COMMIT"` gets
past it. The doc comment at `turso_db.rs:406@840631dfed67` says that the
typed SQL builder closes that gap.

The typed builder is being built in `github.com/earlye/eaux` as the
crate `eaux-sql-builder`, not in this repository. The handoff for that
work, with the design decisions, is
`issues/resolved/resolved-01a0da47-70bd-7085-b2b9-1f2d1b0ec806-typed-sql-builder.md`.
Its acceptance test is the list of every SQL statement that this
repository issues:
`issues/attachments/01a0da47-1f2d1b0ec806-sql-inventory.md`.

This issue is the later phase: use that crate here.

## Scope

- Add an extension trait to `Conn` that hands out the turso builder, so
  that callers write `tx.delete()...execute()`. `Tx`, `Savepoint`,
  `Read` and `View` all dereference to `Conn`, so one trait on `Conn`
  reaches all four.
- Implement the crate's connection trait for `Conn` and `Prepared<'_>`.
- Convert the production statements in `event-sorcerer-sdk/src/storage/`
  from `Sql::new` to the builder. The statement list counts 106 of
  them, not counting transaction control and the one `PRAGMA`.
- Change `turso_db::open` so that it takes the init script and the
  layout probes as builder statements instead of strings
  (`turso_db.rs:171@840631dfed67`).

## Open questions

- Does `Sql` survive? The gap closes only when no production code can
  reach a connection with a string. Tests issue 41 statements of their
  own, some with literals that the production writers cannot produce
  (`event-sorcerer-sdk/src/storage/log.rs:518@840631dfed67`), so a raw
  string that exists only under `#[cfg(test)]` may be worth keeping.
- The pick of rows to evict is written to be "textually the one the
  conformance test measures" (`event-sorcerer-sdk/src/storage/event_store.rs`).
  The builder renders its own text, so `turso-conformance/` must be
  updated to measure what the builder renders.
- Two tests rebuild an older schema by editing the init script as text
  (`event-sorcerer-sdk/src/storage/log.rs`,
  `event-sorcerer-sdk/src/storage/event_store.rs`). With a
  list of builder statements, they filter or replace entries instead.

## Blocked by

- `eaux-sql-builder` being published from `github.com/earlye/eaux`, at
  a version that passes its acceptance test.

## Resolution of the open questions

- `Sql` survives only under `#[cfg(test)]`, together with `Conn::execute` and `Conn::prepare` that take it. In production, only two things reach the connection as raw strings: transaction control (`Conn::control`, which only `turso_db.rs` calls) and the one `PRAGMA foreign_keys = ON` in `connect`. Everything else is builder output. Tests keep `Sql` for literals that the builder cannot write, such as a corrupt row, a `DEFERRABLE INITIALLY DEFERRED` foreign key, and the `PRAGMA`.

- The conformance crate measures the text that the builder renders: the eviction pick, and the chain delete and count. The eviction claim has the same shape as the builder's pick for `event_store::chunk` and the same `DELETE` form as its statement for `metrics.health_projections`, and the chain claim cites the builder's chain-delete (E56) and chain-count (E54) cases in the eaux acceptance test. Neither text is pinned by that test: the conformance crate cannot import the builder's strings.

- The two tests that rebuilt an older schema from the init script as text now replace entries of the builder statement list, matched by rendered text.

- The builder lacks `DEFERRABLE INITIALLY DEFERRED`, which only a test needs. Connections now run `set_dqs_dml(false)`, because the builder quotes every name.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
