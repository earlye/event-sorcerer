# Typed SQL builder: a valid-by-typing `Statement` implementor

**Deferred until:** 2026-12-15. Not planned before mid-December 2026.

## Context

`issues/issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
puts every storage consumer behind an RAII transaction guard whose
`tx.execute(impl Statement)` takes a `Statement` trait, orthogonal to
how SQL is produced. It ships one implementor: a checked raw-SQL
newtype, fallibly constructed, that rejects transaction-control SQL
(`BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT`).

This issue is a second implementor: a typed SQL builder whose output is
valid by construction, e.g.

```rust
tx.delete(...).from(...).where(...).execute()?;
```

Proposed by the user during that issue's grill (Q3): enforce safety by
typing rather than by validating strings — no transaction-control
statement is expressible, and malformed statements don't compile.

**2026-10-02.** The checked raw-SQL `Sql` newtype checks only the
leading keyword, so a multi-statement string such as
`"SELECT 1; COMMIT"` gets past it. That gap is accepted in `01a0c5c3`
(its 2026-10-02 grill entry), and the typed builder closes it: a
builder statement is one statement by construction.

## Relationship

Out of scope for `01a0c5c3` by decision there: transaction lifetime is
the guard's job and the builder doesn't touch it, and converting the
~dozen fixed SQL strings in `event-sorcerer-sdk/src/storage/` is
unrelated to merging the two db files. The trait is the seam, so the
builder lands without changing the guard.

Possibly related: a turso port of `github.com/earlye/schemify`. The user
noted it could change `01a0c5c3`'s foreign-schema rule (as of
2026-10-02: every `es_` core table and no unknown `es_*` table, or an
empty schema; anything else → error), so the two may want designing
together.

## Blocked by

- `issues/issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  — the `Statement` trait and transaction guard this implements against.

## Grill Log

### 2026-12-08

- Q: For the first version, which statement types do you want the typed builder to support — DELETE with FROM and WHERE only, SELECT/INSERT/UPDATE/DELETE, or a broader set including CREATE TABLE/DROP TABLE/INSERT OR REPLACE — and should parameters be bound separately by the caller or owned by the builder? — A: We want this in its own sql-building crate at ./eaux-candidates/sql-builder; build out the entirety of Turso and Postgres supported SQL including DML and DDL, focus on DML first, and parameters are owned by the sql-building crate.
- Q: Given Conn::execute and Conn::prepare only accept impl Statement and call statement.sql() with no parameter access, how should parameters flow — keep Statement unchanged and expose separate params API, change Statement to carry params, or inline literals — and is it acceptable to evolve turso_db.rs? — A: Evolving turso_db.rs is acceptable; we want the builder to provide a .prepare(conn) that prepares the statement, returning an entity that in turn provides a .params() method.
- Q: The example shows tx.delete(...).from(...).where(...).execute()? — do you want builder methods on Tx/Handle, a standalone builder in the sql crate, or a hybrid via extension traits, and should it be generic over connection type? — A: Two layers: builder lives in sql crate and is invoked via extension traits on Tx. Dependency inversion so builder can implement .execute(): e.g., tx.delete() calls sql::delete(this), and the builder retains the implementation of the trait it exposes so later builder::execute() has `this` available.
- Q: How should identifiers (table and column names) be handled, and how should Turso and Postgres dialect differences be handled? — A: Identifiers are a newtype. The builder is dialect-aware from the start: a common builder type implements the common subset, a turso builder type extends it to the turso superset, and a postgres builder type does the same for postgres. The turso connection gives access to the turso builder, and the postgres connection gives access to the postgres builder.
- Q: Where does this issue's PR stop, and is the postgres builder in it? — A: `eaux-candidates/` is the user's conventional name for a crate that should eventually move to `github.com:earlye/eaux`. This phase is "enough to move all of event-sorcerer's uses, and prove we're ready to move to eaux". The next phase is "move to eaux, add postgres, and maybe mysql", so the postgres builder is not in this PR; only the common/turso split is.
