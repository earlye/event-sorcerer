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
