# eaux-sql-builder: a typed SQL builder whose statements are valid by construction

**This file is a handoff.** It was written in `github.com/earlye/event-sorcerer`
and is meant to be copied to `github.com/earlye/eaux` as
`issues/issue-01a0da47-70bd-7085-b2b9-1f2d1b0ec806-eaux-sql-builder.md`,
together with its statement list,
`issues/attachments/01a0da47-1f2d1b0ec806-sql-inventory.md`. The work
happens in eaux. Nothing in event-sorcerer changes in this phase.

Every citation of the form `path:line` in this file and in the
statement list refers to the event-sorcerer repository at the pre-flatten
revision of the code, not to eaux.

## Context

event-sorcerer keeps each group's state in a turso db. Every storage
consumer reaches it through a transaction guard in
`event-sorcerer-sdk/src/storage/turso_db.rs`. The guard runs only values
that implement its `Statement` trait (`turso_db.rs:396@840631dfed67`), and
the one implementor today is `Sql`, a checked string
(`turso_db.rs:411@840631dfed67`). `Sql::new` refuses a string whose first
keyword is `BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT` or
`RELEASE`, because a stray `COMMIT` would end another consumer's
transaction on the shared connection.

That check looks only at the first keyword. `"SELECT 1; COMMIT"` gets
past it, and the doc comment at `turso_db.rs:406@840631dfed67` says that
"the typed SQL builder is what closes that".

The builder is the second way to make a statement. It enforces safety
by typing instead of by inspecting strings:

- No transaction-control statement can be expressed.
- A builder statement is one statement by construction.
- A malformed statement does not compile.

The user's original example of the calling style:

```rust
tx.delete(...).from(...).where(...).execute()?;
```

The builder was first planned as a crate inside event-sorcerer, under
`eaux-candidates/`. On 2026-12-09 the user decided to build it in eaux
directly, because event-sorcerer does not adopt it in this phase, so
incubating it there would add a workspace member and a later move for
no benefit. The user controls both repositories and is not concerned
about the API needing changes when event-sorcerer adopts it.

## Phases

1. **This issue: build `eaux-sql-builder` in eaux.** It covers the SQL
   that turso accepts, to the extent that event-sorcerer uses it. "Done"
   is defined under [Acceptance](#acceptance).
2. **Later, in eaux:** add a postgres builder, and maybe a mysql one.
3. **Later, in event-sorcerer:** replace `Sql` with the eaux builder.
   event-sorcerer tracks this as
   `issue-01a25ca1-0b80-7761-8147-80ab53c9c748-adopt-eaux-sql-builder.md`.

## Decisions

These were decided by the user in the grill of 2026-12-08 and
2026-12-09. The grill log at the end has the questions.

<a name="decision-crate"></a>
**The crate.** Its package name is `eaux-sql-builder`. eaux's README
sets the layout `{language}/{topic}/{library}`, so the proposed
directory is `rust/sql/sql-builder/`. The topic `sql` and the directory
name are a proposal, not a decision of the user; the package name is
the user's.

<a name="decision-scope"></a>
**Scope.** The full grammar of turso and of postgres is the long-term
goal, both DML and DDL. DML comes first. This phase stops at "enough to
express every statement that event-sorcerer issues in production".

<a name="decision-params"></a>
**The builder owns parameters.** A caller passes values into the builder
where they are used. The builder decides the placeholders and keeps the
values. Today's style, in which the caller writes `?` into a string and
then calls `bind_at` with matching positions, goes away.

<a name="decision-prepare"></a>
**`.prepare(conn)` and `.params()`.** A finished builder statement has a
`.prepare(conn)` method that prepares it on a connection. It returns a
value that in turn has a `.params()` method for the statement's
parameters.

<a name="decision-two-layers"></a>
**Two layers, with the dependency inverted.** The builder lives in this
crate. A host such as event-sorcerer adds an extension trait to its own
connection type, so that the caller writes `tx.delete()`. That method
calls the crate's entry point and passes the connection in, as
`sql::delete(self)`. The builder keeps the connection, behind a trait
that this crate defines and the host implements, so that a later
`.execute()` on the builder has the connection available. This crate
never depends on the host or on a database driver.

<a name="decision-identifiers"></a>
**Identifiers are a newtype.** A table, column or index name is a value
of an identifier type, not a bare `&str`.

<a name="decision-dialects"></a>
**Dialects are separate builder types from the start.** A common builder
type implements the SQL that every supported database accepts. A turso
builder type extends it to everything turso accepts. A postgres builder
type will do the same for postgres in phase 2. The connection decides
which builder a caller gets: a turso connection hands out the turso
builder, and a postgres connection hands out the postgres builder. This
phase builds the common type and the turso type, and leaves the seam for
postgres.

## Acceptance

<a name="acceptance"></a>
The statement list
(`issues/attachments/01a0da47-1f2d1b0ec806-sql-inventory.md`) holds
every SQL statement that event-sorcerer issues, with the SQL features
that each one needs. It counts 116 production statements. Nine of them
are transaction control and one is a `PRAGMA`; the builder must not
express those ten. The other 106 are the acceptance test:

1. Each of the 106 can be written with the builder. A test in this
   crate builds each one.
2. Each built statement prepares against an in-memory turso db that
   holds event-sorcerer's schema. The schema is itself part of the
   list (the 19 DDL statements), so the test creates it with the
   builder.
3. Each built statement carries the parameters that the original binds,
   in number and in type.
4. No API of the crate yields `BEGIN`, `COMMIT`, `ROLLBACK`, `END`,
   `SAVEPOINT`, `RELEASE`, or two statements in one.
5. A test double for the host's connection, with the same shape as
   event-sorcerer's `Conn` and `Prepared<'_>` (`turso_db.rs:534@840631dfed67`
   and `turso_db.rs:577@840631dfed67`), implements the crate's connection
   trait, and the `tx.delete()...execute()` calling style compiles and
   runs through it. `Prepared<'c>` borrows the connection so that a
   prepared statement cannot outlive the guard that holds the mutex;
   the crate's traits must allow that borrow.

Section 11 of the statement list is the checklist of grammar features.
Section 12 lists the statements that are hardest for a typed builder.

## Tasks

- [ ] Check that the name `eaux-sql-builder` is free on crates.io.
- [ ] Create the crate, following `rust/ipc/app-agent`: its own
      `Cargo.toml` (edition 2024, `rust-version = "1.89"`,
      `license = "MIT"`, version `0.0.1-alpha.1`, an explicit `include`
      list), its own `Cargo.lock`, `README.md`, `LICENSE.MIT` and
      `Makefile` with the same targets. eaux has no Cargo workspace.
- [ ] Add two jobs for the crate to `.github/workflows/rust.yml`: the
      matrix of ubuntu, macos and windows (fmt, clippy with
      `-D warnings`, test, doc, and `cargo package` on ubuntu), and the
      minimum-version check on 1.89. The workflow lists jobs per crate,
      so a new crate is not covered until its jobs are added.
- [ ] Match the style of `app-agent`: consuming builder methods
      (`fn x(mut self, ...) -> Self`), `impl Into<_>` parameters, a
      hand-written `#[non_exhaustive]` error enum with no `thiserror`,
      private modules with a flat `pub use`, and a short `//!` summary
      in `lib.rs` that points to the README.
- [ ] Settle the open questions below, and record as an ADR under
      `rust/sql/sql-builder/docs/adr/` each answer that is hard to
      reverse.
- [ ] Build the DML: `SELECT`, `INSERT`, `UPDATE`, `DELETE`, for the
      common type and the turso type.
- [ ] Build the DDL that event-sorcerer uses: `CREATE TABLE`,
      `CREATE INDEX`, `DROP TABLE`.
- [ ] Write the acceptance tests.
- [ ] Do not publish to crates.io without the user's approval. eaux's
      `rust/README.md` has the rules for publishing.

## Open questions

The grill did not reach these. Each has a recommendation from the
session that wrote this handoff. None is a decision of the user.

<a name="q-compile-time-depth"></a>
**1. How much does the compiler check?** "A malformed statement does not
compile" can mean two things. (a) The order and presence of clauses:
`delete()` must be followed by `from(...)`, and `where_(...)` cannot
come twice. (b) Also the schema: a column that does not belong to the
table in `from(...)` does not compile. *Recommendation:* (a) in this
phase. event-sorcerer's projection tables have names that are chosen at
run time (`projection.rs`), so (b) cannot cover them, and
(b) can be added later as a layer over (a).

<a name="q-runtime-shape"></a>
**2. Statements whose shape is decided at run time.** Several statements
add a `WHERE` term, a `LIMIT` or a trailing condition only when an
`Option` is set (`event_store.rs`, `log.rs`,
`projection.rs`). A builder that encodes every clause in
its type cannot branch like that without boxing. *Recommendation:*
encode the order of clauses in the type, and make conditions ordinary
values that can be combined at run time, with a helper for "add this
term if the option is set".

<a name="q-fragments"></a>
**3. Sharing a fragment between statements.** The same subselect is used
by a `SELECT` and by a `DELETE`, and the same recursive CTE goes in
front of both (`event_store.rs`,
`event_store.rs`). *Recommendation:* expressions,
subselects and CTEs are values that can be cloned into more than one
statement, each carrying its own parameters.

<a name="q-identifier-rules"></a>
**4. The identifier type's rules.**
- *Construction.* *Recommendation:* a fallible constructor for names
  that arrive at run time, and a `const` constructor for literals that
  fails at compile time on a bad name.
- *What is a bad name.* event-sorcerer's rule today is only "wrap in
  double quotes and double each embedded double quote"
  (`event-sorcerer-wire/src/topic.rs:258@840631dfed67`). It has no length
  limit and no check for keywords. *Recommendation:* refuse the empty
  name and a name with a NUL byte, and accept everything else, because
  quoting makes it safe.
- *Dots.* A projection table is named like
  `"metrics.health_projections"`. That is one identifier that contains
  a dot, not a schema and a table. The identifier type must not split
  on dots. A name qualified by a schema, which postgres needs, is a
  different type.
- *Rendering.* *Recommendation:* always render an identifier quoted.
  This changes the text of statements that are written unquoted today.
  See question 9 for the one place where the text matters.

<a name="q-value-type"></a>
**5. The value type for parameters.** The crate cannot use
`turso_core::Value` and stay neutral between databases.
*Recommendation:* its own enum with null, integer (`i64`), real, text
and blob, with `From` for the plain Rust types and for `Option<T>`.
The host converts it to its driver's type. The conversion must move a
blob and not copy it: event-sorcerer has a test that a bound blob keeps
its allocation (`event_store.rs:2461@840631dfed67`). A boolean is bound as
integer 0 or 1 today (`event_store.rs`).

<a name="q-placeholders"></a>
**6. Placeholders.** Today's statements use `?` in some places and
numbered `?1` in others, reuse one number for one value
(`event_store.rs`), and in some shapes leave out the highest
numbers (`event_store.rs`). *Recommendation:* the builder
always renders numbered placeholders and assigns the numbers itself. A
caller who wants one value in two places makes one parameter and uses
it twice. Two cases have a placeholder with no column to give it a
type: `SELECT ?1` as the seed of a CTE (`event_store.rs`)
and `INSERT ... SELECT ?, id, ?` (`event_store.rs`).

<a name="q-inline-literals"></a>
**7. Values written into the SQL text.** Some statements write an
integer into the text instead of binding it. One does so on purpose
(`event_store.rs`; see question 9). Others compare with a
fixed literal, such as `type = 'table'` and `as_projection = 0`.
*Recommendation:* the builder can render an integer literal and a text
literal, with the text escaped by the builder. A value from a caller is
a parameter unless the caller asks for a literal by name.

<a name="q-scripts"></a>
**8. Several statements run together.** event-sorcerer's init script is
16 statements in one string (`event-sorcerer-sdk/src/storage/mod.rs`),
and `turso_db::open` takes it as `init_sql: &str`
(`turso_db.rs:171@840631dfed67`). A builder statement is one statement.
*Recommendation:* the host runs an ordered list of builder statements,
one at a time, in its own transaction. This crate needs no "script"
type. Two event-sorcerer tests edit the init script as text to rebuild
an older schema (`log.rs`, `event_store.rs`);
with a list they would filter or replace entries. That is work for
phase 3, but the list of statements must be something a test can
inspect.

<a name="q-text-identity"></a>
**9. Statements whose exact text matters.** The pick of rows to evict is
written so that it is "textually the one the conformance test measures"
(`event_store.rs`). The conformance crate,
`turso-conformance/`, is outside event-sorcerer's workspace, talks to
turso directly with raw strings, and holds 100 statements of its own.
*Recommendation:* the conformance crate is not part of this crate's
acceptance test. Rendering is deterministic and documented, so that
phase 3 can update the conformance crate's text to what the builder
renders.

<a name="q-rows"></a>
**10. Reading rows.** 39 production statements read rows through a
callback and get columns by position. One of them is a write: the
upsert ends in `RETURNING id`, and whether a row comes back is its
result (`projection.rs`). *Recommendation:* in this phase
the builder decides only whether a statement returns rows. A statement
that returns rows offers a way to run it with a row callback, and the
row type is the host's. Decoding a row into typed values from the
select list is later work.

<a name="q-prepare-only"></a>
**11. Statements that are prepared and never run.** Five
`SELECT ... LIMIT 0` probes exist so that `prepare` fails on a db with
an older layout (`turso_db.rs`). `.prepare(conn)` alone
covers them; the builder must not require a statement to be run.

<a name="q-common-vs-turso"></a>
**12. What is common and what is turso only.** *Recommendation,* from
the forms in the statement list: `INSERT OR REPLACE` and reads of
`sqlite_schema` are turso only. `ON CONFLICT ... DO NOTHING`,
`ON CONFLICT ... DO UPDATE ... WHERE`, `RETURNING`, `WITH RECURSIVE` and
a subselect with `ORDER BY` and `LIMIT` are accepted by both turso and
postgres, so they are common. Check each against postgres when phase 2
starts, because a wrong placement only shows when a second dialect
exists.

<a name="q-turso-dev-dependency"></a>
**13. Running the tests against turso.** event-sorcerer depends on
`turso_core` from a git fork with no pinned revision in its manifest
(`event-sorcerer-sdk/Cargo.toml:14@840631dfed67`); `Cargo.lock` holds the
revision. *Recommendation:* this crate takes turso as a dev-dependency
only, at the same fork, and never as a dependency. Check that
`cargo package` accepts a git dev-dependency before relying on it, since
eaux's CI runs `cargo package`.

## Out of scope

- A postgres builder and a mysql builder (phase 2).
- Any change to event-sorcerer (phase 3).
- Transaction lifetime. The host's guard owns `BEGIN`, `COMMIT`,
  `ROLLBACK` and savepoints. The builder does not express them.
- `PRAGMA`. event-sorcerer issues one, on the raw connection before its
  first transaction (`turso_db.rs`).
- The SQL in event-sorcerer's tests (41 statements) and in
  `turso-conformance/` (100 statements). Sections 9 and 11 of the
  statement list mark the grammar that only they use.
- A port of `github.com/earlye/schemify` to turso. The original issue
  noted it as possibly related, because it could change the rule by
  which event-sorcerer accepts a db's schema.

## Relevant files

In event-sorcerer, at `d363bf9`:

- `event-sorcerer-sdk/src/storage/turso_db.rs`: `Statement`, `Sql`,
  `Conn`, `Prepared`, and the guards `Tx`, `Savepoint`, `Read` and
  `View`. All four guards dereference to `Conn`, so one extension trait
  on `Conn` reaches all of them.
- `event-sorcerer-sdk/src/storage/event_store.rs`: 56 of the `Sql::new`
  call sites, and the hardest statements.
- `event-sorcerer-sdk/src/storage/projection.rs`: tables with names
  chosen at run time, and the upsert with `RETURNING`.
- `event-sorcerer-sdk/src/storage/log.rs`,
  `event-sorcerer-sdk/src/storage/state_machine.rs`,
  `event-sorcerer-sdk/src/storage/mod.rs`: the rest of the statements
  and the init script.
- `event-sorcerer-wire/src/topic.rs`: `quote_identifier` and
  `ProjectionTable`.
- `issues/attachments/01a0da47-1f2d1b0ec806-sql-inventory.md`: the
  statement list.

In eaux, at `de9d9ec`:

- `README.md`: the layout rule `{language}/{topic}/{library}`.
- `rust/README.md`: the rules for versions and for publishing.
- `rust/ipc/app-agent/`: the only Rust crate, and the model for a new
  one.
- `.github/workflows/rust.yml`: the jobs to copy.

## Grill Log

### 2026-12-08

- Q: Which statement types does the first version support, and who
  owns parameters? — A: Its own SQL-building crate; the whole of the
  SQL that turso and postgres support, DML and DDL, with DML first; the
  crate owns parameters.
- Q: `Conn::execute` and `Conn::prepare` take only a `Statement` and
  give no access to parameters. How do parameters flow, and may
  `turso_db.rs` change? — A: `turso_db.rs` may change. The builder
  provides `.prepare(conn)`, which returns a value that provides
  `.params()`.
- Q: Are the builder methods on the transaction guard, in a standalone
  crate, or both? — A: Two layers. The builder lives in the SQL crate
  and is invoked through extension traits on `Tx`. The dependency is
  inverted so that the builder can implement `.execute()`:
  `tx.delete()` calls `sql::delete(self)`, and the builder keeps the
  implementation of the trait that it exposes, so that `self` is
  available when `.execute()` is called later.
- Q: How are identifiers and dialects handled? — A: Identifiers are a
  newtype. Dialects are handled from the start: a common builder type
  for the common subset, a turso builder type that extends it, a
  postgres builder type, and each connection gives access to its own
  builder.

### 2026-12-09

- Q: Where does this issue's work stop, and is the postgres builder in
  it? — A: `eaux-candidates/` is the user's name for a crate that
  should move to `github.com:earlye/eaux`. This phase is "enough to
  move all of event-sorcerer's uses, and prove we're ready to move to
  eaux". The next phase is "move to eaux, add postgres, and maybe
  mysql". A later phase is "adopt the eaux implementation in
  event-sorcerer", so event-sorcerer does not change now.
- Q: Should the crate be built in eaux now instead of in
  `eaux-candidates/`? — A: Yes. The user is not concerned that the API
  may need changes at adoption, because the user controls both
  repositories. This issue becomes a handoff document that can be moved
  to eaux and that follows eaux's conventions.
- Q: What is the crate's name? — A: `eaux-sql-builder`.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
