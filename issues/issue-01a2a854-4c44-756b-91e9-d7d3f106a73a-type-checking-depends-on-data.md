---
description: "Audit: Invalid requests accepted, or rejected only when data is present"
---

# Audit: Invalid requests accepted, or rejected only when data is present

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.3.2, 5.1.1, 5.1.2, 5.1.6 and 5.1.7 (issues 47, 33, 6, 30 and 50). Comparisons between incompatible types were accepted on empty tables and failed once a row existed, boolean operators accepted and returned non-booleans, ordering by an unused column was allowed, and predicates that raised an error outside a transaction silently matched nothing inside one.

### The class of bug

Checks happen while data is evaluated instead of when the request is parsed, so behaviour depends on what is stored and where the query runs.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The filter rejects an invalid query with `QueryError` before any entry is seen, and reports type mismatches as warnings. Whether every operator checks the types of its arguments at parse time, and whether warnings reach the client on every path, is unverified.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`
- `api/src/query.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- For each operator, test that each wrong argument type is rejected when there is no data.
- Test that warnings and errors are the same over HTTP, WebSocket and live delivery.

### Documentation

Add `docs/quality-assurance/type-checking-depends-on-data.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/type-checking-depends-on-data.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Whether a request is valid does not depend on the stored data or the execution path ([details](docs/quality-assurance/type-checking-depends-on-data.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
