---
description: "Audit: NULL and missing values handled wrongly"
---

# Audit: NULL and missing values handled wrongly

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 5.1.4, 5.1.5 and 5.2.10 (issues 12, 13 and 92). A predicate that evaluated to NULL raised an error, comparing integers with NULL raised an error, and some NULL arithmetic failed with an internal error.

### The class of bug

Three-valued logic, absent fields and explicit nulls are mixed up, which leads to errors or wrong matches.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The filter defines true, false and unknown, with `_is_null`, `_not`, `_nin` and array quantifiers. The edge cases are an explicit null against a missing field, and empty arrays under `_every` and the aggregates.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`
- `event-sorcerer-query-graphql/tests/query.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Write the truth table for every operator against null, missing, wrong type and empty array, and test each cell.
- Property-test that no pair of filter and entry causes a panic.

### Documentation

Add `docs/quality-assurance/null-and-missing-value-logic.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/null-and-missing-value-logic.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Comparisons with null or missing values follow one documented logic on every path ([details](docs/quality-assurance/null-and-missing-value-logic.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
