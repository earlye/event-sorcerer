---
description: "Audit: Advertised compatibility that was missing or broken"
---

# Audit: Advertised compatibility that was missing or broken

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.2 and 3.2.1 to 3.2.2. The documentation claimed that anything speaking the Postgres protocol would connect unchanged. Features were missing, for example aggregates inside `CASE` (issue 20) and the `^` operator (issue 28), and others were badly broken.

### The class of bug

A product says that it is compatible with a standard or supports a feature, and it does not.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

event-sorcerer claims a GraphQL subset (ADR 0028), a multiplexed WebSocket API (ADR 0012) and MIME bundles. `README.md` says that the query language is not wired into the endpoints. That statement is stale: `api/src/main.rs` passes `default_query_language()` to the router, and the `query-graphql` feature behind it is on by default. Fix the README as part of this audit.

## Relevant files

- `docs/adr/0028-query-filter-grammar-is-a-graphql-subset.md`
- `event-sorcerer-query-graphql/tests/query.rs`
- `README.md`

## Overlapping open issues

- `issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`
- `issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- For each grammar element in ADR 0028, add a test that it works, and for common GraphQL features outside the subset, a test that they are rejected with a clear error.
- Check that features which `README.md` describes as present have a test.

### Documentation

Add `docs/quality-assurance/advertised-compatibility-not-supported.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/advertised-compatibility-not-supported.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Advertised compatibility and features are implemented, or rejected with a clear error ([details](docs/quality-assurance/advertised-compatibility-not-supported.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
