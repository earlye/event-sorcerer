---
description: "Audit: Filters return rows that do not match, or miss rows that do"
---

# Audit: Filters return rows that do not match, or miss rows that do

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.3.2 to 3.3.4 (issues 47, 18 and 35). `WHERE 4 = 5` returned the row with primary key 5 because `something = x` became a primary-key lookup of `x`. Inside a transaction, filters with arithmetic matched nothing, `WHERE a = 1` returned the row with 2, and `WHERE TRUE` returned nothing.

### The class of bug

A shortcut, index path or second execution path evaluates the filter differently from its meaning.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The query filter is evaluated on JSON entries in `event-sorcerer-query-graphql`. Endpoints and subscriptions may narrow by id, topic or position before the filter runs, and HTTP and WebSocket may take different paths. I have not checked which paths each one takes.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`
- `api/src/query.rs`
- `api/tests/query.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test that each read path (HTTP history, projection reads, subscription catch-up and live delivery) returns exactly what a reference evaluator selects from the full data set.
- Include filters on id fields combined with other conditions, and filters that are always false.

### Documentation

Add `docs/quality-assurance/predicate-evaluation-returns-wrong-rows.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/predicate-evaluation-returns-wrong-rows.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every filtered read returns exactly the entries that the filter matches, on every path ([details](docs/quality-assurance/predicate-evaluation-returns-wrong-rows.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
