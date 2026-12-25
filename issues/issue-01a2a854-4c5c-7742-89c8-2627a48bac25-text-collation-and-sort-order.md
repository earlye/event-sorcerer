---
description: "Audit: Text sorted or compared under the wrong rules"
---

# Audit: Text sorted or compared under the wrong rules

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 5.3.3 and 5.3.4 (issues 22, 42 and 93). The default sort order differed from Postgres, an explicit `unicode` collation was ignored, adding `LIMIT` changed the order, and punctuation sorted differently after a fix that later regressed.

### The class of bug

Ordering or string comparison differs between the documentation, execution paths or settings.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The filter compares strings. I have not checked which order it uses; my guess is by code point. Topic names, ids and page cursors are also compared, in SQL and in Rust, and the two must agree.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`
- `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`

## Overlapping open issues

- `issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Document the ordering, and test mixed case, accents, punctuation, whitespace and characters outside the basic multilingual plane for filters and paging.
- Test that SQL ordering and Rust ordering agree on the same generated strings.

### Documentation

Add `docs/quality-assurance/text-collation-and-sort-order.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/text-collation-and-sort-order.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Text ordering and comparison use one documented collation on every path ([details](docs/quality-assurance/text-collation-and-sort-order.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
