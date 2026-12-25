---
description: "Audit: Valid input is rejected or causes an internal error"
---

# Audit: Valid input is rejected or causes an internal error

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 5.1 and 5.2. Large integer literals were refused (issue 14), arithmetic on NaN failed (issue 36),
modulo on a float raised an internal error (issue 51), `UPDATE` could not do arithmetic on a float column
(issue 60) and a decimal could not be compared with a float (issue 94).

### The class of bug

A request that the documentation or the standard allows fails, sometimes with an internal error or a panic.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Candidates are large integers and unusual numbers in filters, long or non-ASCII names and ids, empty bodies,
every documented content type and every duration form that `event-sorcerer-wire/src/duration.rs` accepts (it refuses years and months on purpose). I have not tried any of these.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`
- `event-sorcerer-wire/src`
- `docs/adr/0028-query-filter-grammar-is-a-graphql-subset.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test that every input which the grammar and wire format allow is accepted, including boundary values of each type.
- Fuzz requests and fail on any panic or internal error (HTTP 500).

### Documentation

Add `docs/quality-assurance/valid-input-rejected.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/valid-input-rejected.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Valid input is accepted and never causes an internal error ([details](docs/quality-assurance/valid-input-rejected.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
