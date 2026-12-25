---
description: "Audit: Results disappear when one input is empty"
---

# Audit: Results disappear when one input is empty

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.5.4 (issue 59). An outer join of a non-empty table to an empty one often returned no rows.

### The class of bug

Empty sets, first and last items and zero-length values take a wrong branch and drop unrelated data.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Candidates are reads of a topic with no events, a projection with only tombstones, an empty `_in` list, `_every` over an empty array, an empty bundle, a checkpoint of an empty group, and a read of an apprentice's empty window.

## Relevant files

- `event-sorcerer-sdk/src/read.rs`
- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-query-graphql/src/filter.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test each listed empty case, and a page boundary that falls exactly at the end of the data.
- Include empty inputs in the property test generators.

### Documentation

Add `docs/quality-assurance/empty-input-edge-cases-lose-rows.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/empty-input-edge-cases-lose-rows.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Empty collections are handled like any other size ([details](docs/quality-assurance/empty-input-edge-cases-lose-rows.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
