---
description: "Audit: Declared constraints not enforced on every write path"
---

# Audit: Declared constraints not enforced on every write path

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.4.1 to 3.4.4 and 5.3.1 to 5.3.2 (issues 8, 9, 29, 57, 64, 52 and 55). `NOT NULL` and `UNIQUE` were accepted and ignored, updates produced duplicate or NULL primary keys, and `CHARACTER(n)` accepted strings that were too long or too short. One length check ran only when a row matched.

### The class of bug

A rule is declared, or enforced on insert only, and another path (update, replay, restore, bulk or internal write) bypasses it.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Invariants include a unique `es-id`, the fixed settings of a topic or projection type, reserved `es.` topics, limits on names and sizes, and atomic bundles. Write paths include publish, bypassed writes, apply on followers, checkpoint install, and SDK `submit`, which by ADR 0009 does not check event kinds. Projection schemas are not yet built.

## Relevant files

- `docs/adr/0009-publish-checks-are-optional-middleware.md`
- `event-sorcerer-wire/src/validate.rs`
- `event-sorcerer-sdk/src/storage/state_machine.rs`

## Overlapping open issues

- `issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- List the invariants and write paths as a matrix and test each cell, including apply and checkpoint install.
- Add a whole-store invariant checker that property tests and Jepsen run at the end.

### Documentation

Add `docs/quality-assurance/declared-constraints-not-enforced.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/declared-constraints-not-enforced.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every declared invariant is enforced on every write path ([details](docs/quality-assurance/declared-constraints-not-enforced.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
