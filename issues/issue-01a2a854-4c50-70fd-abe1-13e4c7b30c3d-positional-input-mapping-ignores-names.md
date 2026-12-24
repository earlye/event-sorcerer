---
description: "Audit: Values bound to fields by position although names were given"
---

# Audit: Values bound to fields by position although names were given

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.7.4 (issue 16). `INSERT INTO t (b, a)` ignored the column list and used the order in which the table was created, so values went into the wrong columns, rows became unreadable, and reads depended on the predicate.

### The class of bug

Data is bound by position, so reordered input is stored under the wrong names or types.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Headers, JSON bodies and WebSocket fields are named. Places where order could matter are positional SQL parameters and result columns (`event-sorcerer-client-durable/src/store.rs` reads rows by index), the binary raft RPC (ADR 0015), and MIME parts matched to other data by position. No instance is known.

## Relevant files

- `event-sorcerer-client-durable/src/store.rs`
- `event-sorcerer-sdk/src/storage`
- `docs/adr/0015-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test that permuting headers, JSON keys and parts, where order carries no meaning, leaves stored results unchanged.
- Test each SQL row decoder with a distinct value in every column.
- Use the typed SQL builder for column binding where possible.

### Documentation

Add `docs/quality-assurance/positional-input-mapping-ignores-names.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/positional-input-mapping-ignores-names.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Fields are bound by name, and reordering named input never changes its meaning ([details](docs/quality-assurance/positional-input-mapping-ignores-names.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
