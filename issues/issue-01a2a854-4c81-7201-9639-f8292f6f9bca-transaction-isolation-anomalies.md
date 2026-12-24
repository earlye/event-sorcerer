---
description: "Audit: Partial or interleaved effects of writes are observable"
---

# Audit: Partial or interleaved effects of writes are observable

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.8.7, 3.8.8 and 3.8.14 (issues 38, 73 and 106). Histories showed G0, G1b (intermediate read), G1c, G-Single, G2 and read skew, in modes that claimed snapshot isolation or serializability.

### The class of bug

A reader observes part of another write, or two writes appear in orders that cannot both be true.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The guarantees here are about atomic bundles and per-topic log order, not general transactions. A reader might still see part of an atomic bundle across topics or projection types, a subscriber receives parts in separate deliveries, and paged reads span several database reads. Bypassed writes give no agreement between members.

## Relevant files

- `docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`
- `event-sorcerer-sdk/src/read.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Publish atomic bundles across several topics and types while readers and subscribers check that they never see one part without the rest, or document where they can.
- Check a multi-key workload with Elle against the model that event-sorcerer claims.

### Documentation

Add `docs/quality-assurance/transaction-isolation-anomalies.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/transaction-isolation-anomalies.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Readers see each atomic write entirely or not at all, in one consistent order ([details](docs/quality-assurance/transaction-isolation-anomalies.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
