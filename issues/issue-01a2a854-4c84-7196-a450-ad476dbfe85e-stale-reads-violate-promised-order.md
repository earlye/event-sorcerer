---
description: "Audit: Reads miss writes that completed before them"
---

# Audit: Reads miss writes that completed before them

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.8.15 (issue 109). A mode that was meant to be strictly serializable occasionally let a transaction miss a write that another, already completed transaction had read, about once in 300,000 transactions.

### The class of bug

A read ignores a completed write although the system promises real-time order.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

ADR 0030 promises no linearizability: reads are local and may be stale. It does promise that a read never shows data that is later lost, and that one client's reads from one member do not go backward. The Jepsen test already checks both promises (`jepsen/README.md`, "What it claims about reads during faults"). The gaps are long runs, what a client sees after it moves to another member, the `es-read-mode` values other than `local`, membership mode (where the backward-read check is skipped) and reads by a new client after a restart.

## Relevant files

- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`
- `jepsen/README.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Run the existing Jepsen checks of the two ADR 0030 promises in long scheduled runs.
- Cover the backward-read promise in membership mode, for the nodes that are not wiped.
- Test what a client sees after failover to a lagging member, and test `es-read-mode`.

### Documentation

Add `docs/quality-assurance/stale-reads-violate-promised-order.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/stale-reads-violate-promised-order.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Reads are no staler than the documented guarantee ([details](docs/quality-assurance/stale-reads-violate-promised-order.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
