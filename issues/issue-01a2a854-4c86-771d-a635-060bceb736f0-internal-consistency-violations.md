---
description: "Audit: A client cannot see its own earlier reads and writes"
---

# Audit: A client cannot see its own earlier reads and writes

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.8.6, 3.8.7, 3.8.11 and 3.8.16 (issues 41, 68, 96 and 110). One transaction read a key as absent and then as containing values, or wrote a value and then failed to read it.

### The class of bug

Within a single transaction or session, later results contradict earlier statements.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

There are no multi-statement transactions. The analogues are reading after publishing on the same member, the positions in a publish response compared with a later read, a paged read that spans writes, and an apprentice that must show its own unsent events.

## Relevant files

- `event-sorcerer-client-sdk/src/apprentice.rs`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add a per-client check: after an acknowledged write, reads from the same member include it, or the docs say when they may not.
- Test the apprentice's reads of its own unsent and sent events across reconnects.

### Documentation

Add `docs/quality-assurance/internal-consistency-violations.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/internal-consistency-violations.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Within one operation or session, reads reflect the client's own earlier actions ([details](docs/quality-assurance/internal-consistency-violations.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
