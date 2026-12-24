---
description: "Audit: After a process crash, committed data is missing from reads"
---

# Audit: After a process crash, committed data is missing from reads

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.9.3 (issue 107). With process kills in the strictest mode, a transaction read a key as absent, appended to it, and then saw seven earlier elements. G-single and lost update also appeared, which Jepsen suspected came from the same bug.

### The class of bug

Requests are served while recovery or replay is incomplete, or recovered in-memory state disagrees with the disk.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

A restarted member continues from its last applied state and may replay part of the raft log. Whether it can answer local reads before it has re-applied everything that it showed before the crash bears on ADR 0030's promise that one client never sees data go backward. In-memory state is rebuilt at start. Unverified.

## Relevant files

- `event-sorcerer-sdk/src/node.rs`
- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`

## Overlapping open issues

- `issue-01a29be7-ae49-7091-a080-4518ca336c36-durable-apprentice-multi-voter-dr-topology.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Kill a member during heavy writes, restart it, and check that its first reads include everything that it had served before.
- Extend the Jepsen checker to compare a member's reads before a kill with its reads right after restart.

### Documentation

Add `docs/quality-assurance/crash-recovery-serves-incomplete-state.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/crash-recovery-serves-incomplete-state.md`. Otherwise update that bullet.

```md
- [ ] A restarted node serves nothing until it has recovered everything that it had exposed ([details](docs/quality-assurance/crash-recovery-serves-incomplete-state.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
