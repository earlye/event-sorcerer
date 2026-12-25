---
description: "Audit: Repeating a session operation discards pending work"
---

# Audit: Repeating a session operation discards pending work

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.8.1 (issue 44). A `BEGIN` inside a transaction was accepted and the outer transaction's writes were lost.

### The class of bug

A state-changing request in the wrong state silently resets the state.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

There are no client transactions; a bundle is the unit of atomicity. Analogues are a second subscribe with the same id on one socket, a repeated bootstrap or cluster init, a consumer registration that moves a position back (an open issue), a reconnect while the client SDK still has events to send, and a dropped storage `Tx`.

## Relevant files

- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-sdk/src/storage/turso_db.rs`

## Overlapping open issues

- `issue-01a253d4-ba82-7261-9cd0-85eb672e305c-consumer-since-moves-position-back.md`
- `issue-01a251f3-9326-7727-b63b-b0fdcb3ee784-state-machine-tx-dropped-uncommitted.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Repeat each session or lifecycle operation, and run it out of order, and check that earlier state and unsent writes survive.

### Documentation

Add `docs/quality-assurance/nested-begin-destroys-pending-work.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/nested-begin-destroys-pending-work.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Repeated or out-of-order session operations are refused without losing pending work ([details](docs/quality-assurance/nested-begin-destroys-pending-work.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
