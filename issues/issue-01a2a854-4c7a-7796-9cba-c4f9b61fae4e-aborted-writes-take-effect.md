---
description: "Audit: Failed or aborted writes become visible"
---

# Audit: Failed or aborted writes become visible

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.8.2 and 3.8.7 (issues 43 and 66). After an error, `COMMIT` answered `ROLLBACK` but the writes persisted, the native client returned a normal result with invisible effects, and histories showed aborted reads (G1a).

### The class of bug

Partial effects of a failed operation reach storage, readers or subscribers.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

An atomic bundle must apply fully or not at all. Related steps are bundle files written outside the database transaction, pushes of bypassed rows to followers, subscriber notifications and expiry notices. A definite refusal must mean that nothing was stored; a timeout or server error may have stored the write, and the docs must say so.

## Relevant files

- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`
- `turso-conformance/tests/claim_savepoint_rollback_to.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Inject a failure at each step of publish and apply, and check that no part is readable and no subscriber was notified.
- Make Jepsen's checker fail when a write that got a definite failure appears in a read.

### Documentation

Add `docs/quality-assurance/aborted-writes-take-effect.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/aborted-writes-take-effect.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A write that was refused or failed leaves no trace and is never read ([details](docs/quality-assurance/aborted-writes-take-effect.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
