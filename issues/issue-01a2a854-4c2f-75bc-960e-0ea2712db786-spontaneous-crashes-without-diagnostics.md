---
description: "Audit: Server crashes spontaneously and says nothing"
---

# Audit: Server crashes spontaneously and says nothing

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.1.2 (issue 81). Nodes exited after a few hundred to a few thousand seconds with various modes and interfaces, and printed no error message.

### The class of bug

A panic, abort, out-of-memory kill or silent exit happens under ordinary load, with nothing in the logs.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

A Rust panic prints a message by default, but a panic in a spawned tokio task does not stop the process and can leave a task such as the evict loop dead. Stack overflow and out-of-memory kills give little or no information. Unverified for this code.

## Relevant files

- `api/src/main.rs`
- `jepsen/README.md`
- `event-sorcerer-sdk/src/node.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add a scheduled soak run of several hours that fails if any node exits or any background task ends.
- Test that a panic in each long-lived task is logged and either restarts the task or stops the process.
- Make the Jepsen checker fail on unexpected exits and panics in node logs.

### Documentation

Add `docs/quality-assurance/spontaneous-crashes-without-diagnostics.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/spontaneous-crashes-without-diagnostics.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every process exit leaves a diagnosable message, and long runs do not crash ([details](docs/quality-assurance/spontaneous-crashes-without-diagnostics.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
