---
description: "Audit: Deadlocks under light concurrency"
---

# Audit: Deadlocks under light concurrency

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.1.3 and 3.1.4 (issues 27 and 71). As few as two concurrent transactions could deadlock a single node, after which new clients could also hang forever.

### The class of bug

Lock or channel cycles leave requests, and sometimes the whole server, stuck.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

According to the turso MVCC issue, reads and writes on a member (except the checkpoint view) take turns on one database connection behind one `tokio::sync::Mutex`. Apply, the evict loop, bypassed writes and subscriptions share it. A task that waits for that lock while holding it would hang. No such case is known.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs`
- `event-sorcerer-sdk/src/storage/demux.rs`

## Overlapping open issues

- `issue-01a2538a-8271-7dee-b10a-69e71739a837-turso-mvcc-decision.md`
- `issue-01a251f3-9326-7727-b63b-b0fdcb3ee784-state-machine-tx-dropped-uncommitted.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Stress publish, projection writes on both consensus paths, subscribe, checkpoint and eviction at once with timeouts, and fail on any request that does not finish.
- Make the Jepsen checker fail when operations on a healthy, healed cluster never complete.
- Consider `loom` or deterministic simulation for the lock and channel paths.

### Documentation

Add `docs/quality-assurance/deadlocks-under-concurrency.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/deadlocks-under-concurrency.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Concurrent requests always finish: there is no deadlock or permanent hang ([details](docs/quality-assurance/deadlocks-under-concurrency.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
