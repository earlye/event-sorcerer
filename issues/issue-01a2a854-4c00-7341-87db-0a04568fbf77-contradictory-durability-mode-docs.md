---
description: "Audit: Durability of acknowledged writes described inconsistently"
---

# Audit: Durability of acknowledged writes described inconsistently

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 1.1. ParticleDB offered the WAL sync modes `sync`, `groupsync` and `nosync`. The engine documentation said that `sync` gave stronger durability than `groupsync`, while `--help` said that `groupsync` made COMMIT wait for a flush and the operator guide said that it had the same durability as `sync`. Users could not tell what an acknowledged commit survived. Section 2 says that the harness simulated loss of un-fsynced writes with LazyFS.

### The class of bug

The point at which a write is acknowledged, relative to fsync and replication, is undocumented, documented inconsistently, or not what the code does.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`vision.md` discusses durability tiers and `fsync`. Parts of that design are not built. `bundle_fs.rs` calls `sync_all` on a bundle file and on its directory. The module comment in `event-sorcerer-sdk/src/storage/log.rs` says that turso defaults to `SyncMode::Full`, so a commit to the group database, which holds the raft log, is fsynced before the call returns. No test of that was seen. It is unverified whether a member that loses un-fsynced writes can rejoin safely. The Jepsen harness kills processes, which does not drop the page cache, so it does not test power loss.

## Relevant files

- `event-sorcerer-sdk/src/storage/bundle_fs.rs`
- `vision.md`
- `event-sorcerer-sdk/src/storage/log.rs`
- `turso-conformance/tests/claim_committed_survives_unclean_stop.rs` (simulates a process stop, not the loss of unsynced writes)
- `jepsen/README.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add a power-loss fault to the Jepsen test (LazyFS or an equivalent) and run the lost-acknowledged-write check under it, including loss on every node at once.
- Test the storage layer through fault-injecting file and turso IO that drops everything not yet synced, then reopen and check that acknowledged data is present.
- Pin the `SyncMode::Full` default that `log.rs` relies on, with a power-loss test or a `turso-conformance` claim.
- Document which fsyncs happen before each kind of acknowledgement.

### Documentation

Add `docs/quality-assurance/contradictory-durability-mode-docs.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/contradictory-durability-mode-docs.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Acknowledged writes survive power loss as documented, and the docs say what each acknowledgement means ([details](docs/quality-assurance/contradictory-durability-mode-docs.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
