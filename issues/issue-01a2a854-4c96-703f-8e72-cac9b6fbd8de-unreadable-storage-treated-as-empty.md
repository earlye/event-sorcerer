---
description: "Audit: Unreadable storage treated as a fresh install and destroyed"
---

# Audit: Unreadable storage treated as a fresh install and destroyed

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.9.2 (issue 112). After four-kilobyte chunks of a WAL file were shuffled (simulated misdirected reads or writes), ParticleDB logged that there was no data on disk, started fresh, and apparently emptied its WAL file, losing every table.

### The class of bug

An error while reading existing data is mapped to "nothing there", and initialisation then destroys the data.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

According to the comments in `claim_orphan_wal_policy.rs`, event-sorcerer decides whether a group's storage is fresh by schema presence, and the pinned turso discards a WAL with frames beside an absent or 0-byte database on a read-write open. A database file that is truncated to zero while its WAL holds data would then lose that data. Whether that can happen here, and what happens when schema pages are corrupt, is unverified.

## Relevant files

- `turso-conformance/tests/claim_orphan_wal_policy.rs`
- `event-sorcerer-sdk/src/storage/turso_db.rs`
- `docs/adr/0007-group-creation-requires-peer-agreement.md`

## Overlapping open issues

- `issue-01a28491-e8a0-7361-9f60-ed5de413c054-tombstone-lost-node-data.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Start with a shuffled, zeroed, truncated or missing group database (which holds the raft log), WAL and bundle directory: the node must refuse to start and leave every file byte for byte unchanged.
- Test that bundle files are not deleted when the database cannot be read.

### Documentation

Add `docs/quality-assurance/unreadable-storage-treated-as-empty.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unreadable-storage-treated-as-empty.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Storage that cannot be read is never treated as empty, overwritten or deleted ([details](docs/quality-assurance/unreadable-storage-treated-as-empty.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
