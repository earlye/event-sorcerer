---
description: "Audit: Deleted data comes back"
---

# Audit: Deleted data comes back

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.6.7 (issue 46). After `DROP TABLE`, creating a table with the same name brought back rows from the dropped table, with altered values.

### The class of bug

Deletion removes the reference but not the data, and a later reuse, recovery or replay finds it again.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The comments in `claim_orphan_wal_policy.rs` describe how replaying an orphan WAL beside an empty database could bring back old rows, identity and vote, and how the pinned turso now prevents it. Other paths to check are checkpoint install, log replay after restart, a member that rejoins with an old data directory, bundle files named by a reused log index, archive files, and bypassed rows pushed after a delete.

## Relevant files

- `turso-conformance/tests/claim_orphan_wal_policy.rs`
- `docs/adr/0027-archived-bundle-bodies-are-member-local.md`
- `docs/adr/0007-group-creation-requires-peer-agreement.md`

## Overlapping open issues

- `issue-01a28491-e8a0-7361-9f60-ed5de413c054-tombstone-lost-node-data.md`
- `issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test delete, purge and expiry followed by restart, checkpoint install, member rejoin and recreation of the same id or name; the old data must not reappear.
- Test that wiping and reusing a data directory cannot pick up old bundle or archive files.

### Documentation

Add `docs/quality-assurance/deleted-data-resurrects.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/deleted-data-resurrects.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Deleted or expired data never reappears, including under a reused name ([details](docs/quality-assurance/deleted-data-resurrects.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
