---
description: "Audit: Uniqueness and dedup checks disagree with the live data"
---

# Audit: Uniqueness and dedup checks disagree with the live data

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.4.5, 3.4.6 and 3.7.5 (issues 82, 90 and 25). Reinserting a key that the same transaction had deleted failed, a transaction could insert over an existing primary key and then no longer see the old row, and an update that changed nothing raised a duplicate key error.

### The class of bug

The structure used to detect duplicates is stale or separate from the data, which gives false conflicts or missed ones.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Dedup matches any stored row, tombstones included (`event_store::contains`, ADR 0023). An id that expired by TTL therefore stays a duplicate until its tombstone is deleted, and an event that a chain purge evicts leaves no tombstone, so its id is free at once. Tombstoned projection rows and resent bundles are related cases.

## Relevant files

- `docs/adr/0023-ttl-expiry-tombstones-an-event.md`
- `event-sorcerer-sdk/src/storage/event_store.rs`
- `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`
- `event-sorcerer-sdk/src/storage/state_machine.rs`

## Overlapping open issues

- `issue-01a29be7-ae4c-7769-b0f4-e13b7b5fbb07-dedupe-resent-bundles-by-group-and-bundle.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test republishing an `es-id` before and after TTL expiry, chain purge and restart, and delete followed by upsert of one entity within one bundle and across bundles, on both consensus paths.
- Test that resending an identical write is a no-op and not an error.
- Test concurrent publishes of one id.

### Documentation

Add `docs/quality-assurance/uniqueness-checks-disagree-with-data.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/uniqueness-checks-disagree-with-data.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Duplicate detection rejects exactly the duplicates of live data and nothing else ([details](docs/quality-assurance/uniqueness-checks-disagree-with-data.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
