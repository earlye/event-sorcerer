---
description: "Audit: Records that cannot be deleted or updated"
---

# Audit: Records that cannot be deleted or updated

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.6.1 and 3.6.3 to 3.6.6 (issues 26, 23, 84, 78 and 74). Rows could not be deleted inside a transaction, or became permanent after type conversions, `NaN` values or short fixed-width strings, and updating a key produced duplicate copies.

### The class of bug

The write path finds a record by a different key or representation from the one that the read path shows, so delete and update miss it.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The risk here is data that TTL eviction, chain purge, projection delete or cleanup cannot reach: ids or names with unusual characters, archived bundles (which `compact()` refuses), pending scrub entries that never complete, and consumer rows that nothing removes.

## Relevant files

- `event-sorcerer-sdk/src/evict.rs`
- `docs/adr/0008-chain-purge.md`
- `docs/adr/0029-hot-bundle-bytes-live-in-files.md`

## Overlapping open issues

- `issue-01a253d4-bad9-76dc-bf15-125faf4f23b0-consumer-row-cleanup.md`
- `issue-01a253d6-3979-73b1-9e71-43fe3f3bb247-write-row-delete-two-statements.md`
- `issue-01a29c00-d527-7584-ab4c-3df8f97685ac-subscription-row-removal-via-unsubscribe-record.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test that after any sequence of writes, each live record can be deleted or purged and is then absent from every read path, including with unusual ids and names.
- Test that pending scrubs drain.

### Documentation

Add `docs/quality-assurance/records-cannot-be-updated-or-deleted.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/records-cannot-be-updated-or-deleted.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every record that can be written can be updated, deleted or expired ([details](docs/quality-assurance/records-cannot-be-updated-or-deleted.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
