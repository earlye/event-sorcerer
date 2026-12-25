---
description: "Audit: Different read paths disagree about which records exist"
---

# Audit: Different read paths disagree about which records exist

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.4.1, 3.6.2, 3.8.3 and 3.8.6 (issues 8, 45, 48 and 41). Deleted rows were invisible to `SELECT` but counted by aggregates, `COUNT(*)` missed rows that `SELECT *` showed, and rows with a text primary key were visible only by key.

### The class of bug

Point lookups, scans, counts, indexes and caches apply different visibility rules.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Reads include point lookup by id, topic history, projection reads, subscriptions, counts in metrics and the admin UI. Pending scrubs overlay reads (ADR 0029), compaction moves bytes (ADR 0032), and expiry leaves tombstones (ADR 0018 and ADR 0023).

## Relevant files

- `event-sorcerer-sdk/src/read.rs`
- `docs/adr/0029-hot-bundle-bytes-live-in-files.md`
- `docs/adr/0032-compact-packs-survivors-across-bundles.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- After random writes, deletes, expiry, purge and compaction, check that point lookup, listing, subscription catch-up and counts agree.
- Run the same comparison in Jepsen's final reads.

### Documentation

Add `docs/quality-assurance/read-paths-disagree-on-visibility.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/read-paths-disagree-on-visibility.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every read path agrees on which records exist ([details](docs/quality-assurance/read-paths-disagree-on-visibility.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
