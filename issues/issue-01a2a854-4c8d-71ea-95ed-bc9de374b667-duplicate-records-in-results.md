---
description: "Audit: One record returned more than once"
---

# Audit: One record returned more than once

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.8.3 and 3.8.4 (issues 48 and 89). Queries returned duplicate copies of a row that had a primary key, and repeated queries in one transaction could return more and more copies.

### The class of bug

Overlays, merges, pagination or redelivery yield the same record twice although storage holds it once.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`jepsen/README.md` says that the checker reports duplicate ids and that the primary key on `es_events.id` makes a stored duplicate impossible. Duplicates could still arise at page boundaries, between subscription catch-up and live delivery, on reconnect, and when an apprentice merges local and server events. Redelivery after a nack may be intended and must be documented.

## Relevant files

- `event-sorcerer-sdk/src/storage/demux.rs`
- `event-sorcerer-client-sdk/src/apprentice.rs`

## Overlapping open issues

- `issue-01a253d4-baa0-703e-975e-f9d51afdbc8a-nack-redelivery.md`
- `issue-01a29be7-ae4c-7769-b0f4-e13b7b5fbb07-dedupe-resent-bundles-by-group-and-bundle.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test paging with concurrent writes and every page size for no duplicates and no gaps.
- Test the hand-off from catch-up to live delivery, and reconnect, against the documented delivery guarantee.

### Documentation

Add `docs/quality-assurance/duplicate-records-in-results.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/duplicate-records-in-results.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Results contain each record exactly once, within the documented delivery guarantee ([details](docs/quality-assurance/duplicate-records-in-results.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
