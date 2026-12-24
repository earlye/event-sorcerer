---
description: "Audit: Writes report success but skip some records"
---

# Audit: Writes report success but skip some records

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.8.5 (issue 91). A transaction updated every row, was told that all rows had been updated, and then
read rows that still had their old values. The bug seemed to depend on rows inserted with a zero value (`0`,
`0.0` or an empty string).

### The class of bug

A bulk or conditional write leaves some matching records unchanged, often ones with default, zero or empty
values, while it reports that it handled them all.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Operations that act on many records include TTL expiry, TTL recalculation, chain purge and acks. Projection writes are skipped on purpose unless their `es-source-index` is newer than the stored row's, and `apply()` still reports them as Applied (`event-sorcerer-sdk/src/storage/projection.rs`, `upsert_row`).

## Relevant files

- `event-sorcerer-sdk/src/storage/projection.rs`
- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `event-sorcerer-sdk/src/storage/event_store.rs`
- `docs/adr/0023-ttl-expiry-tombstones-an-event.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- For every operation that acts on many records, compare the reported count with what changed, using records that hold zero, empty, null and missing values.
- Test that a write which is skipped on purpose is not reported as applied, or document what the reply means.

### Documentation

Add `docs/quality-assurance/successful-writes-skip-records.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/successful-writes-skip-records.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A write that reports success changes every record that it claims to change ([details](docs/quality-assurance/successful-writes-skip-records.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
