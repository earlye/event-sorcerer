---
description: "Audit: Updates that match nothing create corrupt records"
---

# Audit: Updates that match nothing create corrupt records

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.7.5 (issue 24). An update that matched no rows reported one row changed and created a partly invisible row, which then caused other queries to return nothing and conflicted with unrelated keys.

### The class of bug

A conditional update falls through to an insert, or writes a partial record.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Projection writes are upserts by design, with an `es-source-index` ordering guard, and a delete writes a tombstone. Acks, nacks, consumer positions, TTL recalculation and purge of an unknown root are operations on things that may not exist. I have not checked how they handle a missing target.

## Relevant files

- `docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`
- `docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`
- `event-sorcerer-sdk/src/storage/demux.rs`

## Overlapping open issues

- `issue-01a253d6-3979-73b1-9e71-43fe3f3bb247-write-row-delete-two-statements.md`
- `issue-01a253d4-babd-7795-9c9e-ecc001502d5a-bypassed-bare-acks.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test each operation on an existing thing with a missing target, on both consensus paths, and check that no row appears and that the reported count is right.
- Test that one corrupt or unreadable row gives an error and not an empty result for the whole query.

### Documentation

Add `docs/quality-assurance/writes-that-match-nothing-create-data.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/writes-that-match-nothing-create-data.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] An operation on a record that does not exist changes nothing and reports zero ([details](docs/quality-assurance/writes-that-match-nothing-create-data.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
