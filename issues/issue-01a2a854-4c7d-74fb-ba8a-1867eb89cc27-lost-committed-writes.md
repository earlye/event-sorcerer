---
description: "Audit: Acknowledged writes are lost during normal operation"
---

# Audit: Acknowledged writes are lost during normal operation

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.8.7, 3.8.10 and 3.8.16 (issues 69, 70 and 110). Healthy single nodes lost acknowledged appends, in various transaction and WAL modes, including the default mode at the end of testing. A list that other transactions had already read was replaced by a different one.

### The class of bug

Concurrent writers, caches or recovery logic overwrite committed data (lost update).

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Consensus writes are ordered by the log, and Jepsen checks that acknowledged publishes survive. Risks are work done outside that order: bypassed projection rows (which may be lost on a leader change, by design), the `es-source-index` guard, consumer positions, TTL recalculation, and compaction moving bytes while a purge shreds them.

## Relevant files

- `jepsen/README.md`
- `docs/adr/0032-compact-packs-survivors-across-bundles.md`
- `docs/adr/0024-optional-consensus-lets-each-write-choose.md`

## Overlapping open issues

- `issue-01a253d4-baa0-703e-975e-f9d51afdbc8a-nack-redelivery.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add an append-to-list workload checked by Elle to the Jepsen test, on projection rows as well as topics, with and without faults.
- Run compaction, archive, purge and writes concurrently and check every surviving byte.

### Documentation

Add `docs/quality-assurance/lost-committed-writes.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/lost-committed-writes.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] An acknowledged write is never lost or overwritten without a later acknowledged write ([details](docs/quality-assurance/lost-committed-writes.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
