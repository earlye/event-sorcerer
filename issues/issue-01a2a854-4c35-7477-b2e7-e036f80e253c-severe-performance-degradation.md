---
description: "Audit: Throughput collapses in a mode or over time"
---

# Audit: Throughput collapses in a mode or over time

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.1.1 (issue 62) and section 4.6. In the `table-2pl` mode most transactions took 10 to 30 seconds and then failed. Over an hour of testing, throughput declined linearly and median latency rose significantly, even with small data.

### The class of bug

A safe setting is unusably slow, or cost grows with history until the service is effectively down, which also hides safety bugs behind timeouts.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

One connection and one mutex per member, a single log, and scans that may grow with retained events make this plausible. There is an open issue that the append-entries timeout ignores payload size. Degradation over time has not been measured.

## Relevant files

- `event-sorcerer-sdk/tests/projection_write_bench.rs`

## Overlapping open issues

- `issue-01a2537f-c071-7154-a52b-0fc70f533da0-append-entries-timeout-ignores-payload-size.md`
- `issue-01a2538a-8271-7dee-b10a-69e71739a837-turso-mvcc-decision.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add a scheduled benchmark that runs for at least an hour and fails when latency or throughput drifts beyond a bound, for each consensus setting.
- Check that the query plans of hot paths use indexes.

### Documentation

Add `docs/quality-assurance/severe-performance-degradation.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/severe-performance-degradation.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Latency and throughput stay bounded in every mode and as data accumulates ([details](docs/quality-assurance/severe-performance-degradation.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
