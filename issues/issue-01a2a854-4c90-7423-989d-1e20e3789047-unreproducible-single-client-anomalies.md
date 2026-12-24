---
description: "Audit: Unexplained nondeterministic anomalies left open"
---

# Audit: Unexplained nondeterministic anomalies left open

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.8.13 (issue 31). With one client on a fresh table, rows sometimes vanished from results, `WHERE NULL` updated a row, single statements failed with concurrent-update errors, and deleted rows stayed visible. Jepsen could not reproduce them on demand and said that they might be a test bug, but lacked time to find out.

### The class of bug

Intermittent wrong results with no deterministic reproduction get dismissed or retried away.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

There are open issues about flaky tests (leader moves between writes, voter route test) and about a repeated dropped-transaction warning. A flaky test can hide a real safety bug. Background loops such as eviction and compaction run concurrently with even a single client.

## Relevant files

- `.github/workflows/ci.yml`

## Overlapping open issues

- `issue-01a25185-c1ec-76d6-bdd4-4303ed755b74-voter-routes-test-leader-change-flake.md`
- `issue-01a25389-f360-7de9-b721-bb6f148c1fa7-convergence-test-leader-moves-between-writes.md`
- `issue-01a251f3-9326-7727-b63b-b0fdcb3ee784-state-machine-tx-dropped-uncommitted.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Do not silently retry failing tests in CI, and record each flake as an issue with its logs and seed.
- Make tests reproducible with an injectable clock, seeds and control over background loops, or use deterministic simulation.

### Documentation

Add `docs/quality-assurance/unreproducible-single-client-anomalies.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unreproducible-single-client-anomalies.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every nondeterministic failure is recorded and investigated, never dismissed as flakiness ([details](docs/quality-assurance/unreproducible-single-client-anomalies.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
