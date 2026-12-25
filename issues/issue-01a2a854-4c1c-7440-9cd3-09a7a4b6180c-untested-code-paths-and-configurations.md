---
description: "Audit: Tests miss encodings, modes, thresholds and code paths"
---

# Audit: Tests miss encodings, modes, thresholds and code paths

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 2, 4.2 and 4.6. In almost all tests ParticleDB kept its tables in memory, so on-disk table code was not exercised, and Jepsen recommended an option to lower the thresholds. Long client timeouts could hide errors. Using other encodings and transaction structures reached new bugs. Many features and interfaces, including replication, were not tested at all.

### The class of bug

A green run covers only the default path. Code that runs only for large data, old data, a rare setting or a second interface is never exercised.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`jepsen/README.md` lists scenarios that have never been run (checkpoint catch-up, chain purge, five nodes in part) and says that the base workload sets no TTLs and no durations (the checkpoint scenarios set TTLs); parts of that list may be out of date. Archive (ADR 0027), compaction packs (ADR 0032), checkpoints and apprentice tiers are paths that a short run may not reach.

## Relevant files

- `jepsen/README.md`
- `docs/adr/0027-archived-bundle-bodies-are-member-local.md`
- `docs/adr/0032-compact-packs-survivors-across-bundles.md`

## Overlapping open issues

- `issue-01a29c08-db4e-727b-a325-170b028b84f7-jepsen-coverage-of-apprentice-sdks.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Make thresholds (snapshot interval, archive age, compaction, chunk sizes, client timeouts) configurable so that tests reach them quickly.
- Assert in each scenario that it really triggered its path, for example that a snapshot was installed, and report coverage for integration runs.
- Run the history workload over HTTP and WebSocket with several payload encodings and sizes.

### Documentation

Add `docs/quality-assurance/untested-code-paths-and-configurations.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/untested-code-paths-and-configurations.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Tests force every storage path, mode, interface and data encoding to run ([details](docs/quality-assurance/untested-code-paths-and-configurations.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
