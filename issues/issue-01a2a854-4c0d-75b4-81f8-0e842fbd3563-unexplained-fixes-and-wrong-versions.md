---
description: "Audit: Builds without changelogs, wrong version strings, unexplained fixes"
---

# Audit: Builds without changelogs, wrong version strings, unexplained fixes

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 4.5 and a footnote on version strings. New builds appeared without changelogs. Orkes, the company behind ParticleDB, seemed unable to explain the cause or the resolution of nearly any issue. Versions 1.1.16 through 1.1.18.11.rc-18 all reported themselves as "spanner 1.1.16". The report asks why some bugs stopped appearing and says that perhaps nobody knows.

### The class of bug

A bug disappears and nobody knows why, so nobody knows whether it is fixed or hidden. Operators cannot tell which build they run.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

This repository records causes in `issues/resolved/` and ADRs. No version is published yet. Whether the `api` binary can report the commit that it was built from is unverified. The dropped-transaction warning issue still has only a hypothesis for its cause.

## Relevant files

- `api/src/cli.rs`
- `issues/resolved`

## Overlapping open issues

- `issue-01a251f3-9326-7727-b63b-b0fdcb3ee784-state-machine-tx-dropped-uncommitted.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Make the `api` binary report its version and git commit (a `--version` flag and a startup log line) and test that the value matches the build.
- Require each resolved bug issue to state the root cause and name the regression test, and check for both in CI.

### Documentation

Add `docs/quality-assurance/unexplained-fixes-and-wrong-versions.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unexplained-fixes-and-wrong-versions.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every build identifies itself correctly and every safety fix has a written cause ([details](docs/quality-assurance/unexplained-fixes-and-wrong-versions.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
