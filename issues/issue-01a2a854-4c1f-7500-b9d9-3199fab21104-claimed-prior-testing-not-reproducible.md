---
description: "Audit: Claimed prior testing that could not be reproduced"
---

# Audit: Claimed prior testing that could not be reproduced

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 4.3. Orkes, the company behind ParticleDB, said that it had run Jepsen's existing Postgres harness and SQLancer before the engagement. The same Jepsen harness failed immediately against ParticleDB 1.1.4.

### The class of bug

A claim that something was tested cannot be checked: there is no command, version or result, or the run tested something else.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`jepsen/README.md` describes local and CI runs, is candid about scenarios that were never run, and warns that a PASS means little if few writes were acknowledged. `.github/workflows/jepsen.yml` runs on pull requests and on a schedule.

## Relevant files

- `jepsen/README.md`
- `.github/workflows/jepsen.yml`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Make the Jepsen verdict fail or report unknown when too few writes are acknowledged or no nemesis operation happened.
- Keep the results of scheduled runs as CI artifacts with the commit, and link testing claims in the docs to them.

### Documentation

Add `docs/quality-assurance/claimed-prior-testing-not-reproducible.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/claimed-prior-testing-not-reproducible.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every claim of testing names a command and a recorded run that anyone can repeat ([details](docs/quality-assurance/claimed-prior-testing-not-reproducible.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
