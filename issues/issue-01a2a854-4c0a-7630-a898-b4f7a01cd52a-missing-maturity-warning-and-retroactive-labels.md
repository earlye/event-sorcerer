---
description: "Audit: Unsafe releases offered without a warning, then relabelled"
---

# Audit: Unsafe releases offered without a warning, then relabelled

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 4, 4.1 and 4.4. ParticleDB offered downloads of versions with serious safety errors, told users how to deploy them "for production", and showed no warning. After testing, Orkes, the company behind ParticleDB, relabelled the transaction modes "experimental" and the versions "unsupported pre-release builds", although nothing had said so at the time. It was also unclear whether modes had been removed or only renamed.

### The class of bug

Users cannot learn the real status of a build or feature at the time that they adopt it, and the status is changed after the fact.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`README.md` has a Status section that says that the project is pre-release, unpublished (`publish = false`) and without compatibility guarantees. There is no list of known safety issues for readers; the open issues under `issues/` are the only record. The warning must stay true when anything is first published.

## Relevant files

- `README.md`
- `SECURITY.md`
- `Cargo.toml`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Add a CI check that, while the crates are unpublished or below version 1.0, `README.md` still carries the pre-release warning.
- Keep a "Known safety issues" list, and check that each entry links an issue file that exists.
- Label experimental features in their docs and, where possible, in startup logs, and test the log line.

### Documentation

Add `docs/quality-assurance/missing-maturity-warning-and-retroactive-labels.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/missing-maturity-warning-and-retroactive-labels.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Maturity and known safety issues are stated before users can obtain a build ([details](docs/quality-assurance/missing-maturity-warning-and-retroactive-labels.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
