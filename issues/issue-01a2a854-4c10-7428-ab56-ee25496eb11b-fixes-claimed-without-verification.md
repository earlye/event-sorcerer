---
description: "Audit: Bugs reported as fixed when they were not"
---

# Audit: Bugs reported as fixed when they were not

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 4.5. LLM tooling repeatedly claimed that bugs had been fixed when they had not. Elsewhere in the report, some bugs returned (mis-sorted punctuation, issue 42 and then issue 93) or needed a second fix (issue 82, and the length checks in issues 64 and 52).

### The class of bug

A fix is declared from reading the code or from an agent's report, without a test that reproduced the bug and now passes.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Issues are resolved by moving files to `issues/resolved/`, often by agents, and no check was seen that requires a regression test that failed before the fix.

## Relevant files

- `CONTRIBUTING.md`
- `issues/resolved`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Write the rule in `CONTRIBUTING.md`: a bug fix includes a test that was seen to fail without the fix, and the issue records how.
- Add a CI check that a change which resolves a bug issue also adds or changes a test.
- Re-run the original reproduction from the issue as part of closing it.

### Documentation

Add `docs/quality-assurance/fixes-claimed-without-verification.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/fixes-claimed-without-verification.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A bug is marked fixed only after a test that failed before the fix passes after it ([details](docs/quality-assurance/fixes-claimed-without-verification.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
