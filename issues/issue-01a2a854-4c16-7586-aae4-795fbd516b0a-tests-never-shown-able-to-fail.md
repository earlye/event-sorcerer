---
description: "Audit: Test suite not shown to detect broken safety mechanisms"
---

# Audit: Test suite not shown to detect broken safety mechanisms

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 4.3. The report says that observing a test fail validates that it measures something, and recommends subtly breaking safety mechanisms to learn whether tests still catch it, and separate adversarial QA from implementation.

### The class of bug

A green test would also be green with the mechanism removed.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

`jepsen/README.md` has a "Validation of the checks" section with deliberate bugs, and says that five of them test the checker and not the cluster's handling of retries. `just check-citations-selftest` is another example of a checked checker. No mutation testing of the Rust code was noticed.

## Relevant files

- `jepsen/README.md`
- `justfile`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Run `cargo-mutants` or a similar tool on the storage, apply, TTL and wire validation code, at least on a schedule, and triage the survivors.
- Add a deliberate-bug run for each Jepsen claim, including dedup, ordering and acknowledged writes, and rerun it when a checker changes.

### Documentation

Add `docs/quality-assurance/tests-never-shown-able-to-fail.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/tests-never-shown-able-to-fail.md`. Otherwise update that bullet.

```md
- [ ] Safety tests are shown to fail when the mechanism that they guard is broken ([details](docs/quality-assurance/tests-never-shown-able-to-fail.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
