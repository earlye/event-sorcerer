---
description: "Audit: Formal verification claimed without a published proof"
---

# Audit: Formal verification claimed without a published proof

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 1.1 and 4.4. The home page said that ParticleDB was "formally proven" with a TLA+ proof. No TLA+ specification was available during the engagement, so nobody could tell what properties were proven or whether the specification described the system as built. The report says that the proof, if it existed, did not prevent the failures: it may have been wrong, formalised the wrong properties, or described a different system.

### The class of bug

A project cites formal methods, model checking or a proof as evidence of safety, but readers cannot see the specification, the stated properties, the model-checker configuration, or the link between the model and the code.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

Searches of `README.md` and `vision.md` for "TLA" and "formal" found no formal-proof claim (not an exhaustive review). openraft is relied on for consensus, and ADR 0030 says that event-sorcerer has not written its own test that openraft calls `apply()` only for committed entries. Relying on an upstream library's correctness is the nearest form of this risk, which is a judgement and not a finding.

## Relevant files

- `README.md`
- `vision.md`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- A repository check, run in CI, that fails when a tracked markdown file claims "formally verified", "formally proven" or "TLA+" about event-sorcerer without linking a specification file in the repository. Give the check a self-test with a fixture that must fail.
- If a specification is ever added, run its model checker in CI and record which properties it checks and which code it abstracts.

### Documentation

Add `docs/quality-assurance/unsubstantiated-formal-proof-claim.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unsubstantiated-formal-proof-claim.md`. Otherwise update that bullet.

```md
- [ ] Claims of formal verification are backed by a published, checkable specification ([details](docs/quality-assurance/unsubstantiated-formal-proof-claim.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
