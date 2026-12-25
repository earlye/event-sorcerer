---
description: "Audit: Headline safety claims stronger than the guarantees delivered"
---

# Audit: Headline safety claims stronger than the guarantees delivered

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 1.1 and 4. The home page advertised "Full ACID" while the text right below it said "snapshot isolation", which is not full isolation. In testing, every transaction mode showed write loss and many other anomalies, so even the weaker claim did not hold.

### The class of bug

A short headline (ACID, strongly consistent, never loses data, exactly once, durable) promises more than the detailed text, the design or the tests support.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`README.md` calls the project early and pre-release and tells readers not to rely on it for data that they cannot lose. `vision.md` describes an enterprise-grade, multi-region goal, which is not a claim about today. ADR 0030 states that no read promises linearizability. Claims such as "gap-free" and "idempotent" are listed in `jepsen/README.md` under "Claims it checks". Nobody has audited every claim against a test.

## Relevant files

- `README.md`
- `vision.md`
- `jepsen/README.md`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Write an inventory of every safety claim in `README.md`, `vision.md`, `CONTEXT.md` and `docs/adr/`, each with the test that checks it, or the words "not tested".
- Add a CI check that fails when the inventory names a test that no longer exists.

### Documentation

Add `docs/quality-assurance/overstated-consistency-marketing.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/overstated-consistency-marketing.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Headline safety claims do not exceed the guarantees that tests demonstrate ([details](docs/quality-assurance/overstated-consistency-marketing.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
