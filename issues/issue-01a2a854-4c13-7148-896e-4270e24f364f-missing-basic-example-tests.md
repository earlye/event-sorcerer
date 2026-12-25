---
description: "Audit: Features shipped without basic tests"
---

# Audit: Features shipped without basic tests

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 4.3. Nearly every feature that Jepsen tried had glaring errors. The report asks how `NOT NULL` support was added without a test that inserts a NULL, and how fixed-width strings were added without trying a short string. It recommends simple example tests for each important feature, seen to fail when the feature is missing, run before every release, with results shared with the team.

### The class of bug

A feature exists with no test that uses it in the ordinary way, including its rejection case.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

There are unit and integration tests in `api/tests/`, `event-sorcerer-sdk/src/` and elsewhere. No inventory was found that says which routes, event kinds, headers and settings have a test.

## Relevant files

- `api/tests`
- `api/src/routes`
- `event-sorcerer-wire/src/kinds.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Generate or write an inventory of HTTP routes, WebSocket messages, event kinds, `es-` headers and CLI flags, and fail CI when an item has no test.
- For each item cover both the accepted case and the rejected case.

### Documentation

Add `docs/quality-assurance/missing-basic-example-tests.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/missing-basic-example-tests.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every advertised feature and route has at least one example test that runs in CI ([details](docs/quality-assurance/missing-basic-example-tests.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
