---
description: "Audit: Official client library cannot perform a core operation"
---

# Audit: Official client library cannot perform a core operation

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 2 and 3.2.7 (issue 3). The documented Java library was at first not available at all. Version 1.0.0 of the official Java client then refused every attempt to run a transaction.

### The class of bug

The server and its own client disagree, and nothing tests them together.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`against_api.rs` tests the Rust client against the `api` server. Which operations it covers is unverified. Clients for other languages are planned.

## Relevant files

- `event-sorcerer-client-sdk/tests/against_api.rs`
- `event-sorcerer-client-durable/tests/restart.rs`

## Overlapping open issues

- `resolved/resolved-019f6ce8-bb68-79d3-b506-a8ee48a48173-cross-language-sdk-generation.md` (declined 2026-12-25)
- `issue-01a29c08-db4e-727b-a325-170b028b84f7-jepsen-coverage-of-apprentice-sdks.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- List the operations of the client API and cover each one against a real server, including reconnect and leader change.
- Require the same suite for every future language SDK.

### Documentation

Add `docs/quality-assurance/official-client-cannot-do-core-operation.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/official-client-cannot-do-core-operation.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] The official clients are tested against a real server for every core operation ([details](docs/quality-assurance/official-client-cannot-do-core-operation.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
