---
description: "Audit: Different interfaces or clients behave differently"
---

# Audit: Different interfaces or clients behave differently

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.4.5, 3.5.3, 3.6.5 and 3.8.2 (issues 82, 76, 78 and 43). The Postgres interface returned a string where the native one returned a number, a primary key error appeared only on the native interface, `NaN` rows were immutable through JDBC clients but not through `psql`, and committing an aborted transaction behaved differently on each interface.

### The class of bug

Several front ends implement the same operation separately and drift apart.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Publish is available over HTTP, WebSocket and the embedded SDK. Reads go through HTTP history, subscriptions, the client SDK's apprentice tiers (which keep an in-memory window, plus a journal when one is configured) and the admin UI. ADR 0009 means that SDK `submit` skips checks that the `api` layer may add.

## Relevant files

- `api/tests`
- `event-sorcerer-client-sdk/tests/against_api.rs`
- `docs/adr/0009-publish-checks-are-optional-middleware.md`

## Overlapping open issues

- `issue-01a29c08-db4e-727b-a325-170b028b84f7-jepsen-coverage-of-apprentice-sdks.md`
- `issue-01a23f7f-7f60-73aa-a5d1-bcc4417e953d-sdk-subscription-api-for-in-process-projectors.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Write one behavioural suite and run it against every interface, comparing data, types, status and error text.
- Include the apprentice tiers, and compare local answers with server answers.

### Documentation

Add `docs/quality-assurance/interfaces-disagree-on-same-data.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/interfaces-disagree-on-same-data.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every interface and client returns the same data, types and errors ([details](docs/quality-assurance/interfaces-disagree-on-same-data.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
