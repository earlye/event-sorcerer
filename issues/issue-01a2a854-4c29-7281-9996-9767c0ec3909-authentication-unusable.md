---
description: "Audit: Authentication that cannot be configured or used"
---

# Audit: Authentication that cannot be configured or used

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.2.6 (issue 1). There was a password option but no way to set the username, the documentation gave two different default usernames, neither worked, and the only option was to disable authentication.

### The class of bug

Security exists on paper but the only working configuration turns it off.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Authorization of the event API is deferred: ADR 0024 says so for bypass, and the admin-scoped authz issue tracks the work. `es-admin-sdk/src/auth.rs` and `es-admin-service/src/tokens.rs` hold authentication for the admin UI; their behaviour was not examined here.

## Relevant files

- `es-admin-sdk/src/auth.rs`
- `es-admin-service/src/tokens.rs`
- `docs/adr/0009-publish-checks-are-optional-middleware.md`

## Overlapping open issues

- `issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`
- `issue-01a22ae3-4cbd-7421-b579-2265906611c3-row-level-projection-read-authz.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test that the admin UI accepts a configured credential and rejects a missing or wrong one, following the documented configuration steps.
- State in `README.md` which surfaces have no authentication, and test that the statement matches the router.

### Documentation

Add `docs/quality-assurance/authentication-unusable.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/authentication-unusable.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Authentication can be configured as documented, and it rejects wrong credentials ([details](docs/quality-assurance/authentication-unusable.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
