---
description: "Audit: Requested options accepted and silently ignored"
---

# Audit: Requested options accepted and silently ignored

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 1.1, 3.3.1, 3.7.4 and 5.3.4. `SET TRANSACTION ISOLATION LEVEL` was ignored or rejected, and some requested levels were silently ignored despite documentation. `WHERE` on a `SELECT` without a table was ignored (issue 40). `INSERT` ignored its column list (issue 16). An explicit `unicode` collation was accepted and ignored (issue 42).

### The class of bug

The caller asks for a behaviour, is told that the request succeeded, and does not get the behaviour.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Unknown query operators are rejected, and `es-consensus` is refused where it does not apply (ADR 0024). Whether unknown `es-` headers, unknown JSON fields, unknown query parameters and unknown bootstrap fields are refused or ignored is unverified. Unrecognised headers may be kept on purpose, because the stored bundle keeps the client's headers (ADR 0016).

## Relevant files

- `event-sorcerer-wire/src/validate.rs`
- `api/src/routes`
- `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- For every header, query parameter, WebSocket field and config field, test that an unknown name, a misplaced one and a bad value are rejected, or document that they are ignored and test that.
- Refuse unknown JSON fields where that fits, with tests.

### Documentation

Add `docs/quality-assurance/requested-settings-silently-ignored.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/requested-settings-silently-ignored.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] No request option, header or clause is accepted and then ignored ([details](docs/quality-assurance/requested-settings-silently-ignored.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
