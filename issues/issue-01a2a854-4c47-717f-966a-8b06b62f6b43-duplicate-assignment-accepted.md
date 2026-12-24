---
description: "Audit: The same field assigned twice, with one value silently kept"
---

# Audit: The same field assigned twice, with one value silently kept

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 5.1.8 (issue 5). `UPDATE t SET a = FALSE, a = TRUE` was accepted and applied the last value.

### The class of bug

Conflicting duplicates in one request are resolved silently.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The query docs say that a repeated key in one object literal is rejected, and wire validation reports duplicate headers (coverage not checked). Duplicate keys inside JSON bodies that the server interprets (`serde_json` keeps the last by default), repeated URL query parameters, and two writes to one projection entity in one bundle are the places to check.

## Relevant files

- `event-sorcerer-wire/src/validate.rs`
- `event-sorcerer-query-graphql/src/parse.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test repeated keys in query text, headers on the outer message and on parts, interpreted JSON bodies and URL parameters.
- Define and test the result of two writes to one entity in one bundle.

### Documentation

Add `docs/quality-assurance/duplicate-assignment-accepted.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/duplicate-assignment-accepted.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A repeated key, header or field in one request is rejected ([details](docs/quality-assurance/duplicate-assignment-accepted.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
