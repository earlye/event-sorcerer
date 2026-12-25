---
description: "Audit: References to things that do not exist are accepted"
---

# Audit: References to things that do not exist are accepted

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.3.3 and 5.1.9 (issues 10 and 18). Predicates could name columns that did not exist, and the query either returned nothing or returned an unrelated row.

### The class of bug

A misspelled name silently changes the result instead of failing.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

This is partly by design here: entries are schemaless JSON, and the module docs of `event-sorcerer-query-graphql` say that a missing field makes a condition unknown, with warnings only for type mismatches. A misspelled field therefore appears to give an empty result with no message. Unknown operators are rejected. Unknown topics and projection types have their own rules (ADR 0017), not examined here.

## Relevant files

- `event-sorcerer-query-graphql/src/lib.rs`
- `docs/adr/0017-a-subscribe-states-its-kind.md`

## Overlapping open issues

- `issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test and document what each read does with a misspelled field, topic, projection type and selection field.
- Decide whether a field that no scanned entry has should produce a warning, and test the choice.

### Documentation

Add `docs/quality-assurance/unknown-field-references-accepted.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unknown-field-references-accepted.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A reference to an unknown field, topic, type or operator is rejected or visibly reported ([details](docs/quality-assurance/unknown-field-references-accepted.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
