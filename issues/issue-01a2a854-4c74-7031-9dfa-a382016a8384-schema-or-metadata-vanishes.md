---
description: "Audit: Schema or metadata disappears or becomes corrupt"
---

# Audit: Schema or metadata disappears or becomes corrupt

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.7.7 and 3.8.12 (issues 72 and 65). Queries sometimes reported that an existing column did not exist, and reads complained of NULL in primary keys that had never been set to NULL.

### The class of bug

Metadata that describes data is rebuilt, cached or loaded incompletely, so valid data is refused or misread.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The topic and projection type registry (ADR 0010 and ADR 0013), group config, bundle locators and consumer positions are such metadata, restored on restart and checkpoint install. `storage/registry.rs` reports a corrupt registry row as an explicit error.

## Relevant files

- `event-sorcerer-sdk/src/storage/registry.rs`
- `docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Test that the registry and locators are the same before and after restart, checkpoint install and compaction, with concurrent writes and topic declarations.
- Add the registry comparison to Jepsen's final checks.

### Documentation

Add `docs/quality-assurance/schema-or-metadata-vanishes.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/schema-or-metadata-vanishes.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Registry and metadata stay consistent with the data that they describe ([details](docs/quality-assurance/schema-or-metadata-vanishes.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
