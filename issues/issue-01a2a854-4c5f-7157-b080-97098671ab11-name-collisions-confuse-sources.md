---
description: "Audit: Same-named fields from different sources get mixed up"
---

# Audit: Same-named fields from different sources get mixed up

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.5.2 and 3.5.5 (issues 54 and 77). Joined columns lost their table names or were renamed `right.a`, collisions destroyed values, a filter on one table's column was applied to the other's, and output columns were swapped.

### The class of bug

Two things with the same local name (column, topic, type, group, request id) are confused because the qualifier is dropped.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

There are no joins. The analogues are the same entity id in different projection types or groups, equal event type names on different topics, dotted namespaces (ADR 0021), quoted dotted table names in turso, and several subscriptions with similar filters on one socket.

## Relevant files

- `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`
- `turso-conformance/tests/claim_quoted_dotted_table_names.rs`
- `event-sorcerer-sdk/src/storage/demux.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Use identical ids, type names and field names across two groups, two topics and two projection types on one socket, and check that no value crosses over.
- Test names that contain dots and quotes against the table naming scheme.

### Documentation

Add `docs/quality-assurance/name-collisions-confuse-sources.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/name-collisions-confuse-sources.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Values from different sources stay distinct and correctly attributed ([details](docs/quality-assurance/name-collisions-confuse-sources.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
