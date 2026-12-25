---
description: "Audit: Stored values cannot be read back as written"
---

# Audit: Stored values cannot be read back as written

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.7.1, 3.7.2 and 3.7.6 (issues 15, 21 and 37). Infinity could be written but made the client fail on read, NaN sometimes became 0.0 depending on insert order, and text strings were later returned as 8-bit integers.

### The class of bug

Serialisation, storage typing or type inference changes a value or its type between write and read.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Bundles are stored as logged (ADR 0016), which protects bodies. The only change is that the leader first prepends its two stamp headers. Headers are also stored as JSON, projection rows are written by several paths, and query selection serialises JSON again.

## Relevant files

- `event-sorcerer-wire/src/document.rs`
- `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`
- `api/tests/events_publish.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test publish then read, byte for byte, with arbitrary bytes, content types, unusual header values, empty values and large numbers, over HTTP, WebSocket, checkpoint install and restart.
- Test that query selection preserves number text and types.

### Documentation

Add `docs/quality-assurance/special-values-do-not-round-trip.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/special-values-do-not-round-trip.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Every accepted value reads back identically through every interface ([details](docs/quality-assurance/special-values-do-not-round-trip.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
