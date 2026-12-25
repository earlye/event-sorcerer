---
description: "Audit: No generative or differential testing"
---

# Audit: No generative or differential testing

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 2.1 and 4.2. About two thousand lines of generative tests that compared ParticleDB with PostgreSQL (the `compare` workload) and checked each transaction against its own earlier statements (`internal-sim`) found many bugs, often with small reproductions. Later, minor known differences dominated the search and could hide more serious bugs.

### The class of bug

Only hand-picked examples are tested, so combinations of inputs, types and operation orders are never tried.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

No `proptest` or `quickcheck` dependency was found in the `Cargo.toml` files. Natural targets are a model of the event store and projections, wire encode and decode, the query filter, and dedup combined with TTL eviction.

## Relevant files

- `event-sorcerer-wire/src/lib.rs`
- `event-sorcerer-query-graphql/src/filter.rs`

## Overlapping open issues

- `issue-01a2731c-4e0b-7a52-8d17-b3c95f0e6a24-rust-jepsen-replacement.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Run random sequences of publish, upsert, delete, TTL eviction, purge, restart and checkpoint install against a simple in-memory model, and compare every read path with the model.
- Add round-trip property tests for the wire codec and a reference evaluator for the query filter.
- Keep accepted differences out of the search so that they do not hide new ones.

### Documentation

Add `docs/quality-assurance/missing-generative-differential-testing.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/missing-generative-differential-testing.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Parsers, filters and state transitions are checked against a model with generated inputs ([details](docs/quality-assurance/missing-generative-differential-testing.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
