---
description: "Audit: Out-of-range or incompatible input altered instead of rejected"
---

# Audit: Out-of-range or incompatible input altered instead of rejected

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.7.3, 5.2 and 5.3 (issues 7, 11, 56, 61, 34, 32 and 55). Assigning a boolean column to an integer column produced 0, huge integers became 0 or the largest 64-bit value, huge floats became infinity, underflow returned 0, floating-point values divided by zero returned infinity, `real` had double precision, and short fixed-width strings were not padded.

### The class of bug

The system accepts a value that it cannot represent and stores something else.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Numbers, durations, positions and sizes arrive in headers and JSON. Things to look for are `as` casts, `unwrap_or` defaults, overflow of ISO-8601 durations (ADR 0026), large JSON numbers parsed as floats, TTL arithmetic with skewed clocks, and `u64` values stored as signed 64-bit integers.

## Relevant files

- `event-sorcerer-wire/src/duration.rs`
- `event-sorcerer-wire/src/validate.rs`
- `event-sorcerer-sdk/src/ttl.rs`
- `docs/adr/0026-durations-are-iso-8601-and-never-is-null.md`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- For every numeric and duration input, test the maximum, the maximum plus one, negative, zero, fractional, huge exponent and wrong type, and require rejection or exact storage.
- Turn on clippy's cast lints for the wire and storage crates.

### Documentation

Add `docs/quality-assurance/out-of-range-input-silently-altered.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/out-of-range-input-silently-altered.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Invalid input is rejected, never clipped, truncated, converted or zeroed ([details](docs/quality-assurance/out-of-range-input-silently-altered.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
