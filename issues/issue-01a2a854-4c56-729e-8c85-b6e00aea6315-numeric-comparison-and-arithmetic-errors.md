---
description: "Audit: Numbers compared or computed wrongly"
---

# Audit: Numbers compared or computed wrongly

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.5.1 and 5.2 (issues 58, 63, 80, 19, 87, 88, 86, 49 and 85). `0.0 = 0` was false, `0.90...` appeared equal to 5, adding 0.1 to a large integer lowered it by 4, `1.0 + 1E-39 = 1.0` was true, an ordinary division raised an out-of-range error, `-1 ^ 0` was -1, and integers could not be joined with floats.

### The class of bug

Mixed integer, float and decimal values are converted with loss or compared by representation.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

The filter compares `serde_json::Number` values and offers `_max`, `_min`, `_sum` and `_avg`. Integers above 2 to the power 53, equality of integers and floats, and overflow of sums are the cases to check. I have not checked any of these.

## Relevant files

- `event-sorcerer-query-graphql/src/filter.rs`

## Overlapping open issues

- `issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Property-test every comparison operator against exact arithmetic over `i64`, `u64` and `f64`, including values near 2 to the power 53 and the integer limits.
- Test each aggregate for overflow, empty input and mixed types.

### Documentation

Add `docs/quality-assurance/numeric-comparison-and-arithmetic-errors.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/numeric-comparison-and-arithmetic-errors.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Numeric comparison and aggregation are exact, or their precision limits are documented and tested ([details](docs/quality-assurance/numeric-comparison-and-arithmetic-errors.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
