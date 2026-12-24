---
description: "Audit: Performance claims that tests do not reproduce"
---

# Audit: Performance claims that tests do not reproduce

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 1.1 and 4.6. ParticleDB claimed to be "1087x faster than PostgreSQL" and advertised "159K TPS" next to "Full ACID". Jepsen's tests came nowhere near that speed. The figures did not say which safety settings produced them.

### The class of bug

A speed or scale number is published without the workload, hardware, settings and safety mode that produced it, or it does not reproduce.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

No published benchmark numbers were noticed in `README.md` (not an exhaustive search). `projection_write_bench.rs` is a benchmark that exists. ADR 0009 and ADR 0024 give performance as a reason for design choices without numbers.

## Relevant files

- `README.md`
- `event-sorcerer-sdk/tests/projection_write_bench.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Require that any published number names a benchmark in the repository, the settings (consensus, read mode, node count, fsync behaviour) and the commit.
- Add a CI check for throughput or "times faster" wording in markdown that lacks a link to a benchmark.

### Documentation

Add `docs/quality-assurance/unverifiable-performance-claims.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/unverifiable-performance-claims.md`. Otherwise update that bullet.

```md
- [ ] Performance claims are published only with a reproducible benchmark ([details](docs/quality-assurance/unverifiable-performance-claims.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
