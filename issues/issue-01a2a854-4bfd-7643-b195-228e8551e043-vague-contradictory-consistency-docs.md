---
description: "Audit: Consistency guarantees described vaguely and contradictorily"
---

# Audit: Consistency guarantees described vaguely and contradictorily

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 1.1 and 4.4. The documentation, the CLI reference, `particledb start --help` and an unpublished operator guide described the transaction modes with phrases such as "safe under concurrency", "safe for most OLTP" and "Jepsen-safe", disagreed about whether `occ` took locks, and disagreed about the default transaction mode and WAL sync mode. The operator guide omitted G0, confused G1a with G1c, did not mention G-Single for snapshot isolation, and did not mention real-time phenomena such as stale reads for models without real-time order.

### The class of bug

Safety-critical settings are described with informal words instead of a named model and the anomalies that it forbids or allows, and different documents contradict each other.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

Several settings change guarantees: projection `consensus` (required, bypass, optional; ADR 0020 and ADR 0024), `es-read-mode` (ADR 0033), the ephemeral and durable apprentice tiers, and TTL. ADR 0024 and ADR 0030 state guarantees in plain words. Whether `README.md`, CLI help and rustdoc agree with those ADRs is unverified.

## Relevant files

- `docs/adr/0024-optional-consensus-lets-each-write-choose.md`
- `docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`
- `docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`
- `api/src/cli.rs`

## Overlapping open issues

- `issue-01a25185-c208-71ef-b180-316c7aafb572-adr-0014-stale-es-topics-line.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Write one table that lists each setting value, its default, what a write acknowledgement promises and what a read may show, including the allowed anomalies (stale read, divergent members, lost bypassed write).
- Add a test that compares the defaults and help text in code with that table.
- Map every row of the table to a Jepsen check or unit test that would fail if the row were wrong.

### Documentation

Add `docs/quality-assurance/vague-contradictory-consistency-docs.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/vague-contradictory-consistency-docs.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Each consistency setting has one precise, named guarantee, stated the same way everywhere ([details](docs/quality-assurance/vague-contradictory-consistency-docs.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
