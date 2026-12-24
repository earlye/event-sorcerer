---
description: "Audit: A read returns a different record's data"
---

# Audit: A read returns a different record's data

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.8.9 (issue 67). Reads of key 12 briefly returned nothing and then the value of key 7.

### The class of bug

An index, offset, cache entry or reply is matched to the wrong request or record.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

`es_events` points into bundle bytes by byte range (ADR 0016), the bytes are in files (ADR 0029), and compaction moves them and records their place in `es_bundle_locator` (ADR 0032). A stale offset would return another event's bytes. Reused statement parameters and multiplexed replies are other routes. No instance is known.

## Relevant files

- `docs/adr/0029-hot-bundle-bytes-live-in-files.md`
- `docs/adr/0032-compact-packs-survivors-across-bundles.md`
- `event-sorcerer-sdk/src/storage/bundle_fs.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Give every payload in tests a body that identifies itself, and check on every read that id and body match, during compaction, archive, purge and snapshot install.
- Add that check to the Jepsen workload.

### Documentation

Add `docs/quality-assurance/reads-return-another-records-data.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/reads-return-another-records-data.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] A lookup returns only the record that was asked for ([details](docs/quality-assurance/reads-return-another-records-data.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
