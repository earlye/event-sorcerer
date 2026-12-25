---
description: "Audit: Detected corruption leads to serving with data missing"
---

# Audit: Detected corruption leads to serving with data missing

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Section 3.9.1 (issue 108). After two single-bit errors in a WAL file, ParticleDB logged a checksum mismatch, replayed only the valid prefix of a sealed segment, continued with later segments, served clients, and had lost acknowledged writes.

### The class of bug

Recovery treats corruption in the middle of a log like a torn tail and continues with a hole.

## How it could arise in event-sorcerer

This comes from a quick look at the code and docs, not from an audit. Check each
statement before relying on it.

State lives in turso database and WAL files, the raft log, bundle files and archive files. A quick read of `bundle_fs.rs` and a search for "checksum" found no checksum on bundle bytes, so a flipped bit in a body may be served unnoticed (unverified). What turso does with a bad WAL frame is unverified; a conformance claim could pin it.

## Relevant files

- `event-sorcerer-sdk/src/storage/bundle_fs.rs`
- `event-sorcerer-sdk/src/storage/log.rs`
- `turso-conformance`
- `jepsen/README.md`

## Overlapping open issues

- `issue-01a28491-e8a0-7361-9f60-ed5de413c054-tombstone-lost-node-data.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Flip bits in and truncate each kind of file (the raft log is the `es_raft_log` table inside the group database), in the middle and at the tail, then restart: the node must refuse to start or report an error and recover from a peer, and must never serve silently shortened or altered history.
- Add file corruption to the Jepsen nemesis, which `jepsen/README.md` says the test currently leaves out.

### Documentation

Add `docs/quality-assurance/corrupt-log-tail-silently-discarded.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Running these steps twice must change nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/corrupt-log-tail-silently-discarded.md`. Otherwise update that bullet, without unticking a box
   that is already `[x]` and still meets the rule below.

```md
- [ ] Detected corruption stops the node or is repaired from peers, and never silently drops acknowledged data ([details](docs/quality-assurance/corrupt-log-tail-silently-discarded.md))
```

Mark it `- [x]` only when every test listed above exists and passes (or is shown
not to apply), and no fix is deferred. Otherwise leave it `- [ ]`, and add to the
bullet a link to the follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
