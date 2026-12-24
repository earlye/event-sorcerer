---
description: "Audit: Server sends responses that desynchronise or confuse the client"
---

# Audit: Server sends responses that desynchronise or confuse the client

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 3.2.3 to 3.2.5. Prepared statements failed, probably because the server returned too few or too many messages in the extended query protocol (issue 2). Many queries failed with `Bad value for type long` (issue 83), and some returned result tuples with no field structure (issue 111).

### The class of bug

The protocol state machine drops, duplicates, reorders or mislabels a message, so the client fails or attaches an answer to the wrong request.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

`/ws/v1` multiplexes subscriptions and requests on one socket (ADR 0012), with page reads, expiry notices and checkpoint MIME streams. That is a place where this could happen. No instance is known.

## Relevant files

- `event-sorcerer-wire/src/socket.rs`
- `api/tests/websocket.rs`
- `event-sorcerer-client-sdk/src/connection.rs`
- `event-sorcerer-client-sdk/src/protocol.rs`

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Send pipelined, interleaved, cancelled and malformed requests on one socket and check that each request id gets exactly its own reply, in order where order is promised.
- Fuzz frame decoding on both server and client.
- Test each documented response against its declared content type and headers.

### Documentation

Add `docs/quality-assurance/wire-protocol-state-errors.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/wire-protocol-state-errors.md`. Otherwise update that bullet.

```md
- [ ] Every request gets exactly one well-formed response of the right shape and type ([details](docs/quality-assurance/wire-protocol-state-errors.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
