# Ephemeral apprentice tier for client-sdk

## Context

Split out of `client-sdk-crate` on 2026-12-04. That issue builds only
the thin wire client: `connect`, `send_events`, `subscribe`, the
`Event` builder, and ack/nack. It keeps no local stream and supplies no
`es-positions` entry.

This issue adds the ephemeral apprentice on top of it. An ephemeral
apprentice is a client that keeps an in-memory local stream, so it acts
as a session-scoped single-voter group of its own. The full design is
in the "Two tiers: thin client and apprentice" section of the
`client-sdk-crate` issue (`issue-019f6761-b0c8-...-client-sdk-crate.md`; `issues/resolved/resolved-019f6761-b0c8-...` once it closes). The design:

- The local stream is an in-memory bounded window that holds both
  published and received events, read by cursor.
- It has a session-scoped, self-minted UUIDv7 group id and a monotonic
  counter. The counter is independent of the position in the array, so
  positions never repeat after eviction.
- Publishing appends locally, then drains upstream. An event is dropped
  on ack, never on send.
- The bound is the retention knob. Evict-on-ack gives drain-and-forget
  for high-rate publishers. A larger bound gives local projections, as
  the admin UI's live views want.
- Overflow needs a stated policy (drop-oldest, drop-newest, or fail the
  write), and the application must be able to observe it.
- It supplies real `es-positions` entries, valid for the session only.
  Nobody can ever resolve one, because the upstream never dials a
  client.

It must expose the same API as the thin client. The caller picks the
tier when it constructs the client.

## Open questions

- The default overflow policy, and how overflow is reported.
- Whether this lives in `client-sdk` itself or in a separate crate that
  wraps it.

## Blocked by

- `issue-019f6761-...-client-sdk-crate.md` (the thin wire client).

## Relevant files

- `vision.md#library-layering-three-crates`,
  `vision.md#replicator-is-a-client-sdk-consumer`,
  `vision.md#upstream-never-dials`
- `docs/adr/0001-event-positions-are-not-links.md`
- `issues/resolved/resolved-019f6761-2ba3-...-causal-tracing-links.md` — where the
  apprentice tier was discovered (2026-09-02/03 Grill Log).
