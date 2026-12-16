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
- The bound is the retention knob. Evict-on-ack releases answered
  events promptly, but `send_events` is synchronous, so it does not
  give drain-and-forget: the caller still waits for each answer. A
  larger bound gives local projections, as the admin UI's live views
  want.
- Overflow policy: see "Decisions" below.
- It supplies real `es-positions` entries, valid for the session only.
  Nobody can ever resolve one, because the upstream never dials a
  client.

It must expose the same API as the thin client. The caller picks the
tier when it constructs the client.

## Decisions

Settled in the 2026-12-15 grill. No open questions remain.

- **Location:** inside `event-sorcerer-client-sdk`, behind a new cargo
  feature `apprentice` (on by default). No new dependencies.
- **Publish-side overflow:** unacked published events are never dropped.
  When the window is full of them, the write fails with
  `PublishError::BufferFull`.
- **Receive-side overflow:** events that a registered cursor has not read
  are never evicted. The client stops pulling from the upstream until
  space frees up (backpressure, no loss). Events already read are evicted
  oldest-first. A cursor whose events were evicted gets `Lagged(n)` in its
  stream, `n` being the number of skipped events. (Assumes the
  subscription protocol lets the client pause pulling; verify while
  implementing.)
- **Bound:** two values, `target_bound` and `current_bound`, with no
  default; the constructor takes the initial `target_bound`.
  - If `target_bound > current_bound`, the buffer grows immediately
    (`current_bound = target_bound`).
  - If `target_bound < current_bound`, each eviction reduces
    `current_bound` by 1 instead of freeing a slot, until the two are
    equal. Shrinking is lazy and never drops an unacked or unread event.
  - `target_bound` can be changed at runtime.

## Blocked by

- `issue-019f6761-...-client-sdk-crate.md` (the thin wire client).

## Relevant files

- `vision.md#library-layering-three-crates`,
  `vision.md#replicator-is-a-client-sdk-consumer`,
  `vision.md#upstream-never-dials`
- `docs/adr/0001-event-positions-are-not-links.md`
- `issues/resolved/resolved-019f6761-2ba3-...-causal-tracing-links.md` — where the
  apprentice tier was discovered (2026-09-02/03 Grill Log).

## Grill Log

### 2026-12-15

- Q: Does the ephemeral tier live in `event-sorcerer-client-sdk` or a wrapper crate? — A: Inside `event-sorcerer-client-sdk`, behind a new cargo feature `apprentice` (on by default). Rust's linker drops unreferenced code and no new dependencies are needed, so wire-only users pay no binary-size cost. The feature gives a hard guarantee anyway. No measurement needed.
- Q: Publish-side and receive-side overflow (the two directions)? — A: Publish side fails the write with `BufferFull`. Receive side protects unread events, stops pulling for backpressure, evicts read events oldest-first, and reports `Lagged(n)` to cursors that lost events.
- Q: Should the bound be constant? — A: No. Use `target_bound` and `current_bound`. Raising the target grows the buffer immediately. Lowering it shrinks lazily: each eviction decrements `current_bound` by 1 until it equals the target.
- Q: Do `UnknownGroup` and `Other` refusals keep the event for retry? — A: No. They release the events, as answered; only `Internal` and `Unavailable` refusals leave events in the window for `drain`.
- Q: Keep `PublishError` as `non_exhaustive`? — A: Yes, kept.
- Q: Keep `Windowed::Lagged`? — A: Yes, kept.
- Q: Is it acceptable that a held event delays a queued connection error? — A: Yes, accepted.
- Q: Keep `send_events` synchronous? — A: Yes, for this PR. A background drain is tracked separately in `issues/issue-01a27d22-b84d-71af-b9e6-3f72eb6df661-apprentice-background-drain-and-ack-builders.md`.

## Follow-ups

- `ApprenticeSubscription::ack`, `nack` and `notify_to` send follow-ons and acks straight upstream, bypassing the window: no window entry, no `es-positions` entry from the apprentice's group, no `BufferFull`, no retention for `drain`. An ack can therefore reach the upstream ahead of an earlier failed `send_events`. A background drain and ack/nack as event builders are tracked in `issues/issue-01a27d22-b84d-71af-b9e6-3f72eb6df661-apprentice-background-drain-and-ack-builders.md`.

- The subscription protocol has no way to ask the server to pause a subscription (`vision.md` notes no flow control). The apprentice therefore stops reading its upstream `Subscription` queue when the window has no room, and unread events wait in that queue, which is unbounded memory, instead of being lost. A protocol-level pause or credit scheme would make the backpressure real.
- `Lagged(n)` is reachable only for a cursor that starts after evictions (for example `Apprentice::local_cursor` after answered events were evicted), because a registered cursor's unread events are never evicted.
