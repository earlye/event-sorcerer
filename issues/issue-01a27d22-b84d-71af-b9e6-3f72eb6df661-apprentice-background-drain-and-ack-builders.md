# Apprentice background drain, with ack/nack as event builders

## Context

PR #80 (`issues/resolved/resolved-01a244b0-7971-7622-b45b-82fe0d2e41dd-ephemeral-apprentice-tier.md`)
ships a synchronous ephemeral apprentice. `Apprentice::send_events` in
`event-sorcerer-client-sdk/src/apprentice.rs` appends the events to the
window, sends them upstream, and awaits the upstream's answer before it
returns. The window keeps events until they are answered, so a failed
send leaves its events there for `Apprentice::drain`. The caller is
never decoupled from the upstream.

Two consequences:

- `PublishError::BufferFull` happens only with concurrent sends, or with
  unanswered events left behind by failed sends. A caller that sends one
  bundle at a time and awaits it never sees it. The "drain-and-forget"
  publisher that the bound was meant to serve is not delivered.
- `ApprenticeSubscription::ack`, `nack` and `notify_to` publish directly
  upstream (`apprentice.rs` and `notify_loop` in `connection.rs`). They
  bypass the window: no local copy, no `es-positions` entry from the
  apprentice's group, no `BufferFull`, and no retention for `drain`.

The original design said "publishing appends locally, then drains
upstream". The intent, confirmed in the PR #80 discussion, is a
background drain: the upstream behaves like a subscriber of the local
store. The durable apprentice tier
(`issues/resolved/resolved-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`)
will want the same model, so this should settle the shape before that
tier is built.

The synchronous version was kept for PR #80 because the issue also
required "the same API as the thin client", and the thin client's
`send_events` returns `Published` with the upstream's per-part
outcomes. An early return cannot carry those.

### The race that motivates the ack change

A caller reads event X, calls `send_events([Y, Z])`, and then calls
`ack(X)`. If the send fails with `Unavailable`, Y and Z stay in the
window for `drain`. If the caller then acks X anyway, the ack reaches the
upstream first. X is acked and never redelivered, and its follow-ons Y
and Z are lost. The thin client avoids this with `ack(X, follow_ons)`,
which commits the ack and its follow-ons as one bundle. The apprentice's
ack path does the same upstream, but it does not put the bundle in the
window.

## Work

1. **Background drain.** `send_events` returns after the local append,
   with a local receipt (counter and `es-positions`). A single FIFO
   drainer sends upstream. `BufferFull` becomes the main backpressure.
2. **Ack and nack as event builders.** `ack(x)` and `nack(x)` produce
   `Publishable` event bodies instead of wrapper methods that publish. A
   caller writes `send_events([y, z, ack(x)])` or
   `send_events([e1, e2, nack(x)])`. The ack stays atomic with its
   follow-ons, because it is one bundle. The FIFO drainer guarantees that
   it is sent after earlier sends. `es.acks` events enter the local
   stream.
3. **`notify_to`.** Its callback publishes through the same window path.

## Open questions

- What is the receipt that `send_events` returns?
- How does the caller observe the upstream's outcomes (`Rejected`,
  `Duplicate`, `Unavailable`)? A callback, a stream of outcomes, or
  polling?
- How does that return type differ from the thin client's `Published`,
  and does "same API as the thin client" still hold?
- Making ack and nack builders changes the thin client's public API too.
  Should the thin client change in the same step, or keep a wrapper
  alongside the builders?
- Concurrent callers who start a send and an ack without ordering them
  are still unordered unless the drainer assigns order at append time.
  Is that acceptable?

Grill before implementing.

## Blocked by

- PR #80 merging (the synchronous apprentice tier).

## Relevant files

- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-client-sdk/src/connection.rs`
- `issues/resolved/resolved-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
