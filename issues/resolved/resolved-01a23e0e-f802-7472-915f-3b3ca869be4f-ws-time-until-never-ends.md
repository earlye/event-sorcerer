# /ws/v1 subscriptions with a time `until` may never end

## Context

Raised by the session that built `/ws/v1` (PR #44, issue
`a93467af28e4-single-multiplexed-websocket-api`). The user asked for the
options to be recorded with no decision made now, so that a future agent or
user who hits the problem can pick one.

A subscription can be bounded by a time `until` (`es-meta-until`). Today the
server sends `end` for it only when an event stamped after `until` arrives.
This copies how the HTTP range read (`GET /topics/v1/{group}/{topic}?until=`)
behaves. On a quiet topic that event may never arrive. The subscription then
stays open, and a client that waits for `end` waits forever.

### Why a plain timer can drop events

`until` is compared against `es-ingested-at`. That is the leader's clock
reading when it stamps an entry, which happens before the entry commits. If
`end` fires on the subscriber's clock at exactly `until`, events that belong in
the range can be dropped in two ways:

- an entry that was stamped just before `until` may still be going through
  consensus;
- the subscriber's clock may run ahead of the leader's.

This affects options 1 and 2 below.

## Decision

Option 1, with the grace period set by `--ws-until-grace-millis` /
`EVENT_SORCERER_WS_UNTIL_GRACE_MILLIS` (default 5000; 0 allowed, which gives
option 2's behaviour). Record the choice and the publish-ordering point in
ADR 0012, in vision.md, and in the `ws.rs` module doc. See the Grill Log.

## Options

1. **Event or timer with a grace period, whichever comes first.** Send `end`
   when an event stamped after `until` arrives (today's behaviour), or when the
   local clock passes `until` plus a grace period, whichever happens first. The
   grace period is a server setting, for example 5 seconds. When the timer
   fires, the server reads once more up to `last_applied`, sends the events
   stamped at or before `until`, and then sends `end`.
   - Cost: on a quiet topic, `end` arrives up to one grace period late.
   - Events can still be missed if one takes longer than the grace period to
     commit, or if the clocks differ by more than the grace period.
   - The session that built the socket recommended this option.
2. **Timer with no grace period.** Simpler than option 1, but it misses
   in-flight events more often, for the reasons above.
3. **Keep today's behaviour.** Document that clients should apply their own
   timeout.

### Implementation notes

- tokio timers are cheap. Adding or cancelling one takes constant time, and
  many timers are fine.
- The connection loop already has timer plumbing for delivery stages
  (`wake_at`, `api/src/routes/ws.rs`). One deadline per connection, the
  earliest across its subscriptions, is enough.
- To cancel a timer, drop the `Sleep` future, or recompute the deadline on the
  next pass of the loop.

## Related: publishes on one connection run one at a time

The user accepted this as-is; it is recorded here so that it is written down
somewhere. Publishes on one `/ws/v1` connection run one at a time, so they
commit in the order sent. A client that needs more throughput can:

- bundle events into one publish (one round trip, and atomic);
- open another connection (no ordering between connections);
- use HTTP `POST /events/v1/{group}` (runs in parallel, unordered).

Network round-trip time bounds throughput in every case. A possible later
optimization is to hand publishes to raft in order without waiting for each
commit.

Neither point is in `docs/adr/0012-one-multiplexed-websocket-per-client.md` or
vision.md yet. The fix records both points in each of them.

## Relevant files

- `api/src/routes/ws.rs` — the subscription bounds (module doc near line 60),
  `UNTIL`, and the `wake_at` timer in the connection loop.
- `docs/adr/0012-one-multiplexed-websocket-per-client.md`
- `vision.md` — has no "Subscribing" heading; the subscription text is spread
  across the document.
- `api/src/cli.rs` — server flags.

## Grill Log

### 2026-12-04

- Q: Which option? — A: Option 1: end on the first of an event stamped after `until` or the local clock passing `until` plus a grace period; on the timer, read once more up to `last_applied`, send events at or before `until`, then `end`.
- Q: How is the grace period set? — A: A clap flag `--ws-until-grace-millis` / `EVENT_SORCERER_WS_UNTIL_GRACE_MILLIS`, default 5000, 0 allowed (gives option 2).
- Q: Where is the decision recorded? — A: In ADR 0012 (a paragraph in the subscriptions section, and a new section on publishes running in order on one connection), in vision.md (one of the first things most people read), and in the `ws.rs` module doc.
