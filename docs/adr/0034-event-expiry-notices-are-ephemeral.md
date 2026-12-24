# Event expiry notices are ephemeral, per member and best-effort

A subscriber can ask to be told when an event expires. The notice is
never recorded. Each member sends it to its own WebSocket subscribers
when it applies the `events.ttl_chunk`, and it is not replayed to a
subscriber that was away.

Settled while grilling
`issues/resolved/resolved-01a2537c-74ec-7378-a1e6-02e95feab59a-broadcast-event-expiry-ephemerally.md`
(2026-12-23).

## Context

An expired event becomes a tombstone at its original position in the
log. A live subscriber that has already read past that position would
never learn that the event expired. A stored announcement would reach
it, but the announcement would then need a TTL of its own.

## Decision

1. **The notice is not an event.** It is an `es-meta-op:
   event-expired` control document, like `caught-up`. It is in no log
   and no store.
2. **Each member tells its own subscribers**, because every member
   applies the chunk and a subscriber can be connected to any of them
   (ADR 0030).
3. **It is best-effort.** A subscriber misses the notices for what
   expired while it was not subscribed. A lagging member sends them
   late. A member that catches up by installing a checkpoint sends none
   for the chunks that it skips. A subscription that falls too far
   behind the in-memory feed loses the batches that the feed dropped.
4. **A subscriber opts in** with `es-meta-expiries: true` on an
   `events` subscription. The notices cover that subscription's topic,
   or its whole group. They ignore `es-meta-query`, because the chunk
   discards the headers and body that a query reads.

## Considered options

- **Record the notice as an event.** Rejected: it would need its own
  TTL, and its expiry would raise the same question again.
- **Replay expiries from tombstones when a subscriber resumes.**
  Rejected: it turns the notice into a delivery guarantee, and a topic
  whose `tombstoneTtl` is `PT0S` has no tombstones to replay.
- **Only the leader broadcasts.** Rejected: subscribers on followers
  would hear nothing unless the leader forwarded each notice.

## Consequences

A client cannot keep an accurate copy of a topic from these notices
alone. A client that must drop expired data can estimate when each event
expires from its `es-meta-delete-after`, but a TTL recalculation can change
that time.

The apprentices of the client SDK never set `expiries` themselves, and they
ignore meta events, so a notice never removes an event from a window.

Projection rows are different: their expiry is stored as a tombstone
and reaches subscribers as `projection-entry.deleted` (ADR 0018).
