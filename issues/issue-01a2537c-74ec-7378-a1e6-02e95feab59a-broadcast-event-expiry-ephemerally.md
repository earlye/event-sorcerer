# Tell subscribers when an event expires, with an ephemeral broadcast

## Context

Split out of `issue-01a244a6-bf86-7deb-864b-df62187ca749-event-ttl-tombstones.md`
(grill of 2026-12-07). That issue makes the first TTL turn an event into a
tombstone. The user wants subscribers who care to be told when that happens.

The tombstone cannot tell anyone by itself. It stays at the event's original
log index, and a live subscriber that pages with `read_after` has already
passed that position.

The user wants the notification to be an **ephemeral event**: it is broadcast
to interested subscribers and is never recorded. A stored announcement would
itself need a TTL, and the user wants to avoid that.

This deliberately differs from projections. A projection row's expiry is
announced on the subscription feed as a `projection-entry.deleted`, and
the row's tombstone is stored
(`docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`). The feed
announcement is itself not stored; what events lack is a write path that
carries one.

## Open questions

- Which member sends the broadcast? Every member applies the TTL chunk. Is it
  the leader only, or does each member tell its own WebSocket subscribers?
- A subscriber that is offline while the chunk is applied would see nothing.
  Is that acceptable?
- How does a subscriber say that it cares: through its topic subscription, or
  with an opt-in flag?
- What does the message contain: the expired event's id, its topic, its
  position, the chunk's log index?

## Relevant files

- `event-sorcerer-sdk/src/ttl.rs`: proposes `events.ttl_chunk`
- `event-sorcerer-sdk/src/storage/demux.rs`: `run_events_chunk` applies it
- `api/src/routes/ws.rs`: WebSocket subscribers
- `docs/adr/0005-log-driven-ttl-eviction.md`
- `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`

## Grill Log

### 2026-12-22

- Q: Which member sends the broadcast? — A: Each member tells its own WebSocket subscribers when it applies the TTL chunk, best-effort. A lagging member announces late, and a member that catches up from a checkpoint announces nothing for the skipped chunks.

### 2026-12-23

- Q: Is it acceptable that an offline subscriber never hears about the expiry? — A: Yes. The notice is not recorded and is not replayed on resume.
- Q: How does a subscriber say that it cares? — A: With an opt-in flag on an `events` subscription. The notices cover the same topic, or the whole group, as the subscription. They ignore `es-meta-query`, because an expired event's headers and body are gone once the chunk is applied.
- Q: What does the message contain? — A: One `es-meta-op: event-expired` message per expired event, with `es-meta-sub`, `es-id`, `es-topic`, `es-meta-log-index` and `es-meta-part` (the original position of the event). The log index of the TTL chunk is left out. Only events that were live until this chunk are announced, including `PT0S` events that are deleted without a tombstone.
