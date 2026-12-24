# Tell subscribers when an event expires, with an ephemeral broadcast

## Context

Split out of `issue-01a244a6-bf86-7deb-864b-df62187ca749-event-ttl-tombstones.md`
(grill of 2026-12-07). That issue makes the first TTL turn an event into a
tombstone. The user wants subscribers who care to be told when that happens.

The tombstone cannot tell anyone by itself. It stays at the event's original
log index, and a live subscriber that pages with `read_after` has already
passed that position. A stored announcement would need a TTL of its own, so the
notice is **ephemeral**: it is sent to interested subscribers and never
recorded. A projection row's expiry differs: it is stored as a tombstone and
reaches the feed as `projection-entry.deleted`
(`docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`).

## Design

Recorded in `docs/adr/0031-event-expiry-notices-are-ephemeral.md`.

- Each member tells its own WebSocket subscribers when it applies the
  `events.ttl_chunk`. Delivery is best-effort.
- An offline subscriber hears nothing later.
- An `events` subscription opts in with `es-meta-expiries: true`. The notices
  cover its topic, or the whole group, and ignore `es-meta-query`.
- One `es-meta-op: event-expired` document for each expired event, with
  `es-meta-sub`, `es-id`, `es-topic`, `es-meta-log-index` and `es-meta-part`.
- Only events that were live until the chunk are announced, including events
  that are deleted without a tombstone because their topic's `tombstoneTtl` is
  `PT0S`.
- The Rust client SDK gets an opt-in and `MetaEvent::EventExpired`. The
  apprentices never opt in by themselves and never remove events from
  their windows.

## Relevant files

- `event-sorcerer-sdk/src/storage/event_store.rs`: `chunk` returns the expired events
- `event-sorcerer-sdk/src/storage/state_machine.rs`: the in-memory feed
- `api/src/routes/ws.rs`: the subscription and the notice
- `event-sorcerer-wire/src/socket.rs`: the wire names
- `event-sorcerer-client-sdk/src/event.rs`: `MetaEvent::EventExpired`

## Grill Log

### 2026-12-22

- Q: Which member sends the broadcast? — A: Each member tells its own WebSocket subscribers when it applies the TTL chunk, best-effort. A lagging member announces late, and a member that catches up from a checkpoint announces nothing for the skipped chunks.

### 2026-12-23

- Q: Is it acceptable that an offline subscriber never hears about the expiry? — A: Yes. The notice is not recorded and is not replayed on resume.
- Q: How does a subscriber say that it cares? — A: With an opt-in flag on an `events` subscription. The notices cover the same topic, or the whole group, as the subscription. They ignore `es-meta-query`, because an expired event's headers and body are gone once the chunk is applied.
- Q: What does the message contain? — A: One `es-meta-op: event-expired` message per expired event, with `es-meta-sub`, `es-id`, `es-topic`, `es-meta-log-index` and `es-meta-part` (the original position of the event). The log index of the TTL chunk is left out. Only events that were live until this chunk are announced, including events that are deleted without a tombstone because their topic's `tombstoneTtl` is `PT0S`.
- Q: How much should the Rust client SDK expose? — A: An opt-in on event subscriptions and a `MetaEvent::EventExpired { id, topic, index, part }` variant. The apprentices never opt in by themselves and never remove events from their windows.
