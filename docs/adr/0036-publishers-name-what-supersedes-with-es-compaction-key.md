# Publishers name what supersedes what with `es-compaction-key`

A subscriber can ask for fewer events at delivery time, so the server has to know which events a
newer one makes useless to it. The publisher says so, with an `es-compaction-key` header on the
event, for example `es-compaction-key: truck-4711`. A newer event with the same topic,
`es-event-kind` and key supersedes an older one. An event without the header is never superseded.
The log keeps every event either way.

## Considered options

- **Same `es-id`.** This does not work for published events. There `es-id` is the event's
  idempotency key, and a second publish with the same id is rejected as a duplicate.
- **The subscriber names a body field**, such as `body.truckId`. This would work for events that
  are already published, but the server would have to parse every body, and only JSON bodies
  would work.
- **A schema-aware plugin computes the key.** This is the most flexible, but it needs a public
  plugin interface that does not exist.

The publisher's header works with any body format, and the server only compares strings. Either of
the last two could later supply the same key from another source.

## Consequences

- An event does not supersede an older one that is due to expire later than it does. If it did,
  the newer event could expire while a subscriber was disconnected, after the server had already
  dropped the older one, which the log would still hold. Both are sent instead.
- An event that the subscription's query leaves out supersedes nothing.
- An empty `es-compaction-key` counts as no key.
