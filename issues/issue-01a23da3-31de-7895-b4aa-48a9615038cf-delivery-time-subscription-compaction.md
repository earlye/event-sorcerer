# Delivery-time compaction for subscriptions

## Context

Split out of the grill of
`issues/resolved/resolved-019f6923-6158-79c0-992a-a93467af28e4-single-multiplexed-websocket-api.md` (2026-12-03).
That issue builds `GET /ws/v1` with an internal per-subscription delivery-stage trait. A stage
sees committed events in log order, with the clock, and may pass, drop or hold events. The
cursor moves past every event that the stage is offered, so an event that it holds or drops is
not read again. A stage may never reorder or invent events, because inventing events is a
projector's job. That issue builds only the topic and whole-group stages. This issue adds
compaction stages that a subscriber requests for itself.

Motivating case: a fleet dashboard follows `vehicle.position` for 5,000 trucks, each reporting
twice a second. A control-room screen wants every update. A phone on a weak link wants at most
one position per truck every 2 seconds. A laptop reconnecting after 10 minutes offline wants each
truck's latest position, not 10 minutes of replay. The log must still hold every report.

A projector can't serve this: it writes one durable output topic at one rate for everyone.
Delivery-time compaction is chosen per subscription, writes nothing, and leaves the log complete.

## Open questions

- Which compaction stages to offer. The server only knows one kind of supersession on its own:
  a newer event with the same `es-id` (projection upsert semantics) replaces an older one.
  "Events in a window that contradict each other" needs domain knowledge, so it would need a
  plugin that understands the event schema.
- The `es-meta-` headers on `subscribe` that request compaction, for example a "latest per
  `es-id`" mode plus a minimum interval.
- Whether a compacting stage replaces `lagged` for a subscription that falls behind, by
  collapsing superseded updates instead of dropping the subscription. This overlaps with
  `vision.md`'s re-sending of current rows to a projection subscriber that falls behind
  (`vision.md#projection-type-subscription`).
- How `es-meta-length` counts when events are dropped (it counts delivered events today).
- Whether stages become a public plugin interface (see the plugin-lifecycle issue).

## Relevant files

- `docs/adr/0012-one-multiplexed-websocket-per-client.md`
- `issues/resolved/resolved-019f6923-6158-79c0-992a-a93467af28e4-single-multiplexed-websocket-api.md` —
  Grill Log, 2026-12-03.

## Grill Log

### 2026-12-25

- Q: How does the server know that two events are about the same thing? The `es-id` idea under
  Open questions does not work, because publishing the same `es-id` twice is rejected as a
  duplicate. — A: The publisher sets `es-compaction-key`. A newer event with the same topic,
  `es-event-kind` and key supersedes an older one (ADR 0036).
- Q: When does the server send the events it holds: in batches, or on a timer per key? — A:
  Batches (ADR 0037). The memory that each subscription needs for its batch is acceptable. Batches
  could later be shared between subscribers, or built as a view by an intermediary if memory
  becomes a problem.
- Q: What happens to history: one batch, sent in full, or the subscriber chooses? — A: The
  subscriber chooses. It can also start with no history, so that trucks appear as they next report,
  or start from a recent time or duration, with that history either batched or in full. One batch
  over years of history was judged too slow to be the only choice.
- Q: How does a subscriber say where to start and what happens to history? — A: `es-meta-since`
  also takes an ISO timestamp, an ISO duration or `now`, besides a log position. A new
  `es-meta-history` takes `compacted` (the default when the subscription batches) or `full`. The
  new `since` values also work without batching.
