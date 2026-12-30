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

## Plan (settled in the grill of 2026-12-29)

In the docs the feature is called **batched delivery**, so that it is not confused with
**Compact**. Everything here is one PR.

- **Compaction key** (ADR 0036). A publisher may put `es-compaction-key` on an event. A newer
  event with the same topic, `es-event-kind` and key supersedes an older one. An event without a
  key is never superseded. The log keeps every event.
- **Turning it on.** `es-meta-interval: <ISO duration>` on an `events` `subscribe`, for a topic or
  a whole group. The server collects events for the interval, drops superseded ones, sends the
  rest in log order and starts again (ADR 0037). The stage never reorders events.
- **Where to start.** `es-meta-since` takes a log position (as today), an ISO timestamp, an ISO
  duration (that far back from now) or `now` (no history). Times compare with `es-ingested-at`.
  The new values also work without batching. When absent, the start is as today.
- **History.** `es-meta-history` is `compacted` (the default when batching) or `full`. `compacted`
  treats the whole history as one batch that ends before `caught-up`. `full` sends the history
  as it is, and batching starts after `caught-up`. Without batching it has no effect on delivery.
- **Batch limit.** The server bounds the size of a batch. A full batch is sent early, so history
  can then carry a key more than once.
- **Slow subscribers.** A batching subscription is not dropped with `lagged` while it can keep
  collecting and discarding. While a batch is being sent, the next one is collected. If a batch
  fills up, the server stops reading until it is sent, and the usual `lagged` rule applies.
- **Cursor safety.** A subscriber that resubscribes from the last position it received must lose
  no compaction key. Check this for `lagged`, `unsubscribe`, disconnect, `until` (the held batch
  is flushed before `end`), `length`, early flushes, and events that share a log entry.
- `es-meta-length` counts the events actually sent.
- `es-meta-interval` on a `projections` subscribe is rejected.
- Delivery stages stay internal. No public plugin interface.
- Update `vision.md`, ADR 0012 and the `ws.rs` module docs to match.

## Relevant files

- `docs/adr/0012-one-multiplexed-websocket-per-client.md`
- `issues/resolved/resolved-019f6923-6158-79c0-992a-a93467af28e4-single-multiplexed-websocket-api.md` —
  Grill Log, 2026-12-03.

## Grill Log

### 2026-12-25

- Q: How does the server know that two events are about the same thing? The `es-id` idea in
  the first draft of this issue does not work, because publishing the same `es-id` twice is rejected as a
  duplicate. — A: The publisher sets `es-compaction-key`. A newer event with the same topic,
  `es-event-kind` and key supersedes an older one (ADR 0036).
### 2026-12-29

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
- Q (final): Is a batching subscriber that cannot keep up dropped with `lagged`? — A: No, while
  superseded events can be discarded. A full batch stops reading, and then the usual rule applies.
  Also agreed: `es-meta-interval`, the name "batched delivery", `es-meta-length` counts sent
  events, no batching for projections, no plugin interface, one PR.
