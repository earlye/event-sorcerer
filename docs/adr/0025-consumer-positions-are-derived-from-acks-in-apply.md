# Consumer positions are derived from acks in `apply()`

A consumer's position is kept in the reserved projection
`es.consumers`, one row per consumer UUID. `apply()` maintains it from
acks: when it applies an `ack` that carries `es-consumer`, it looks up
the acked event's group-log position and raises that consumer's row to
it if the position is higher. The position is the highest acked
position, which only moves forward. It is not a contiguous low-water
mark. A nack does not move it. Like `es.acks`, `es.consumers` exists
in every group without being declared.

Settled while grilling durable consumers
(`issues/resolved/resolved-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`,
2026-12-07).

## Rejected alternatives

- **A projector that reads `es.acks` and publishes
  `projection-entry.upserted` rows**, as the health projector does for
  `metrics`. It would log a second event for every ack, it would have
  to run only on the leader, and the position it writes would lag the
  ack. The apply-time handlers for `es.evict`, `topic.created` and
  `group.configured` are the precedent followed instead.
- **A contiguous low-water mark** (the position below which every
  event was acked). The server would have to know which events the
  consumer was meant to see. The topics a consumer reads are not part
  of its identity, so the server cannot know that.

## Consequences

- Acking out of order skips events on resume: a client that acks 10
  before 9 resumes after 10. The client SDK's `notify_to` handles
  events in order, so a caller loses events on resume only if it acks
  an event after leaving an earlier one unacked: by calling `ack()` out
  of order, or by returning `None` or a nack from a `notify_to`
  callback (or calling `nack()`) and then acking a later event.
- An ack followed later by a nack of an earlier event does not move
  the position back. Bringing nacked events back is redelivery's job,
  not resume's.
- The position is log-determined, so every member holds the same row
  after applying the same entries, and a replay rebuilds it.
- An ack that is applied after its event expired or was purged from
  the log finds no position to look up, so it moves nothing, like an
  ack of an event that was never in the log. The consumer resumes
  before that event; delivery is at least once.
