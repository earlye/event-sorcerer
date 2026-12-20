# SDK subscription API for in-process projectors

## Context

Raised while re-grilling `metrics-as-events-convention` (2026-12-03).

`event-sorcerer-sdk` has no subscription or callback API. An embedder
that wants to react to new events in its own process cannot register
interest in a topic and be told when events arrive.

`vision.md` assumes that such an API exists. Its In-process projectors
section says that the External tier "needs nothing new" because it is
"just an application using the callback API `event-sorcerer-sdk`
already needs", and the Library layering section describes the SDK as
"function calls, plus callbacks for anything push-shaped (a new event
arriving on a subscribed topic)". Neither exists in code.

Two places work around the gap in the same way: they watch openraft's
metrics channel (`node.raft.metrics()`) for a change to
`last_applied`, and then page through new events with
`node.read_after(topic, cursor, limit)`.

- `api/src/routes/ws.rs` — `Connection::watch` forwards `last_applied`
  changes to the connection, and each subscription pages with
  `read_after` from its own cursor.
- The health projector in `event-sorcerer-sdk-metrics`
  (`metrics-as-events-convention`), which follows the `metrics.samples` topic
  the same way.

The workaround works, but every consumer re-implements the cursor, the
wake-up, the paging and the handling of a stopped raft, and it reads
openraft's metrics struct to learn about application-level progress.

## The work

Design a proper in-process subscription API in `event-sorcerer-sdk`
for embedders and in-process projectors, then move both
`api/src/routes/ws.rs` and the metrics health projector onto it.

Questions to settle:

- Shape: an async `Stream` of events, a callback, or both, and how its
  lifetime is tied to the subscriber (stop on drop).
- Start position and resumption: from a position, from now, or from
  the start of the topic, matching what `read_after` and the
  WebSocket's `es-meta-since` already allow.
- Backpressure and lag: what happens to a subscriber that falls
  behind. `/ws/v1` drops it with a `lagged` error once it passes
  `--subscription-lag-limit`; an in-process projector may prefer to
  page at its own pace.
- What a subscriber sees when its group's raft stops, or when events
  it has not yet read are evicted.
- Whether the API filters by topic only, or also by event kind.

## Related

- `issues/issue-019f6761-b0c8-7cb0-a094-2c4d42777657-client-sdk-crate.md`
  — `Subscription::notifyTo(fn)` is a callback-based subscription, but
  on the client side, over the network. Its idioms (a native `Stream`,
  a callback, a non-blocking poll) may be worth mirroring, but it is a
  different layer.
- `docs/adr/0012-one-multiplexed-websocket-per-client.md` — the
  WebSocket subscription that this API would sit underneath.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — `raft`, `read_after()`,
  `count_after()`.
- `api/src/routes/ws.rs` — `Connection::watch` and the subscription's
  paging.
- `event-sorcerer-sdk-metrics` — the health projector's follow loop.
- `vision.md` — "In-process projectors" and "Library layering".
- `issues/resolved/resolved-019f6761-f077-7d30-9f81-a01008c7b80c-metrics-as-events-convention.md`
  — the grill log entry that deferred this.
