# Topic subscribe route

## Context

Build `GET /topics/v1/{group}/{topic}/subscribe`, upgraded to a
WebSocket. ADR 0010
(`docs/adr/0010-topics-and-projection-types-are-one-concept.md`) sets
this path.

This was split out of the events-api issue
(`issues/resolved/resolved-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md`)
during that issue's 2026-12-02 grill. That issue now ships only the
write route (`POST /events/v1/{group}`), its `multipart/mixed`
response, and the reverse-link routes.

The subscribe design is already settled in the events-api issue's
Grill Log:

- **2026-07-16 entry:**
  - The cursor is `?since={index}`, and `?until=` / `?length=` bound
    the stream (whichever is reached first wins).
  - One connection streams history first, then moves to live
    delivery at the high-water mark.
  - Each event is sent as two WebSocket frames: a JSON metadata text
    frame and a binary payload frame.
  - Ack and nack are ordinary events sent back over the same
    connection.
  - The durability of acks is chosen per subscription.
- **2026-09-03 entry:** the metadata frame carries `es-positions` and
  `es-hop-count` instead of a bare `log_index`.
- **Carried-in note (event-bundle mechanism):** cursors live in
  group-log space (the RAFT entry index), not topic space. So a topic
  subscriber's cursor advances when unrelated topics commit.
  `?length=` still counts delivered events.

No WebSocket code exists in `api/src` today.

## Open questions

- `issues/issue-019f6923-6158-79c0-992a-a93467af28e4-single-multiplexed-websocket-api.md`
  may replace the per-topic WebSocket with one multiplexed WebSocket
  per client. Settle that before building this route.
- Live tail: how does a node notify subscribers about newly applied
  entries? This is not designed yet.

## Relevant files

- `issues/resolved/resolved-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` —
  Grill Log entries for 2026-07-16 and 2026-09-03.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` —
  the route path.
- `issues/resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`
  — the `?query=` filter grammar that subscribe filtering defers to.
- `api/src/routes/topics.rs` — existing `/topics/v1` read routes,
  where this route will live.
- `vision.md` — "Subscribing: WebSocket, cursors, and filtering".

## Resolution (2026-12-03)

Superseded by `issues/resolved/resolved-019f6923-6158-79c0-992a-a93467af28e4-single-multiplexed-websocket-api.md`
and `docs/adr/0012-one-multiplexed-websocket-per-client.md`. Subscribing moved to one
multiplexed `GET /ws/v1` per client, carrying MIME documents instead of JSON text frames. The
per-topic route is not built. The settled semantics above (`since`/`until`/`length`, group-log
cursors, history then live tail, ack/nack as published events, `es-positions` and
`es-hop-count` on delivered events) carry over. The live-tail question is answered there:
watch `last_applied` in openraft metrics, then read the store from each cursor.
