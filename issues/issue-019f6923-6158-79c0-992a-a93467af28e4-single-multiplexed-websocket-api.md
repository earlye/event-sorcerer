# Replace SSE/POST with a single multiplexed WebSocket

## Context

SSE and POST are out, WebSockets are in — a single WebSocket, multiplexed, so browser limits on
connections are not problematic.

`vision.md`'s "API surface" section currently documents publish as `POST /events/v1/{group}` and
subscribe as `GET`/WebSocket `/events/v1/{group}/subscribe` — two separate mechanisms. The new
direction: both publish and subscribe (and likely projection reads/writes too) go over one
multiplexed WebSocket connection per client instead, avoiding the browser per-origin connection
limit that would otherwise cap how many concurrent SSE/long-poll streams (e.g. one per topic or
group) a single browser client could hold open.

## Relevant files

- `vision.md` — "API surface" section: current `POST /events/v1/{group}` and `GET`/WebSocket
  `/events/v1/{group}/subscribe` routes.
- `vision.md` — "Client model" section: "Push + local projection" already assumes a WebSocket
  subscribe; this changes publish (currently POST) and possibly projection reads/writes to also
  ride the same connection.
