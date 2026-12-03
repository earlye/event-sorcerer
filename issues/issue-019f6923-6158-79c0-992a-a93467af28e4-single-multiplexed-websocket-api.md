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

> **Updated 2026-11-29:** the subscribe route is now
> `GET /topics/v1/{group}/{topic}/subscribe`, and reads are
> `GET /topics/v1/{group}/{topic}[/entry/{id}]`; publish stays
> `POST /events/v1/{group}`. Projection writes are ordinary events on
> that publish route, and a client can also subscribe to a projection
> type directly. See
> `docs/adr/0010-topics-and-projection-types-are-one-concept.md`.

## Relevant files

- `vision.md` — "API surface" section: current `POST /events/v1/{group}` and `GET`/WebSocket
  `/events/v1/{group}/subscribe` routes.
- `vision.md` — "Client model" section: "Push + local projection" already assumes a WebSocket
  subscribe; this changes publish (currently POST) and possibly projection reads/writes to also
  ride the same connection.

## Grill Log

### 2026-12-03

- Q: Does fixing this issue produce a design change only (vision.md + ADR), or the design plus a
  working multiplexed WebSocket? — A: Design plus a working implementation; this issue takes over
  the build work from `topic-subscribe-route` (`01a23a0e`). The motivation must be recorded and
  challenged: the user recalls Chrome limiting connections and starving clients in early testing,
  possibly in a related project at a prior employer rather than in event-sorcerer itself.
- Q: Keep multiplexing, and on which reasons? (Challenge: Chrome's ~6-per-host cap applies to
  SSE and HTTP/1.1 long-poll, not to WebSockets, which have a separate ~255-per-profile cap.) —
  A: Keep it, for all of these reasons: friction with proxies and networks at customer sites
  (strongest; projects may have on-prem components), ordering across topics in group-log order,
  fewer handshakes and authorization checks, and the SDK's `Connection`/`Subscription` shape. The
  browser cap still counts as a supporting reason, because users keep dozens of tabs open, and
  leaving the most room before the cap is a goal. Recorded in
  `docs/adr/0012-one-multiplexed-websocket-per-client.md`.
- Q: Does one connection cover one group, or every group on the instance? — A: Every group
  the instance holds (`rafts=`). Route `GET /ws/v1`, no group in the path; each frame names its
  group (and subscribes name a topic). Ordering and cursors stay per group; nothing promises order
  between groups. A frame naming a group the instance doesn't hold gets that request rejected and
  the connection stays open. Forwarding to another instance is out of scope.
