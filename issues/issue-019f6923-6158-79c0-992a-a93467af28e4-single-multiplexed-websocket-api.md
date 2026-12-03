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

## Decided plan (grill of 2026-12-03)

The 2026-11-29 note above is superseded where it gives a per-topic subscribe route. The decision
and its reasons are in `docs/adr/0012-one-multiplexed-websocket-per-client.md`.

**Build:**

- `GET /ws/v1`, upgraded to a WebSocket (axum's `ws` feature). One connection per client per
  instance, covering every group that the instance holds. A request for a group that the
  instance doesn't hold is rejected with `error`; the connection stays open.
- Wire format: each binary WebSocket message is one MIME document, byte-identical to an ADR 0011
  document (`Content-Length` kept). No text frames. Control headers use the reserved `es-meta-`
  prefix: `es-meta-op`, `es-meta-sub`, `es-meta-req`, `es-meta-group`, `es-meta-topic`,
  `es-meta-since`, `es-meta-since-part`, `es-meta-until`, `es-meta-length`.
  - Client ops: `subscribe` (no `es-meta-topic` means the whole group), `unsubscribe`,
    `publish` (body is the same `multipart/mixed` bundle as a POST body).
  - Server ops: event documents (ADR 0011 event shape plus `es-meta-sub`; they carry
    `es-positions` and `es-hop-count`), `published` (body is the same `multipart/mixed` response
    as POST), `caught-up`, `end`, `error` (ends only the subscription or request it names).
- Publishing goes through `Node::submit`, with `max_bundle_bytes` applied per message.
- Subscriptions: cursors are group-log positions; `since`/`until`/`length` as settled in the
  events-api grill (whichever bound is reached first wins; `length` counts delivered events).
  History is read lazily; `caught-up` marks the start of the live tail; `end` closes a bounded
  subscription; a subscription that falls more than N events behind gets `error` code `lagged`
  with its last delivered position (`es-meta-log-index` and `es-meta-part`) and is dropped.
  The client resumes with both, as `es-meta-since` and `es-meta-since-part`; `since` alone
  would skip the rest of a multi-part entry. (`es-meta-since-part` was added in self-review;
  the grill answer below that says "resubscribes with `since`" predates it.)
- Live tail: driven by openraft's metrics channel (`last_applied`), then a store read from each
  subscription's cursor.
- Fan-out: an internal per-subscription delivery-stage trait. Stages see committed events in
  log order with the clock, and may pass, drop or hold events (advancing the cursor past dropped
  ones), but never reorder or invent them. Built-in stages: one topic, and whole group. Include
  the timer plumbing that a holding stage needs.
- Integration tests in `api/tests` (CI runs them).
- Docs: rewrite `vision.md`'s API surface, Subscribing, Client model and library layering
  sections to match ADR 0012; remove the per-topic subscribe route from `vision.md` and from ADR
  0010's route list (ADR 0010 keeps its text and gains a pointer to ADR 0012); update the
  references in `client-sdk-crate` and `admin-ui-crate-scaffold`.

**Out of scope:** authorization (none exists yet); forwarding to another instance; re-sending
current rows to projection subscribers that fall behind; shared read-ahead; compaction stages
(tracked separately); removing any existing route (retire-client-routes owns that).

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
- Q: Do `POST /events/v1/{group}` and the plain-HTTP `GET /topics/v1/...` reads stay? — A: Yes.
  The socket is an additional channel for publishing and the only channel for subscribing.
  Retiring existing routes belongs to the retire-client-routes issue, not this one. The
  never-built per-topic `/topics/v1/{group}/{topic}/subscribe` route is removed from the docs.
- Q: How are messages framed and tagged on the shared socket? — A: MIME document sequences in
  both directions (the reuse that ADR 0011 anticipated), not JSON text frames. Each binary
  WebSocket message is exactly one MIME document, byte-identical to an ADR 0011 document
  (`Content-Length` kept). No text frames, because event bodies can be arbitrary bytes. Control
  lives in reserved `es-meta-` headers: `es-meta-op`, `es-meta-sub` (client-chosen subscription
  id), `es-meta-req` (client-chosen publish request id), `es-meta-group`, `es-meta-topic`, and
  optional `es-meta-since` / `es-meta-until` / `es-meta-length`. Ops — client: `subscribe`,
  `unsubscribe`, `publish` (body is the POST `multipart/mixed` bundle). Server: event documents
  (ADR 0011 shape plus `es-meta-sub`), `published` (body is the POST `multipart/mixed` response),
  `caught-up` (history done, live tail begins), `end` (bounded subscription finished), `error`
  (ends only the subscription or request it names). Browser dev tools can show binary messages
  as UTF-8, so the headers stay readable.
- Q: What happens when a client reads more slowly than events arrive? — A: History is read
  lazily, as fast as the socket drains. Each subscription's live tail has a bounded buffer; past
  N events behind (a server setting) the server sends `error` code `lagged` with the last
  delivered position and drops only that subscription; the client resubscribes with `since`. No
  protocol-level flow control beyond TCP; `max_bundle_bytes` limits each publish message. A
  shared read-ahead buffer for many concurrent subscribers to one topic (the render-farm case)
  is out of scope: turso's page cache and the OS file cache absorb repeated reads, the plain-HTTP
  range reads can sit behind an ordinary HTTP cache, and such assets are likely referenced from
  events (as in git and LFS) rather than carried in them. It would not change the wire format.
- Q: How does the server learn that new events committed, to feed live tails? — A: openraft
  only orders and applies log entries; it has no events or subscriptions. Watch openraft's
  metrics channel for `last_applied` moving, then read the store from each subscription's
  cursor. No new hook in `apply()`.
- Q: What happens to `topic-subscribe-route` (`01a23a0e`), and what does this issue build? —
  A: Fold it in and move it to `issues/resolved/` as superseded. Its settled parts carry over
  (`since`/`until`/`length`, group-log cursors, history then live tail, ack/nack as published
  events). Build list and out-of-scope list are in "Decided plan" above.
- Q: Does connecting to `/ws/v1` deliver every published event? — A: No. Only events in topics
  the client sent `subscribe` for, after each subscription's cursor, and only after commit and
  apply. A publisher sees its own events only if it is subscribed. Added: a whole-group
  subscription (a `subscribe` with no `es-meta-topic`) is in scope, for debugging and for
  cases where per-topic routing isn't worth the effort. The fan-out must be pluggable.
- Q: What does the pluggable fan-out trait look like? — A: A per-subscription delivery stage
  that receives committed events in log order, with the clock, and may pass, drop (superseded),
  or hold (timer, for debouncing) events, advancing the cursor past dropped ones. It may never
  reorder or invent events; inventing events is a projector's job. Motivating case: delivery-time
  compaction that each subscriber requests for itself, such as a phone wanting at most one
  position per truck every 2s while a control room wants every update, with the log staying
  complete. Only the topic and whole-group stages and the timer plumbing are built here. The
  compaction stages are a separate issue
  (`issue-01a23da3-...-delivery-time-subscription-compaction.md`). The trait is internal to the
  api crate; a public plugin interface belongs with plugin-lifecycle.
