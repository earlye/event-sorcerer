# One multiplexed WebSocket per client, not one per topic

A client holds one WebSocket that carries all of its subscriptions and its publishes. Each
subscription is tagged within that connection. It does not open a socket per topic. This
replaces `vision.md`'s earlier rule that "one subscribe connection is scoped to one topic" (grill
of `issue-019f6923-...-single-multiplexed-websocket-api.md`, 2026-12-03).

The connection is scoped to the instance, not to a group: `GET /ws/v1` carries traffic for every
group that the instance holds (`rafts=`), and each frame names its group. Cursors and ordering
stay per group. A request for a group that the instance doesn't hold is rejected on its own, and
the connection stays open.

The reasons, strongest first:

1. **Friction with proxies and networks at customer sites.** Projects built on event-sorcerer
   may run an on-prem component at customer sites. Those sites put proxies, firewalls and
   connection limits in the path that we don't control. Each extra long-lived connection is one
   more thing for such a network to throttle, cap or drop. One connection per client gives these
   networks as little to interfere with as possible.
2. **Ordering across topics.** Subscribe cursors are positions in the group log, not in each
   topic. One connection can deliver events from several topics in group-log order and resume
   from one cursor. Separate per-topic sockets cannot promise any order between topics.
3. **Fewer handshakes and authorization checks.** Each connection costs a TLS handshake and an
   identity check at the proxy, and the server has to track it.
4. **The SDK already has this shape.** `client-sdk-crate` defines one `Connection` with many
   `Subscription`s on it.

## Considered options

- **One WebSocket per topic** (the earlier design). This is simpler, because frames need no
  subscription tag, and a slow topic cannot hold up the others. It was rejected for the reasons
  above.
- **Server-Sent Events.** SSE was already rejected (`vision.md`, "Subscribing"): it has no
  channel from client to server for ack/nack, and binary payloads would need base64.

## The browser connection limit, challenged

The original motivation was that browsers cap connections per origin and starve clients. That
cap (about 6 per host in Chrome over HTTP/1.1) applies to SSE and long-poll. It does not apply to
WebSockets, which have a separate and much larger cap (roughly 255 per Chrome profile). So
per-topic WebSockets would not starve ordinary requests. The cap still matters in one way:
people routinely keep dozens of tabs open. At about 4 topics per tab, 80 tabs reach 320 sockets
with per-topic sockets and 80 sockets with multiplexing. Leaving as much room as possible before
the browser's cap is a goal, even though hitting the cap is a browser limitation. It is a
supporting reason, not the main one.
