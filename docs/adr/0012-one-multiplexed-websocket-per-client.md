# One multiplexed WebSocket per client, not one per topic

A client holds one WebSocket that carries all of its subscriptions and its publishes. Each
subscription is tagged within that connection. It does not open a socket per topic. This
replaces `vision.md`'s earlier rule that "one subscribe connection is scoped to one topic" (grill
of `resolved-019f6923-...-single-multiplexed-websocket-api.md`, 2026-12-03).

The connection is scoped to the instance, not to a group: `GET /ws/v1` carries traffic for every
group that the instance holds (`rafts=`), and each message names its group. Cursors and ordering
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

## Wire format: MIME documents in both directions

Each binary WebSocket message holds exactly one MIME document, byte-identical to the documents of
`0011-checkpoints-stream-as-mime-documents.md` (`Content-Length` included), so one parser reads
checkpoints, socket traffic, and POST and GET bodies. The socket carries no text frames, because
a text frame must be valid UTF-8 and event bodies can be arbitrary bytes. Control travels in
headers under the reserved `es-meta-` prefix, which published parts may not carry:
`es-meta-op` names the operation, `es-meta-sub` tags a subscription and `es-meta-req` tags a
publish request (both ids are chosen by the client). A publish document's body is the same
`multipart/mixed` bundle as a POST body, and its `published` reply carries the same body as the
POST response. A `caught-up` document separates a subscription's history from its live tail,
for the same reason that ADR 0011 needs an end document: a live stream never closes. On a
projection subscription, each pass of the current rows starts with a `current-rows` document and
ends with `caught-up`, unless another `current-rows` cuts it short, so that the client can
replace its copy with the rows.

We chose this over JSON text frames paired with binary payload frames, which the earlier
per-topic design used, because it keeps one format everywhere. Browser dev tools can still show
the headers, because they can display a binary message as UTF-8.

## Subscriptions are opt-in, and fan-out is a per-subscription stage

Connecting delivers nothing. A client receives only events from the subscriptions it opened,
after each one's cursor, and only after the event commits and is applied. A subscription names a
group and either one topic or the whole group. The live tail is driven by `last_applied` moving
in openraft's metrics; openraft only orders and applies log entries, so the server then reads
the store from each subscription's cursor.

Which events a subscription receives is decided by a delivery stage, internal to the api crate.
A stage sees committed events in log order, with the clock, and may pass, drop or hold them. The
cursor moves past every event that the stage is offered, so an event that it holds or drops is
not read again. It never reorders or invents events: inventing
events is a projector's job, and keeping that line keeps provenance clear.

A subscriber can ask for **batched delivery** with `es-meta-interval`: the stage holds the events
of each interval and drops those that a later one supersedes by `es-compaction-key`
(`0036-publishers-name-what-supersedes-with-es-compaction-key.md`,
`0037-superseded-events-are-dropped-from-batches.md`). Such a subscription is not dropped with
`lagged` while the server can keep reading events into its next batch and discarding
superseded ones.

<a name="time-until-deadline"></a>
A subscription bounded by a time `until` (`es-meta-until`) ends with `end` at the first event
stamped after `until`, or when the clock of the server that holds the subscription passes `until`
plus a grace period, whichever comes first. When the clock passes that deadline, the server reads
once more, at least up to the `last_applied` of that moment, sends the events stamped at or before
`until`, and then sends `end`. `until` is compared with `es-ingested-at`, which is the leader's
clock reading when it stamps an entry, and that happens before the entry commits. A plain timer
that fired at `until` itself could drop events that belong in the range, in two ways: an entry
stamped just before `until` may still be going through consensus, and the clock of the server that
holds the subscription may run ahead of the leader's. The grace period covers both cases up to its
length. It is set by `--ws-until-grace`
(`EVENT_SORCERER_WS_UNTIL_GRACE`), `PT5S` by default. `PT0S` means no grace period, so the
subscription ends as soon as the clock passes `until`. An event that takes longer than the grace
period to commit, or a clock difference larger than it, can still be missed, and on a quiet
topic `end` arrives one grace period after `until`. We rejected keeping the earlier rule, which
ended the subscription only when an event stamped after `until` arrived and left clients to
apply their own timeout: on a quiet topic that event may never arrive, and a client that waits
for `end` waits forever.

## Publishes on one connection run in order

Publishes on one connection run one at a time, so they commit in the order that the client sent
them. A slow commit does not hold up deliveries, because the publishes run on a task of their
own. A client that needs more throughput can:

- bundle events into one publish, which takes one round trip and is atomic;
- open another connection, with no ordering between the connections;
- use `POST /events/v1/{group}`, which runs requests in parallel, with no ordering between them.

In every case, network round-trip time bounds the throughput. A possible later optimization is
to hand publishes to raft in order without waiting for each one to commit.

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
