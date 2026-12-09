# Topics and projection types are one concept, read under `/topics/v1`

A projection type is a topic. Both are named, addressable destinations
minted by an `{entity}.created` event, and both carry an Atomic-tier
metadata row (name, RBAC). A projection type is registered with
`topic.created { asProjection: true }`; there is no separate
`projection-type.created`. The two differ only in what `apply()` does
with a committed write. An event into an ordinary topic is appended to
the shared event store, `es_events`
(`docs/adr/0004-one-shared-event-store-table-per-group.md`), subject to
event-window TTL. A `projection-entry.upserted` into a projection type
replaces the row for its `es-id` in `{type}_projections`, and a
`projection-entry.deleted` replaces it with a tombstone that readers
never see (`vision.md#projection-tombstones`).

A projection write is therefore an ordinary event, submitted the same
way as any other (`POST /events/v1/{group}`, including `multipart/mixed`
bundles), reusing `es-topic` for the destination and `es-id` for the
entity (`vision.md#projection-writes-are-events`). The separate `PUT`
route for projection writes no longer exists.

That much was recorded in `vision.md` when it surfaced, while grilling
`issue-019f6761-...-projections-api.md`. It left six consequences open,
tracked in `issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md`.
This ADR records how they were settled (grill of 2026-11-29).

1. **Projection writes go through consensus by default.** Before the
   unification, External-tier projection writes were described as
   `PUT`s that skip RAFT consensus entirely. They now go through
   consensus like every other event. Skipping it is a per-projection-type
   opt-out, `consensus: required | bypass`, with `required` the
   default. The opt-out is a fourth Durability axis
   (`vision.md`, "Durability tiers, per topic"). Bypassed writes are the
   one stated exception to "all projection state is apply-visible";
   they are ordered by the same `es-source-index` conditional upsert as
   every other projection write (`vision.md#conditional-ordering-guard`),
   and turso's row-granular MVCC means that concurrent bypassed writes
   to different entities of one type do not contend. A per-write
   opt-out was settled separately, in
   `docs/adr/0024-optional-consensus-lets-each-write-choose.md`: a
   third setting, `consensus: optional`, lets each write choose.
   Amended by
   `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`:
   a bypassed write still goes to the leader, which is the only member
   that stores it through the guard and then pushes the row to the
   followers. Because the leader is the only writer, the guard stays
   correct without MVCC.
2. **An applied `projection-entry.upserted` writes only to
   `{type}_projections`, never to `es_events`.** `es_events` is the
   topic event window, with event-window TTL and point lookup. Writing
   both would store every entry twice and put the copy under the wrong
   TTL. The RAFT log keeps the event until compaction. There is no
   durable upsert history.
3. **A client can subscribe to a projection type.** This is a third
   client pattern, next to Pull and Push+local-projection, and replaces
   neither. The subscriber gets the current rows, then
   `projection-entry.upserted` and `projection-entry.deleted` from the
   live apply tail. Because there is no upsert history (decision 2), a
   subscriber that falls behind gets the current rows again, not every
   intermediate upsert. A `current-rows` document starts every pass of
   the current rows, and `caught-up` ends it unless another
   `current-rows` cuts it short; the rows in between replace the
   subscriber's copy, so a row that is not among them is gone.
   Push+local-projection stays the choice when a client needs source
   events or projector logic: working offline, optimistic updates, or
   a projection the server does not keep.
   Amended by `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`:
   a row that passes its type's TTL is sent as a
   `projection-entry.deleted` too.
   - A `?query=` filter applies to the current rows and to the live
     stream. On each upsert, the server compares the old row and the
     new row against the filter. If the new row matches, it sends
     `upserted`. If the old row matched and the new one does not, it
     sends `projection-entry.left-view`. If neither matches, it sends
     nothing. A delete has no new row: if the old row matched, the
     server sends `projection-entry.deleted`; if it did not, the server
     sends nothing.
   - `projection-entry.left-view` is a delivery-only kind. The server
     creates it per subscriber; it is never written to the log, and
     `apply()` never sees it.
   - Filtering is not a security boundary. "A clinic sees only its own
     patients" is row-level read authorization, which runs before
     filtering and is tracked in
     `issue-01a22ae3-...-row-level-projection-read-authz.md`.
4. **Reads merge under `/topics/v1`.**
   - `GET /topics/v1/{group}/{topic}` reads a collection: a bounded
     page of events for an ordinary topic, or the rows of a projection
     type, filtered by `?query=`.
   - `GET /topics/v1/{group}/{topic}/entry/{id}` reads one entry: an
     event by id, or one projected entity.
   - `GET /topics/v1/{group}/{topic}/subscribe` subscribes.
     **Superseded** by
     `docs/adr/0012-one-multiplexed-websocket-per-client.md`: a client
     subscribes on its one WebSocket, `GET /ws/v1`, and this route was
     never built.
   - Writes stay `POST /events/v1/{group}`, because a write is scoped
     to the group: one bundle can span topics.
   - `/projections/v1` is dropped. Topic metadata needs no route of its
     own, because the `es_topics` registry is itself a projection type
     (ADR 0013). Amended by
     `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`: the
     registry is now `es.topics`, a projection type's name may carry a
     namespace (`ns.name`), and SQL names its table as a quoted
     identifier.
5. **The two TTLs stay independent.** Event-window TTL and projection
   TTL govern different tables (`vision.md#two-ttls`,
   `docs/adr/0005-log-driven-ttl-eviction.md`); unifying the concept
   does not merge them. Amended by
   `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`: the
   projection TTL now turns an expired row into a tombstone instead of
   deleting it, and the type's `tombstoneTtlMillis` deletes the
   tombstone later. Both stay independent of the event TTL. Amended
   by `docs/adr/0023-ttl-expiry-tombstones-an-event.md`: events get
   the same two steps, and every topic, events and projections alike,
   must state both `ttlMillis` and `tombstoneTtlMillis`.
6. **"Topic" stays the umbrella term.** A projection type is a topic
   registered with `asProjection: true`. No new general term is
   introduced.

## Considered Options

- **Bypass as the extreme end of an existing Durability axis** —
  rejected. The existing three axes (`fsync`, quorum-ack-before-read,
  forward-before-consensus) all assume that consensus happens and tune
  how. Skipping consensus is not a point on any of them, so it is a
  new axis.
- **Bypass as the default for External-tier writes** — rejected. It
  was the behaviour of the removed `PUT` route, but consensus is the safer default:
  durable, replicated, and apply-visible. The opt-out exists for the
  projection types where latency matters more.
- **Store upsert history in `es_events` as well** — rejected. It
  doubles storage for every projection write and puts the history
  under event-window TTL, a lifetime that has nothing to do with the
  projection. A subscription served from history would also replay
  every intermediate upsert to a subscriber that only wants current
  state.
- **A synthetic `projection-entry.deleted` when a row stops matching a
  filter** — rejected. The entity still exists, so telling a subscriber
  that it was deleted is false.
- **`projection-entry.hidden` for that case** — rejected. "Hidden"
  reads as redaction or an authorization denial, which is a different
  thing (decision 3).
- **A matching `projection-entry.entered-view`** — not added. A row
  that starts matching is new to the subscriber either way, and
  `upserted` already says everything the subscriber needs.
- **The bare `/{topic}/{id}` form for point reads** — rejected. It
  makes a topic's sub-resources compete with ids: the earlier
  `/events/v1/{group}/subscribe/{topic}` had the same shape as
  `/events/v1/{group}/{topic}/{id}`, so the event with id `x` in a
  topic named `subscribe` could not be addressed. The `/entry/`
  segment gives every sub-resource a fixed name after the topic, and
  it matches the `projection-entry.*` kind names.
- **Keep `/projections/v1` and `/events/v1` reads split** — rejected.
  Once a projection type is a topic, two read prefixes for one concept
  only make a client choose which one to call.
- **A new umbrella term, with "topic" and "projection type" as two
  kinds of it** — rejected. "Topic" already covers both, and a third
  word would add vocabulary without separating anything new.

## Consequences

- The existing read routes in `api` move from
  `/events/v1/:group/:topic[/:id]` to
  `/topics/v1/:group/:topic[/entry/:id]`. The subscribe route, when it
  is built, is `/topics/v1/:group/:topic/subscribe`. (**Superseded** by
  `docs/adr/0012-one-multiplexed-websocket-per-client.md`: subscribing
  is done on `GET /ws/v1` instead.)
- `docs/adr/0004-one-shared-event-store-table-per-group.md` described
  External-tier projection writes as "skipping consensus entirely".
  That is now true only of a projection type that opts out.
- Decisions 2 and 3, and the projection reads of decision 4, are
  built: `apply()` writes `projection-entry.upserted` and
  `projection-entry.deleted` to `{type}_projections` only, under the
  `es-source-index` guard; `GET /topics/v1/{group}/{topic}[/entry/{id}]`
  reads a projection type's rows; and a `/ws/v1` subscription to a
  projection type sends its current rows and then its live writes. The
  `consensus: bypass` opt-out of decision 1 is built as ADR 0020
  describes. Not built: `?query=` filtering with
  `projection-entry.left-view` from decision 3
  (`issue-019f6c0c-...-query-filter-grammar.md`).
