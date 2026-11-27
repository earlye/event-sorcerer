# Event point-lookup API

## Context

Spun out of grilling `issue-019f6761-...-causal-tracing-parent-map.md`.
Everything designed so far for reading events (`GET
/events/v1/{group}/subscribe/{topic}?since=...`) is a cursor-based
*range* read, not a point lookup. Walking `es-links` (or any other
client wanting a specific event, e.g. the admin UI's tree-tracing view
following a `physical`/`logical`/`actor` link one hop at a time) needs
the equivalent of what the Projections API already has: `GET
/projections/v1/{group}/{type}/{id}` is a direct point-lookup, distinct
from its own collection-query variant. Events have no symmetric
counterpart yet.

**Deliberately not a server-side graph-walking capability.** Recursive
"follow this chain of links" was considered and rejected — it has no
natural stopping point (unbounded once you let the server auto-follow
chains), and deciding how far to walk and why is presentation/business
logic that belongs in a consumer (the admin UI, or a `client-sdk`
helper), not the core. A client fetches one event, reads its
`es-links`, and decides what to fetch next itself — this issue is only
about making that single fetch possible.

**Depends on `issue-019f6bef-...-global-per-group-event-store.md`**
(renamed/expanded from `event_topic_index`) for the case where a
client only has a bare `es-id` (from a link) and doesn't already know
which topic it's in — that store resolves `id -> topic` first, then
this point-lookup does the actual read. A caller that already knows
both `topic` and `id` (e.g. paging its own subscribed topic) doesn't
need it at all.

## Relevant files

- `issues/issue-019f6761-...-causal-tracing-links.md` — where this
  need surfaced.
- `issues/issue-019f6bef-...-global-per-group-event-store.md` —
  resolves bare-id lookups into a topic for this endpoint to then
  query; also now the home of the "walk forward"/reverse-links
  capability, which may end up exposed alongside this route.
- `vision.md` (API surface section — the existing
  `GET /projections/v1/{group}/{type}/{id}` point-lookup precedent).
- `issues/issue-019f6c82-...-topic-projection-unification-consequences.md`
  — open question of whether this endpoint merges with the Projections
  point-lookup, now that topics and projection types are the same
  underlying concept.

## Next steps

Design work is done (see Grill Log) — remaining work is
implementation, not further grilling.

## Grill Log

### 2026-07-17

- Q: What's the route and response shape? — A: `GET`/`HEAD
  /events/v1/{group}/{topic}/{id}`. `GET` returns the full envelope
  (`es-*` headers plus raw body — the same shape a single-event `POST`
  or subscribe delivery already uses, not a new JSON-wrapped
  representation). `HEAD` returns the same headers with no body — real
  value here, not just HTTP-spec completeness: an event-stream viewer
  can quickly render summary cards (kind, id, links) for many events
  and lazily fetch bodies only on demand. `404` if the event doesn't
  exist, whether never published or already TTL-evicted.
- Q: What about fetching a bounded range/page, not just one event? —
  A: The same route without `{id}` — `GET`/`HEAD
  /events/v1/{group}/{topic}` — with `?since=`/`?until=`/`?length=`
  reusing subscribe's bounding vocabulary, returning a `multipart/mixed`
  bundle (one part per event — full envelope for `GET`, headers-only
  for `HEAD`). No new wire vocabulary at all — this composes three
  already-established mechanisms (bounding params, `multipart/mixed`,
  the `GET`/`HEAD` distinction). Deliberately plain HTTP, not a
  WebSocket upgrade, and deliberately not a replacement for the
  WS-based bounded subscribe: this route is for a client that wants a
  one-shot page and is done (a `curl` call from a shell script, the
  motivating example), where WS-based subscribe is for a client
  wanting history *then* a seamless transition into live tailing in
  one continuous connection — both legitimate, serving different
  intents.

Recorded in `vision.md`'s API surface section. This closes out
`event-point-lookup-api`'s design work.
