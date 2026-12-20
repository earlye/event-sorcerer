# Consequences of unifying topics and projection types

## Context

Discovered while grilling `issue-019f6761-...-projections-api.md` —
topics and projection types turn out to be the same underlying
concept (both are named, addressable, `{entity}.created`-minted
destinations with an Atomic-tier metadata projection), differing only
in `apply()`'s demux behavior: append-into-`{topic}_events` (subject
to TTL) vs. upsert-into-`{type}_projections` (replace-by-`es-id`).
This collapses `PUT` entirely — a projection write becomes an ordinary
`POST /events/v1/{group}` with `es-event-kind: projection`, reusing
`es-topic` (which destination) and `es-id` (which entity), including
the same `multipart/mixed` atomic-bundle mechanism events already
have.

This was first captured as a **not-fully-thought-through** insight.
Since then, other issues have renamed the write kind to
`projection-entry.upserted` / `.deleted`, and a projection type is
registered with `topic.created { asProjection: true }`, and
ordinary-topic events go to the group's shared `es_events` table
(ADR 0004), not `{topic}_events`.

## Decisions (grill of 2026-11-29)

1. Projection writes go through consensus by default. Skipping
   consensus is a per-projection-type opt-out
   (`consensus: required | bypass`), a new fourth Durability axis.
   Nothing implements it yet. Bypassed writes are the one exception to "all
   projection state is apply-visible". A per-write opt-out is tracked in
   `issue-01a22ad3-...-per-write-consensus-bypass-opt-out.md`.
2. An applied `projection-entry.upserted` writes only to
   `{type}_projections`, never to `es_events`. There is no durable
   upsert history.
3. A client can subscribe to a projection type (the current rows, then
   live `upserted` / `deleted`). This is a third client pattern next to
   Pull and Push+local-projection. `?query=` filters are compared before
   and after each upsert; a row that stops matching produces
   `projection-entry.left-view`, a delivery-only kind that is never
   logged. A delete whose old row matched sends `deleted`; a delete
   whose old row did not match sends nothing. Row-level read authz is separate from filtering and is
   tracked in `issue-01a22ae3-...-row-level-projection-read-authz.md`.
4. The read routes merge under `/topics/v1`:
   `GET /topics/v1/:group/:topic[/entry/:id]` and
   `GET /topics/v1/:group/:topic/subscribe`. Writes stay
   `POST /events/v1/{group}`. `/projections/v1` is dropped.
5. The two independent TTLs stand as they are.
6. "Topic" stays the umbrella term.

## Fix scope

- Write an ADR that records the unification and these decisions.
- Update vision.md: remove the stale `PUT` text and the
  `es-event-kind: projection` / `projection-delete` names, and add the
  consensus default and opt-out, the third client pattern,
  `left-view`, and the `/topics/v1` routes.
- Update CONTEXT.md: the **Projection** and **Group-topic** entries, a
  new **left-view** entry, and the `PUT` mention in Flagged
  ambiguities.
- Correct ADR 0004's "skipping consensus entirely" wording.
- Rename the existing `/events/v1/:group/:topic[/:id]` read routes in
  `api/src/routes/events.rs` to `/topics/v1/:group/:topic[/entry/:id]`,
  along with their tests and callers.

**The original open consequences, kept for history:**

1. Does External-tier writes' "skip RAFT consensus entirely" (today's
   `PUT` behavior) become a tunable knob (stated preference: default to
   going through consensus, generally preferable for durability, with
   an opt-out for when latency matters more) — and is that opt-out a
   genuinely new axis, or the extreme end of an existing Durability
   tiers axis (the existing three axes — `fsync`, quorum-ack-before-
   read, forward-before-consensus — all assume consensus happens at
   all and tune *how*; skipping consensus entirely is a more extreme
   point not obviously covered by any of them)?

   **Added 2026-09-03, from `resolved-019f76f4-...`'s grill:** whatever
   this resolves to, the consensus-bypassing path is the *only*
   genuinely concurrent, latency-sensitive writer in the storage
   design — two External-tier projectors writing different entities of
   the same projection type happen at once and cannot be made to take
   turns without surrendering the reason the bypass exists. That makes
   turso's MVCC conflict granularity for concurrent same-type upserts
   the load-bearing unverified property here, pinned as claim 1b in
   `resolved-019f76f4-...`. No latency bound is owed to a projector (a
   conflict retries, and `PUT` is an idempotent upsert), so this is a
   throughput ceiling to optimize rather than a contract to honor — but
   it is a real input to how attractive the opt-out actually is.
   **Verified the same day: turso's conflict detection is row-granular**
   (`turso-conformance`, turso `4b59a37`), so concurrent same-type
   projection upserts do *not* contend. The throughput ceiling this
   worried about is not there, which makes the consensus-bypass opt-out
   more attractive rather than less.
2. Does the global per-group event store
   (`issue-019f6bef-...-global-per-group-event-store.md`, renamed/
   expanded from `event_topic_index`) need to resolve projection-type
   destinations too, not just topics, now that a projection write is
   just an event with its own `es-id`?
3. Does a projection type become subscribable the same way a topic is
   (a client watching its own upsert-event-stream directly via `GET
   .../subscribe`, instead of recomputing locally from source events
   per Client model's Push+local-projection pattern) — and if so, does
   that change or duplicate the existing "stay live" story?
4. Does the read API stay split (`GET
   /projections/v1/{group}/{type}/{id}` vs. the event point-lookup API,
   `resolved/resolved-019f6bef-...-event-point-lookup-api.md`) or merge into one,
   now that the underlying storage concept is unified?
5. Does `vision.md`'s TTL section ("two independent things: event
   window TTL vs projection TTL") still hold as stated now that storage
   is unified, or does something need reconciling?
6. Naming: does "topic" remain the right umbrella term for both
   append-only and overwrite destinations, or does a new general term
   make more sense with "topic" and "projection type" as two
   specializations?

## Relevant files

- `vision.md` (Core model > Projections section — the unification
  paragraph just added).
- `issues/resolved/resolved-019f6761-...-projections-api.md` — where this
  surfaced.
- `issues/issue-019f6bef-...-global-per-group-event-store.md`
- `issues/resolved/resolved-019f6bef-...-event-point-lookup-api.md`
- `issues/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
- `issues/resolved-019f67cd-...-per-group-storage-layout.md` —
  Durability tiers axis reconciliation.

## Grill Log

### 2026-11-29

Q (#3) uses the route shape from before Q (#4); see Decisions for the
final routes.

- Q (#1): Do External-tier projection writes still skip consensus? — A:
  No, not by default. Every projection write goes through consensus by
  default. Skipping consensus is a per-projection-type opt-out
  (`consensus: required | bypass`). It is a new, fourth Durability axis,
  not the extreme end of an existing one, because `fsync`, quorum-ack
  and forward-before-consensus all assume consensus happens. Bypassed
  writes are the one stated exception to "all projection state is
  apply-visible"; the `es-source-index` conditional upsert orders them,
  and row-granular MVCC means they don't contend. The design declares
  the opt-out, but nothing builds it now, because no projection write
  path exists yet. Whether to also allow a per-write opt-out is tracked
  separately in `issue-01a22ad3-...-per-write-consensus-bypass-opt-out.md`.
- Q (#2): Does an applied `projection-entry.upserted` also write an
  `es_events` row? — A: No. `apply()` routes it only to
  `{type}_projections`. `es_events` is the topic event window, with
  event-window TTL and point lookup; writing both would store every
  entry twice and put it under the wrong TTL. The raft log keeps the
  event until compaction. Consequence: there is no durable upsert
  history, so any projection subscription (#3) comes from the live
  apply tail, and a subscriber that falls behind gets current state,
  not every intermediate upsert.
- Q (#3): Can a client subscribe to a projection type directly? — A:
  Yes, as a third client pattern next to Pull and Push+local-projection.
  It adds a pattern and replaces neither. It uses the same
  `GET /events/v1/{group}/subscribe/{topic}` route, because a projection
  type is a topic. The subscriber gets the current rows, then
  `projection-entry.upserted` / `.deleted` from the live apply tail; a
  subscriber that falls behind gets the current rows again, not a
  replay.
  Push+local-projection stays the choice when a client needs source
  events or projector logic (offline, optimistic updates, projections
  the server doesn't keep). Nothing is built now.
- Q (#3a): How does subscribe filtering (`?query=`) work over overwrite
  semantics? — A: The filter applies to both the current rows and the
  live stream, compared before and after each write. If the old row matched
  and the new one doesn't, the server sends
  `projection-entry.left-view`. That is a delivery-only kind: the
  server creates it per subscriber, it is never written to the log, and
  `apply()` never sees it. It is not a synthetic `.deleted`, because the
  entity still exists. If the new row matches, the server sends
  `upserted`; there is no `.entered-view`. If neither matches, it sends
  nothing. `.hidden` was rejected because it reads as redaction or an
  authz denial. [Clarified later: the old/new comparison applies to
  upserts. A delete whose old row matched sends `.deleted`; a delete
  whose old row did not match sends nothing.]
- Q (#3b): Is "a clinic sees only its own patients" filtering? — A: No,
  it is row-level authz. Filtering runs after security (df4b) and is
  never a boundary. Row-level projection read authz goes with RBAC as
  optional middleware, tracked in
  `issue-01a22ae3-...-row-level-projection-read-authz.md`.
- Q (#4): Do the read APIs stay split or merge? — A: They merge, under a
  new `/topics/v1` prefix, because "topic" is the umbrella term: reads
  are `GET /topics/v1/:group/:topic` (collection, `?query=` filter) and
  `GET /topics/v1/:group/:topic/entry/:id`, and subscribing is
  `GET /topics/v1/:group/:topic/subscribe`. Writes stay
  `POST /events/v1/{group}`, because a write is scoped to the group (a
  bundle can span topics); you write events and read topics.
  `/projections/v1` is dropped. The `/entry/` segment gives a topic's
  sub-resources fixed names that never compete with an id (today
  `/events/v1/{group}/subscribe/{topic}` has the same shape as
  `/{topic}/{id}`), and it matches the `projection-entry.*` kind names.
  Topic metadata needs no special route: the `topics` registry is
  itself a projection topic. The bare `/:id` form was rejected for the
  ambiguity. The existing `/events/v1/:group/:topic[/:id]` read routes
  are renamed in this fix.
- Q (#5): Does the two-TTL split still hold? — A: Yes, closed as is.
  ADR 0005 and the code keep event-window TTL and projection TTL
  independent.
- Q (#6): Is "topic" still the umbrella term? — A: Yes, closed as is. A
  projection type is a topic registered with
  `topic.created { asProjection: true }`; no new general term.
