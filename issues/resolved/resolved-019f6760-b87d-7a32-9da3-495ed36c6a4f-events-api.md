# Events API

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md"). vision.md's API surface
section specifies:

- `POST /events/v1/{group}` — publish an event into a topic hosted by
  `{group}`. Caller supplies event type, payload, and identity (for
  idempotency); the service assigns the RAFT-log-ordered sequence.
- `GET`/WebSocket `/events/v1/{group}/subscribe` — subscribe to the
  event stream (filterable by type), for both projectors and clients
  running local projections.

Today, `api/src/routes/client.rs` only has a toy harness: `POST
/client/write` (raw `Vec<u8>` payload, no event type/identity/topic
concept) and `GET /client/read` (polling, no subscribe/WebSocket, no
filtering) — explicitly called out in that file's own doc comment as
"this milestone's toy state machine has no real event-subscribe
feature yet."

Depends on multi-group instantiation & routing (sibling blocker issue,
`issue-019f6760-...-multi-group-instantiation-routing.md`) existing
first, since every route here is `{group}`-scoped.

Per-topic storage (how a published event actually gets demuxed into a
durable, TTL-governed table) is designed in
`resolved-019f67cd-...-per-group-storage-layout.md` — this issue owns the
wire-level event shape (type, payload, identity, topic tag); that one
owns where it's stored.

This is one of several sibling blocker issues spun out from the
admin-UI grill (groups/topics, events API, causal-tracing parent map,
projections API, `client-sdk` crate, metrics-as-events convention,
minimal admin-scoped authz) — these may get consolidated as that grill
continues.

## Carried in from grilling `resolved-019f8c19-...-event-bundle-mechanism.md` (2026-09-03..11)

**Subscribe cursors now live in group-log space, not topic space.** An
event's address is `(group, index, part)` where `index` is the RAFT
entry index — deliberately not an ordinal within the topic. So a topic
subscriber's cursor advances when unrelated topics commit, and it
cannot count how many events *in its own topic* it skipped. This
issue's `?since=`/`?until=`/`?length=` semantics need to say so
explicitly; `?length=` still counts delivered events.

**The publish response is `multipart/mixed` in both atomicity modes** —
one part per submitted part, carrying outcome plus assigned position.
Event-at-a-time validation needs it to report which parts landed;
bundle-at-a-time needs it too, since the caller wants each event's
position. Composes with the range-read route that already returns
multipart.

**`es-atomic: true|false` (default `true`) replaces vision.md's
`atomic`/`lenient` demux policy**, and is accepted **only on the outer
message** (the multipart wrapper) — never on a part. A part carrying it
is a Gate 1 rejection rather than a silently-ignored header, so a
caller who thinks they set per-part atomicity finds out.

**Wire element rename:** `es-positions` entries become
`{group, index, part, topic, observed-at, group-observed-at}` — `part`
is new, and the bare `index` in this issue's settled header set is now
the RAFT entry index rather than anything topic-scoped. See `CONTEXT.md`
(Bundle, Event position).

**Validation splits across two gates**, which this issue's route
handlers will implement: Gate 1 pre-propose on the leader (MIME parses,
required headers present, `es-links`/`es-positions` parse,
percent-decoding, size cap) returning 400 with nothing logged; Gate 2
at apply time on every replica (dedup, topic, authz). Full rationale in
`resolved-019f8c19-...-event-bundle-mechanism.md`.

## Reverse-link routes

This issue owns two reverse-link routes, because it owns `/events/v1`
and the `multipart/mixed` response. They moved here from
`issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
on 2026-11-25:

- `GET /events/v1/{group}/{topic}/{id}/links/{key}` — the events that
  link to `{id}` under one link key.
- `GET /events/v1/{group}/{topic}/{id}/links` — the events that link to
  `{id}` under any key.

> **Updated 2026-11-29:** `/events/v1` now holds only the write route,
> `POST /events/v1/{group}`. Reads moved to `/topics/v1`: point lookup
> is `GET /topics/v1/{group}/{topic}/entry/{id}`, range reads are
> `GET /topics/v1/{group}/{topic}`, and subscribe is
> `GET /topics/v1/{group}/{topic}/subscribe`
> (`docs/adr/0010-topics-and-projection-types-are-one-concept.md`). The
> two reverse-link routes above are reads of one entry, so they belong
> under `/topics/v1/{group}/{topic}/entry/{id}/links[/{key}]`; that
> spelling follows from the ADR but was not itself grilled. The Grill
> Log below keeps the older `/events/v1/.../subscribe/{topic}` form.

Both return a `multipart/mixed` bundle of the matching source events.
Every part carries an `es-link-key` header naming the key it matched
under, on both routes (redundant on the single-key route, but it lets
`es-event-card` render either route's result the same way). There is no
separate list-of-keys part, since the keys are the distinct
`es-link-key` values already present. Zero results is an empty bundle.

Both routes call `event_store::links_to(conn, target_id, link_key)`,
which the global-store issue adds over its `link_edges` table. It
returns `(link_key, StoredEvent)` pairs in position order. A link whose
target was missing when the source event was applied has no edge, so it
never appears in either route's result.

## Relevant files

- `vision.md` (API surface section) — the target route shapes.
- `vision.md` (Carrying causal-tracing metadata over the wire;
  Subscribing: WebSocket, cursors, and filtering; Atomic multi-event
  bundles: `multipart/mixed`, ack/nack as an event) — the full wire
  design resolved by this grill.
- `vision.md` (Durability tiers, per topic) — per-subscription
  ack-durability knob.
- `standards.md` (Wire header namespace: `es-` prefix).
- `issues/issue-019f6c0c-...-query-filter-grammar.md` — the
  `?query=` filtering grammar this issue's subscribe filtering defers
  to, deliberately left as a placeholder for now.
- `api/src/routes/client.rs` — current toy write/read harness to be
  replaced/superseded.

## Next steps

Scope was settled in the 2026-12-02 grill. Most of the publish path
already exists behind `POST /client/{group}/write`: the bundle codec
(`event-sorcerer-sdk/src/bundle/mod.rs`), Gate 1
(`bundle/validate.rs`), Gate 2 dedup (`storage/demux.rs`), and
`event_store::links_to`. The work for this issue is:

1. Move the body of `client::write` into a shared function, and add
   `POST /events/v1/{group}` beside `/client/{group}/write`, with the
   same allow-list, body limit, and gates.
2. Have `/events/v1` answer with the `multipart/mixed` response that
   the 2026-12-02 log describes (`es-id`, `es-outcome`, `es-reason`,
   `es-positions`, and the duplicate lookup with its
   `es-get-duplicate-position: false` opt-out).
3. Tighten Gate 1 so that it checks every `es-positions` element for
   all six fields.
4. Add a `links_to` method on the node, and the two reverse-link
   routes under `/topics/v1/{group}/{topic}/entry/{id}/links[/{key}]`.

Out of scope:
- Subscribe, tracked in
  `issue-01a23a0e-11ab-7312-9e35-61a8325e42c6-topic-subscribe-route.md`.
- Gate 2 topic-exists and authz checks, which wait on the
  topic-registry and minimal-admin-scoped-authz issues.
- Retiring `/client/*`, which gets its own cleanup issue.

## Grill Log

### 2026-07-15

- Q: Bootstrapping — does every published event require an
  already-existing topic, and if so how does the very first topic get
  created? — A: `topic` is always required, never optional. A
  group's own id is its own topic (the group-topic), which trivially
  exists the moment the group does. Control-plane events
  (`topic.created`, `topic.renamed`, and projection-type equivalents)
  publish into the group-topic — no chicken-and-egg, no reserved
  magic topic id needed. This also gives a free query pattern:
  `topic=groupid AND event-kind=topic.created` is a group's full
  topic-creation history; `topic=groupid AND event-kind LIKE
  'topic.%'` is its full topic-lifecycle history.
- Q: What does the new `AppRequest`/event shape look like? — A:
  Header-carried (per `vision.md`'s already-chosen wire encoding, not
  a JSON envelope): `event-kind`, `id` (opaque identity/idempotency
  key), `topic` (required), `parent-{view}` (one per causal-tracing
  map entry, each optional), plus a raw `body` payload. Recorded in
  `vision.md`'s Carrying causal-tracing metadata over the wire
  section.
- Q: General entity-creation convention? — A: For `{entity}.created`
  events, the event's own `id` *is* the created entity's id (a
  `topic.created` event's id is the new topic's id, etc.) — strictly
  enforced for event-sorcerer's own control-plane entities, merely
  suggested (unenforceable) for application-defined ones. Recorded in
  `vision.md`'s Causal tracing section.
- Q: How does the causal-tracing parent map (a `map<string, id>`,
  per Core model) fit into a header scheme? — A: Already answered by
  `vision.md`'s existing "one header per parent-map entry" decision —
  `parent-physical`, `parent-logical`, `parent-replica-origin`, etc.,
  each independently optional.
- Q: Should `parent-physical` always point at the group, for
  `topic.created`, to make "show me topic history" queryable? — A:
  No — that query is already free via `topic=groupid` (see above), so
  `parent-physical`/`parent-logical` stay free to carry genuine
  causal information (or be absent) rather than being overloaded for
  a query-convenience role they don't need to serve. If applications
  want topics to form trees, that's an opt-in use of `parent-logical`,
  not a event-sorcerer-enforced rule.
- Q: Does an acting identity (user/role) belong in the parent map? —
  A: Yes, as its own named view (e.g. `parent-actor`) — actors/roles
  are themselves entities created by events (per the entity-creation
  convention above), so a reference to "who caused this" is an
  ordinary event id, the same reference type as every other parent-map
  entry. It records *attribution* rather than *causation*, which the
  admin UI's causal-tracing view will likely want to render distinctly
  even though it's stored identically. Open follow-on: whether "parent
  map" is still the right name for a structure that now spans both
  (see `vision.md`'s `4b7f` open note, possibly renaming to `edges`).
- Q: Follow-on — is "parent map" the right name, and is
  one-header-per-entry the right wire encoding? — A: Renamed to
  **`links`**, and revised to **one header, JSON-object-valued**
  (`links: {"physical": "...", "actor": "...", ...}`), not one header
  per link name. Reasoning: link names are open-ended/
  application-definable, but HTTP header *names* only tolerate a
  narrow token charset — an arbitrary link name can't safely become
  part of a header name. A JSON object's keys handle arbitrary Unicode
  natively via `\uXXXX` escaping, so this also eliminates the need for
  a separate percent-encoding pass on this field. All prior mentions
  of "parent map"/`parent-{view}` in this log and in `vision.md` are
  superseded by `links`/`links: {...}`.

<a name="dedup-against-live-event-rows"></a>
- Q: Idempotency — how is a duplicate publish (same `id`) detected and
  handled? — A: Not against `raft_events` — against the target
  topic's own `{topic-id}_events` table, whose retention matches that
  topic's own TTL rather than RAFT's independent compaction cadence.
  Mechanism: `id` is `UNIQUE` on `{topic-id}_events`; `apply()` inserts
  via `INSERT ... ON CONFLICT (id) DO NOTHING RETURNING log_index`
  when demuxing from `raft_events` (verified via turso's own
  `COMPAT.md` that both upsert syntax and `RETURNING` are supported —
  not assumed). Zero rows returned means a duplicate; the HTTP
  response resolves to whichever `log_index` is canonical (queried if
  needed), so racing duplicate submitters converge on the same answer
  rather than each reporting their own commit's position. `raft_events`
  itself gets **no** dedup logic — RAFT's own safety model requires
  log storage to be an unconditional append target, so uniqueness
  enforcement living only in `apply()`/the topic table (not the log)
  is required, not just simpler. **Consequence not visible when
  this was decided:** choosing live event rows as the dedup substrate
  makes eviction's timing a replicated concern. The verdict turns on
  whether an expired row is still present, so a member evicting on its
  own clock rather than at a known log index can report `Applied`
  where another reports `Duplicate`. Eviction is correspondingly
  promoted to an ordered, log-driven operation — see
  `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.
  The substrate choice itself stands; what it requires is that the
  substrate change deterministically. Validation (topic exists, structural
  well-formedness) happens pre-commit at the API layer, using the
  already-consistent Atomic-tier topic-metadata projection; dedup
  happens post-commit, only in `apply()`. Residual, unverified: does
  turso's still-experimental `BEGIN CONCURRENT` correctly enforce a
  `UNIQUE` constraint across two concurrently-committing transactions
  inserting the same `id`? Flag for empirical testing once there's
  code, not assumed either way.
- Q: Does unconditional `raft_events` acceptance make replaying the
  same event a cheap DoS vector? — A: Yes, genuinely — dedup only
  runs after the expensive part (a full RAFT commit) has already
  happened, so replaying one `id` in a tight loop still burns commit
  capacity per replay. Mitigations (rate limiting per identity;
  anomaly-detection-driven revocation, itself just another subscriber
  publishing an ordinary `actor.suspended` event) are deliberately
  **deferred**, not built as part of this issue — tracked in
  `issue-019f68f4-...-publish-path-abuse-mitigation.md`. A narrower,
  still-unresolved detail from that discussion: whether a best-effort,
  in-memory "ids in flight" set on the leader (short-circuiting a
  same-`id` burst faster than one commit round-trip) belongs in this
  issue's own scope or is deferred alongside the other two.
- Q: Subscribe/filtering semantics — not yet resolved; queued for the
  next grill session on this issue.

### 2026-07-16

- Q: Transport for subscribe — WebSocket or Server-Sent Events? — A:
  WebSocket, after seriously considering and rejecting SSE. SSE has no
  client-to-server channel at all, but ack/nack (Event handlers) needs
  to travel the *same* connection as delivery; and SSE is
  UTF-8-text-only, forcing base64 on every payload (~33% overhead),
  which WebSocket's binary frames avoid. Recorded in `vision.md`'s new
  "Subscribing: WebSocket, cursors, and filtering" section.
- Q: What does `GET .../subscribe` actually mean/return? — A: Cursor-
  based, scoped to one topic: `GET /events/v1/{group}/subscribe/{topic}
  ?since={log_index}` (upgraded to WS) streams history after `since`,
  then transitions to live delivery at the high-water mark, over one
  connection — no separate paged-GET-then-WS-tail split. Optional
  `until={log_index|iso-timestamp}`/`length={n}` bound the stream
  (first one reached wins) for one-shot bounded reads without a
  separate non-WS path. No automatic reconnect-resume (unlike SSE's
  `Last-Event-ID`) — the client tracks its own last-seen `log_index`
  and passes it as `since` on reconnect.
- Q: What does "filterable by type" mean concretely? — A: Reuses the
  Projections API's GraphQL-selection-set-derived `?query=` syntax
  (`c745`) rather than a new grammar — one filter implementation for
  both read paths; exact grammar owned wherever `?query=` itself gets
  fully specified (`projections-api`), not duplicated here.
- Q: Per-event wire shape over WS? — A: Two frames per event, not a
  JSON envelope: one text frame (JSON metadata: `es-event-kind`,
  `es-id`, `es-topic`, `es-links`, `log_index`), one binary frame (raw
  payload) — leaning on WS's own frame boundaries, no custom
  length-prefixed packing format needed.
- Q: What does an ack/nack message (with follow-on events) look like?
  — A: Fully unified with plain publish via a new mechanism —
  **`Content-Type: multipart/mixed` bundles**, valid identically as a
  `POST` body or a WS message payload (one parser/generator for both
  transports). A bare ack/nack (no follow-ons) is just a single event
  with `es-event-kind: ack|nack` — no multipart wrapper needed at all.
  An ack/nack with follow-ons is a bundle whose first part is the
  ack/nack event and whose remaining parts are the follow-on events,
  each a complete independent envelope (own `es-topic`, since a
  follow-on can target a different topic than the triggering event).
  The acked event is referenced via an `es-links` entry (e.g. `acks`),
  not a dedicated field — reuses the existing links mechanism, no new
  concept. This also means "publish N events atomically" and "ack with
  follow-ons" are the same primitive, which is why `POST` stays
  (rejected fully collapsing to WS-only: too much integration friction
  for simple one-shot publishers — `curl`, cron jobs, webhooks — who'd
  otherwise need a persistent WS connection plus a hand-rolled
  request/response correlation scheme HTTP gives for free).
- Q: Does binary content survive being bundled? — A: Yes — each MIME
  part carries its own headers (`es-event-kind`/`es-id`/`es-topic`/
  `es-links` as MIME headers) and raw binary body natively; MIME
  doesn't force 7-bit-safe/base64 encoding the way stuffing everything
  into one JSON blob would have, so bundling doesn't reopen the
  base64-cost problem SSE would have caused.
- Q: Is the outer bundle itself meaningful, or just a wrapper? — A:
  It's an event in its own right — its own `es-id`, publishes into the
  group-topic (matching `topic.created`'s home) — and every nested
  part's `physical` link (Causal tracing) points at the bundle's own
  id, since the bundle *is* "this exact request/response pair," which
  is precisely what `physical` already meant. No new link type needed.
  The bundle's own id also works as a query/audit handle ("what
  happened to bundle X") independent of any one part's own id, which
  already makes each part independently retry-safe on its own (no
  separate bundle-level dedup key needed for retry-safety).
- Q: What happens when a bundle can't fully land — reject everything,
  or apply what succeeds? — A: Two independent, orthogonal knobs, not
  one combined policy (matching Durability tiers' existing
  multi-axis-not-one-choice pattern): **atomicity** (`lenient` default
  — each part demuxes independently, a dedup conflict on one just
  no-ops that part; `atomic` — whole-bundle transaction, commit only on
  full success, safe to retry since a rollback leaves nothing landed to
  conflict against) and **failure routing** (`drop`; `dlq` — route to a
  dead-letter topic, no new mechanism, just a different demux
  destination; or a synthetic failure event, e.g. `bundle.rejected`,
  with diagnostics). Can revisit if two knobs prove to be the wrong
  granularity.
- Q: Does a bare ack/nack (no follow-ons) need full RAFT durability? —
  A: Made a **per-subscription tunable knob** (Durability tiers gains a
  new axis, distinct from per-topic/per-projection) — a dashboard UI
  tolerates ack redelivery fine; a safety-critical consumer (the
  "injects water into a nuclear reactor" example) may not. An ack
  bundled with follow-ons has no such choice — the follow-ons are real
  domain events requiring durability regardless.
- Q: Header namespace? — A: `es-` prefix on every event-sorcerer
  header (`es-event-kind`, `es-id`, `es-topic`, `es-links`), not the
  deprecated generic `X-` convention (RFC 6648) — ordinary
  project-specific namespacing, kept short over `event-sorcerer-`
  given per-header overhead multiplies across a many-part bundle.
  Recorded in `standards.md`. `Content-Disposition` considered for
  each MIME part, then dropped entirely — not required for
  `multipart/mixed`, and each part's own `Content-Type` plus `es-*`
  headers already fully describe it.

This closes out `events-api`'s wire-shape grill. Remaining work is
implementation (route handlers, `AppRequest` shape change, `apply()`
demux logic, `multipart/mixed` codec, WS upgrade/cursor/live-tail
logic), not further design.

### 2026-09-03

- Propagated from `issue-019f6761-...-causal-tracing-links.md`'s grill.
  **The concrete header set gains two members**, both now recorded in
  `vision.md`'s Carrying causal-tracing metadata over the wire section:
  - `es-positions` — one header, JSON-**array**-valued (contrast
    `es-links`, which is object-valued because it is a name-keyed map).
    Each element is `{group, topic, index, observed-at,
    group-observed-at}`, all fields required. A copy's own entry is
    **server-appended at publication**, never caller-supplied, since the
    log index does not exist until the entry is appended.
  - `es-hop-count` — integer, counting forwards from `0`, stored as a
    column on the event row. Makes provenance stripping detectable.
- `es-links` correspondingly loses `replica-origin` from its example and
  its value type is now uniformly a bare, group-local event id.
- **Subscribe delivery**: the metadata text frame carries `es-positions`
  and `es-hop-count` instead of a bare `log_index` field — the local
  position arrives inside the provenance list rather than alongside it.
- **Pre-commit validation gains a case**: an `es-positions` entry
  missing `group-observed-at` is malformed and rejected at the API
  layer, alongside the topic-exists and structural checks already
  designed here.
- This issue's `ON CONFLICT (id) DO NOTHING` dedup composes with
  provenance rather than conflicting: the event row still dedups
  exactly as designed, while the provenance write is additionally
  non-deduped so a duplicate arrival's alternate path is merged instead
  of dropped. It also gives hop count first-arrival-wins semantics for
  free.

### 2026-12-02

- Q: Is subscribe (`GET /topics/v1/{group}/{topic}/subscribe`, the
  WebSocket design in this log's 2026-07-16 entry) in scope for this
  issue? — A: No. This issue ships the write route, its
  `multipart/mixed` response, the Gate 1 tightening, and the two
  reverse-link routes. Subscribe gets its own tracked issue, because
  `issue-019f6923-...-single-multiplexed-websocket-api.md` may
  replace the per-topic WebSocket design, and building it now risks
  throwing it away. Tracked as
  `issue-01a23a0e-11ab-7312-9e35-61a8325e42c6-topic-subscribe-route.md`.
- Q: What happens to the toy `/client/{group}/write` and
  `/client/{group}/read` routes? — A: Keep both. `POST
  /events/v1/{group}` is added beside them, and the body of
  `client::write` moves into a shared function that both routes call,
  so the event-kind allow-list, the body limit, and both gates apply
  to each route in the same way. `/client/*` stays as the JSON test
  harness that `api/tests/` depends on in about 30 places. Retiring it
  is a separate cleanup issue.
- Q: What does each part of the `multipart/mixed` publish response
  contain? — A: An empty body, with everything in `es-*` headers:
  `es-id` (the submitted part's id), `es-outcome`
  (`applied|duplicate|rejected`), `es-reason` (only on `rejected`),
  and `es-positions`, a one-element JSON array holding the full
  `{group, index, part, topic, observed-at, group-observed-at}`
  object. For a locally published event, both timestamps are the
  leader's `es-ingested-at` stamp. `applied` always carries a
  position. `rejected` never does, including every part of an atomic
  bundle that rolled back. `duplicate` carries the **stored copy's**
  position by default: the handler looks it up with
  `read_event_by_id(id)` after the commit, which keeps the 2026-07-15
  promise that racing duplicates converge on the canonical position.
  (Self-review changed this lookup from `read_event(topic, id)`:
  dedup is by `es-id` alone, so the stored copy may be in another
  topic. Self-review also left the position off an applied part of a
  kind that is never stored, such as a TTL or evict chunk, because no
  read can return anything at that position.)
  A caller can send `es-get-duplicate-position: false` to skip that
  lookup and get a bare `es-outcome: duplicate`. Like `es-atomic`,
  that header is accepted only on the outer message, and Gate 1
  rejects any other value or placement. The response is HTTP 200
  whenever the entry committed, even if some parts were rejected.
  Gate 1 failures stay 400, with nothing logged. Rejected
  alternatives: always skipping the duplicate lookup (it breaks
  convergence), and a JSON body for each part (it would give outcomes
  a different wire shape from events).
- Q: The remaining scope edges? — A: The Gate 2 topic-exists and
  authz checks are out of scope, because the topic-registry and
  minimal-admin-scoped-authz issues are still open. The Gate 1
  `es-positions` check is in scope: every element must have all six
  fields. The reverse-link routes go at
  `/topics/v1/{group}/{topic}/entry/{id}/links[/{key}]`, which
  confirms the spelling that was derived from ADR 0010. A follow-up
  issue for retiring `/client/*` gets filed when this issue resolves.
