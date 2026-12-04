# Projections API

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's API surface
section specifies:

- `PUT /projections/v1/{group}/{type}/{id}` — external projectors
  write derived entity state, carrying the causal parent map.
- `GET /projections/v1/{group}/{type}[/{id}]` — read projected
  entities, with optional field-selection/sparse-fieldset support and
  collection filtering via `?query=`.

**Updated 2026-11-29:** both routes above are superseded. A projection
write is a `projection-entry.upserted` or `projection-entry.deleted`
event on `POST /events/v1/{group}`, and it goes through consensus
unless its projection type opts out (`consensus: bypass`). Reads are
`GET /topics/v1/{group}/{topic}[/entry/{id}]`, and `/projections/v1` is
dropped. The Grill Log below uses the older kind names
`es-event-kind: projection` / `projection-delete`. See
`docs/adr/0010-topics-and-projection-types-are-one-concept.md`.

None of this exists in the codebase today — there is no projection
store, no projector-facing write path, and no read path. The admin
UI's "group topology with member health/metrics graphs" view is
described in vision.md's Observability section as "a live view over a
metrics topic plus a 'current health' projection built from it, exactly
like any other projection" — it needs this API (and a projection
actually populated via it) to have anything to read.

Depends on the events API and causal-tracing parent map (sibling
blocker issues) existing first — projection writes carry the parent
map, and a projector is a subscriber of the events API.

Per-projection-type storage (one `{type-id}_projections` table per
type, in the shared per-group turso file, with placement-tier choice —
Atomic/Durable-Relayed/External per `vision.md`'s In-process
projectors section) is designed in
`issue-019f67cd-...-per-group-storage-layout.md`, including a concrete
worked example: topic/projection-type metadata itself (name, RBAC) is
an Atomic-tier projection, not special internal state — this issue's
`GET`/`PUT` API is exactly how that metadata would be read/written
too.

This is one of several sibling blocker issues spun out from the
admin-UI grill (groups/topics, events API, causal-tracing parent map,
projections API, `client-sdk` crate, metrics-as-events convention,
minimal admin-scoped authz) — these may get consolidated as that grill
continues.

## Relevant files

- `vision.md` (API surface section, `vision.md#api-surface-routes`) — the target
  route shapes, field-selection, and collection-filtering behavior.
- `vision.md` (Core model > Projections, `vision.md#external-projector-model`) — external
  projector model, and the "prefer many small projection types"
  addendum.
- `issues/issue-019f6c0c-...-query-filter-grammar.md` — the
  `?query=`/field-selection grammar this issue's `GET` collection
  filtering defers to, deliberately left as a placeholder for now.

## Next steps

`PUT` no longer exists as its own endpoint — projection writes (and
deletes) are now ordinary `POST /events/v1/{group}` traffic (see Grill
Log). Write concurrency, full-replace semantics, projection-type
granularity, and deletion are all settled. Still open: `?query=`/
field-selection grammar (tracked separately,
`issue-019f6c0c-...-query-filter-grammar.md`). The consequence-check
of the topics/projections unification is settled in
`docs/adr/0010-topics-and-projection-types-are-one-concept.md`
(2026-11-29). This issue's own design work is otherwise done — remaining work is
implementation, not further grilling.

## Grill Log

### 2026-07-16

- Q: Write-path concurrency — if two replicas of the same
  horizontally-scaled projector race to `PUT` the same `{type}/{id}`,
  what resolves it? — A: Only matters for **External**-tier writes;
  Atomic (via `apply()`, strictly ordered, one replica's deterministic
  pass) and Durable-Relayed (single-leader-computes) are race-free by
  construction, no mechanism needed. For External: a **conditional
  upsert**, not last-write-wins — `INSERT ... ON CONFLICT (id) DO
  UPDATE SET ... WHERE excluded.source_log_index >
  {type}_projections.source_log_index`, storing the triggering
  source event's `log_index` alongside the entity; a stale/out-of-order
  write silently no-ops. `source_log_index` travels as its own header
  (e.g. `es-source-index`), not folded into `es-links` (different job —
  ordering token vs. causal attribution) — the projector already has
  this value for free from the triggering event's own WS delivery
  metadata, no extra resolution hop needed. Unverified (flagged, not
  assumed): turso's `COMPAT.md` confirms general upsert support but
  doesn't separately call out the `DO UPDATE ... WHERE` conditional
  form — likely fine, standard SQL, verify empirically once there's
  code.
- Q: Is `PUT` always a full-entity replace? — A: Yes, no PATCH
  semantics — matches `vision.md`'s existing "assemble one genuinely
  self-contained entity" requirement, and keeps Q1's conditional-upsert
  mechanism clean (a field-level merge/conflict story would be far
  messier than "does this whole write's source outrank the stored
  one").
- Q: What about large entities that would benefit from partial
  updates? — A: Don't add PATCH — decompose into a tree of smaller,
  independently-projected entities instead, each still individually
  self-contained (doesn't reopen the `3a49` no-cross-type-traversal
  non-goal, since combining them is either ordinary client-side
  multi-fetch, already the pattern for merging cross-group mirrors, or
  the BFF-plugin escape hatch — not new core capability). Generalizes
  further: fine-grained projection types are also the right answer for
  **subscription fan-out efficiency** (a client stays live by
  subscribing to source events and running its own local projector,
  Client model — a monolithic entity fed by every event type forces
  every consumer to filter a shared firehose client-side). Recorded in
  `vision.md`'s Projections section, including the periodic-snapshot
  complement (an ordinary External-tier projector on a timer, needing
  its own recorded `as-of` position per source topic so a client
  bootstrapping from it knows where to resume live-subscribing without
  a gap or reprocessing).
- Q: Does `PUT` need its own `multipart/mixed` atomic-bundle mechanism
  (mirroring `events-api`)? — A: This turned into something bigger —
  **`PUT` disappears entirely.** Topics and projection types are the
  same underlying concept (both `{entity}.created`-minted, addressable
  destinations with Atomic-tier metadata) — a projection write is just
  an ordinary event too, `es-event-kind: projection`, reusing `es-topic`
  (which destination) and `es-id` (which entity), submitted via `POST
  /events/v1/{group}` exactly like anything else, including the same
  `multipart/mixed` bundling. The only real difference is `apply()`'s
  demux behavior: append (topics, TTL'd) vs. upsert-by-`es-id`
  (projections). Recorded in `vision.md`'s Projections section. This is
  a big enough insight that its full consequences aren't checked yet —
  tracked separately, deliberately unresolved at the time (resolved
  2026-11-29; see `docs/adr/0010-topics-and-projection-types-are-one-concept.md`), in
  `issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md`
  (does "skip RAFT consensus" become a tunable knob or fold into an
  existing Durability-tiers axis; does `event_topic_index` need to
  cover projection destinations too; does a projection type become
  subscribable like a topic; does the read API merge with the event
  point-lookup API; does the two-independent-TTLs framing still hold;
  naming).
- Q: Deletion semantics? — A: Same shape as the write mechanism, not a
  separate concept — a distinct reserved kind,
  `es-event-kind: projection-delete`, reusing `es-topic`/`es-id`, no
  body needed. Same conditional-ordering guard as the upsert path
  (only apply if the incoming write's source outranks what's stored),
  so a delayed/out-of-order delete can't clobber a newer write, same
  race Q1's conditional upsert prevents in the opposite direction.
  Scoped to External tier only, same as the write mechanism — Atomic/
  Durable-Relayed projections are computed in `apply()`, which just
  decides upsert-or-delete as part of its own deterministic logic, no
  externally-submitted wire event involved. Complementary to TTL, not
  a replacement: TTL is ambient expiry for untouched state, explicit
  delete is for a lifecycle ending before that window would close.
  Recorded in `vision.md`'s Projections section.

This closes out `projections-api`'s design work — remaining open items
(`?query=` grammar, the unification consequences) live in their own
tracked issues, not here.

### 2026-12-03

Implementation scoping, after a code check found that nothing of the
projection feature is built beyond TTL eviction from
`{type}_projections`.

- Q: What is in scope for this issue? — A: The write path (upsert and
  delete in `apply()` with the `es-source-index` ordering guard),
  creating and naming the tables, projection rows in checkpoints, the
  two `/topics/v1` read routes, and subscribing to a projection type on
  `/ws/v1` (current rows, then the live upserts and deletes, and the
  current rows again for a subscriber that falls behind). Out of scope:
  `?query=` filtering and `projection-entry.left-view` (they wait for
  the grammar issue), and the per-type `consensus: bypass` opt-out,
  which needs per-type configuration that only the topic registry can
  hold. Bypass gets its own issue; until then every projection write
  goes through consensus, the ADR 0010 default. The subscription can't
  reuse the existing `/ws/v1` feed, because that feed pages through
  `es_events` and ADR 0010 decision 2 keeps upserts out of it; it needs
  a live feed of applied projection writes.
- Q: How does a topic become a projection type before the topic
  registry exists — create `{type}_projections` on the first
  `projection-entry.*` write? — A: No. A topic becomes a projection
  type only through the registry (`topic.created { asProjection: true
  }`). Creating the table on the first write was rejected. This issue
  is blocked on `issue-01a214ba-...-4f90a17e2679-topic-registry-and-ttl-recalculation.md`,
  which a peer session is grilling and implementing; the two sessions
  are coordinating on who builds the shared pieces (the upsert path and
  checkpoint support, if the registry is itself a projection type).
- Q: What happens to a `projection-entry.*` write whose
  `es-source-index` doesn't outrank the stored row's? — A: It is a
  silent no-op recorded as **Applied**, not Rejected: it is a normal
  race between projector replicas. That holds only because every
  `projection-entry.upserted` is a full-entity replace (settled
  2026-07-16, no PATCH); a column-level write that lost a race would
  lose data, which is why partial writes stay out. `es-source-index`
  is required on every `projection-entry.*` write, and Gate 1 checks
  that it is a non-negative integer.
- Q: What do projection reads return? — A: Routes stay as ADR 0010
  decision 4 has them (`/projections/{type}/entries/{id}` was raised
  and dropped in favour of the ADR). `GET /topics/v1/{group}/{topic}`
  on a projection type lists rows in `es-id` order, paged with
  `after={id}` and `length`; `since`/`until` and `?query=` are a 400.
  This ordering is only the default: the grammar issue is expected to
  add an SQL-style `order by`. `GET
  /topics/v1/{group}/{topic}/entry/{id}` returns one row, or 404 if
  absent or deleted. The full path matters: the same entity id can
  have rows in several projection types. Each row is a
  `multipart/mixed` part shaped like the `projection-entry.upserted`
  that produced it (`es-id`, `es-topic`, `es-event-kind`,
  `es-source-index`, stored body), so reads and live subscription
  messages look alike. That format is the default; `Accept:` may
  select others later.
- Q: Must projection entity ids be UUIDs? — A: Yes, as Gate 1 already
  requires of `es-id`. For a projection write `es-id` names the entity,
  so every write to one entity necessarily repeats it; projection
  writes therefore skip the `es_events` duplicate check (a retry is a
  full replace with the same `es-source-index`, which the ordering
  guard turns into a no-op). A projector reuses its source entity's
  UUID, or derives one with UUIDv5. Looking an entity up by a natural
  key (an email address, `account-1`) is a different need: declaring
  some projected fields indexed and/or unique. That belongs with the
  registry's per-type `fields` declaration and the query grammar, not
  here.
