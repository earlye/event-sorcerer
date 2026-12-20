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

The write path, the reads and the subscriptions are built; see Next
steps. The admin UI's "group topology with member health/metrics graphs" view is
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
`resolved-019f67cd-...-per-group-storage-layout.md`, including a concrete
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

Items 1 to 4 below are built. Open, for the user to decide:

- Whether TTL eviction of a projection row is announced to live
  subscribers. Today it is not: a subscriber keeps an expired row
  until it is sent the current rows again.
- Whether a subscription to a topic that the serving member does not
  yet know as a projection type should end with an error once it
  learns. Today it stays an ordinary topic subscription, which sends
  `caught-up` and then none of the type's rows.
- Whether `es-ttl` on a projection write is rejected at Gate 1 or
  dropped. Today it is accepted, has no effect (a row expires by its
  type's TTL), and is kept in the stored headers that reads return.

**Built on the topic registry,**
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`.
A topic becomes a projection type only through `topic.created {
asProjection: true }`. The design is settled (see the 2026-12-03 Grill
Log).

Work division with the topic registry issue, confirmed by its grill
(2026-12-03). Facts from that grill that shape this work: the
registry is the reserved projection type `es_topics` (table
`es_topics_projections`), declared only in the bootstrap bundle; a
group without it has no projection types (`asProjection: true` is
Rejected). Projection-type names match `^[a-z][a-z0-9_]{0,62}$` and
are never `es`/`es_*` (except `es_topics`). `asProjection` cannot
change after `topic.created`. Each `{name}_projections` table has `id`
PK, source index, headers BLOB, body BLOB, nullable `delete_after`;
entities are unstructured MIME documents (indexed/unique fields moved
to `issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`).
This issue builds the live feed for subscriptions, and registry writes
go on it too.

- **Registry builds:** topic-name validation and the topic-to-table
  mapping (including rejecting names that would collide with the
  reserved `es_` table prefix); creating `{type}_projections` when `topic.created {
  asProjection: true }` is applied; a shared helper that upserts or
  deletes a row under the `es-source-index` guard; a lookup that says
  whether a topic is a projection type.
- **This issue builds:**
  1. `projection-entry.upserted` / `.deleted` and `es-source-index`
     constants; Gate 1 requires the header on every
     `projection-entry.upserted` and `.deleted` part and checks that it is a non-negative
     integer.
  2. An `apply_part` branch that calls the registry's helper, writes
     nothing to `es_events` (no duplicate check, no link edges), and
     records a write that loses the guard as Applied. A
     `turso-conformance` claim test for `ON CONFLICT ... DO UPDATE
     ... WHERE`.
  3. Reads on `/topics/v1/{group}/{topic}[/entry/{id}]` for projection
     types: `es-id` order, `after`/`length` paging, 400 for
     `since`/`until`/`?query=`, rows shaped as `multipart/mixed` parts.
  4. `/ws/v1` subscriptions to a projection type: attach to the live
     feed of applied projection writes, then send the current rows a
     page at a time. After each page, send the feed's writes to rows
     already sent and drop those to rows still to come, which a later
     page reads. Then `caught-up`, then live writes. Resend the current
     rows if the feed overflows between two reads of it.
  5. Checkpoint support: built with the registry. Checkpoints carry
     every table that the registry lists as a projection type.

Registry API that this builds on:

- `topic::projection_table(&str) -> String`,
  `topic::check_projection_type_name`, and
  `topic::ProjectionType` (checked name; `.table()`, `.name()`,
  `.is_registry()`).
- `storage::projection::{create_table, upsert_row, delete_row,
  read_row, read_rows(after, limit), count_rows}` and `ProjectionRow
  { id, source_index, headers, body, delete_after }`. `upsert_row` and
  `delete_row` return `false` when the guard makes the write a no-op.
- `storage::registry::lookup(conn, topic) -> Option<TopicEntry>`
  (`.projection_type`, `.table()`), wrapped as
  `EventSorcererNode::lookup_topic`.
- Registry rows use the topic name as `id`, not a UUID, so the read
  route `/topics/v1/{group}/es_topics/entry/{name}` must not require a
  UUID `{id}`.

Out of scope, tracked elsewhere: `?query=` filtering, `order by`, and
`left-view` (`issue-019f6c0c-...-query-filter-grammar.md`); per-type
`consensus: bypass`
(`resolved/resolved-01a23f8a-5342-75fd-b32a-e6f15b063a29-per-type-consensus-bypass.md`);
indexed or unique projected fields
(`issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`).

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
  is blocked on the topic registry issue,
  `issues/resolved/resolved-01a214ba-...-4f90a17e2679-topic-registry-and-ttl-recalculation.md`.
  The two issues split the shared pieces between them (the upsert path
  and checkpoint support, if the registry is itself a projection type).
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
  guard turns into a no-op, unless a delete with a higher index has
  removed the row since: a delete leaves no record, so the retry writes
  the row again). A projector reuses its source entity's
  UUID, or derives one with UUIDv5. Looking an entity up by a natural
  key (an email address, `account-1`) is a different need: declaring
  some projected fields indexed and/or unique. That belongs with the
  registry's per-type `fields` declaration and the query grammar, not
  here.
- Q: How does a `/ws/v1` subscription to a projection type avoid losing
  a write that commits while the current rows are being read? — A:
  Attach the subscriber to the live feed first and buffer its
  messages, then send the current rows, then drain the buffer and
  continue live. A write that shows up in both is harmless: every write
  is a full replace carrying `es-source-index`, and the client keeps
  the higher one. If the buffer overflows, the server sends the current
  rows again (ADR 0010 decision 3). The subscribe message is the same
  one used for an ordinary topic; the registry lookup decides which
  kind of subscription the server sets up.

### 2026-12-04

- Q: Can a stale upsert recreate a deleted row? — A: Yes, without a
  tombstone. Deletes now leave a tombstone carrying the delete's
  `es-source-index` and `es-deleted-by` (the id of the triggering
  source event, supplied by the projector, required on deletes and
  checked as a UUID by Gate 1; not `es-links`, because ADR 0001
  restricts `es-links` to local event ids). Readers never see
  tombstones. Undelete works as a newer upsert that outranks the
  tombstone.
- Q: How long do tombstones last? — A: Their own per-type
  `tombstoneTtlMillis`, independent of the type's `ttlMillis`, because
  some types need it longer and some shorter. Unset means forever; the
  user noted that forever is a long time, but it suffices for now.
