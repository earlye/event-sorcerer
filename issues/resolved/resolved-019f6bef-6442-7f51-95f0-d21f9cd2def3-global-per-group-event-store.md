# Global per-group event store (expanded from event_topic_index)

## Context

Originally spun out of grilling
`issue-019f6761-...-causal-tracing-links.md` as `event_topic_index`, a
thin `id -> topic` mapping so a client holding a bare `es-id` (from a
link) could resolve which topic it lives in before fetching it. Its
scope grew substantially while scoping `resolved-019f3da9`'s (implement
admin UI) Events-tab UI design — see Grill Log.

**Event ids are intra-group only.** A link value that's a bare `es-id`
always refers to an event within the *same* group — cross-group
references (`replica-origin`) already carry a full position
(`{group, index}`, per Causal tracing), not a bare id, specifically
because a bare id isn't resolvable across group boundaries. If a
client follows a cross-group reference, it must connect to that other
group directly; how a client discovers *which URL(s)* serve a given
group id is explicitly **not event-sorcerer's concern** (consistent
with `vision.md`'s existing stance that group placement/discovery is
manual/operator-time) — an application-level "well-known" config layer
mapping group-id → URL-set is a plausible answer, but it sits outside
this system entirely.

**Superseded design note (kept for history): an `AFTER DELETE` trigger
was originally proposed here**, back when this table was a thin
pointer needing to react to per-topic tables' own deletions, and a
single FK constraint couldn't target the unbounded, dynamically-growing
set of separately-named per-topic tables in either direction. That
problem doesn't exist anymore — see "`delete-after` obsoletes the
trigger design," below, in the Expanded scope section.

## Expanded scope, reopened while scoping the admin UI's Events tab

**This table is becoming a genuine global (per-group) event store, not
just a thin pointer.** Motivated by designing the admin UI's
`es-event-card` component (headers/body/children panels) — rendering
"child events" (what was caused by this one) needs the *reverse* of
everything designed so far for `es-links`: existing design only lets a
client walk backward (read an event's own links, fetch what it points
at); finding events that point *at* a given one needs a real reverse
index, keyed by link name, over the full event corpus. Scanning every
per-topic table to answer that is infeasible; one shared table with the
full event content is what makes it tractable.

**This capability ("walk forward" — find what a given event caused) is
being elevated to a general, wire-protocol-level feature, not an
admin-UI-internal detail.** It's proven critical for debugging
application-level behavior in the user's own prior experience with a
comparable system, and is expected to matter for other applications
too — any `client-sdk` consumer should be able to query it, not just
the admin UI.

<a name="link-edges-fk-cascade"></a>
**Concrete design: a dedicated `link_edges` table** — `(link_key,
target_id, source_id)`, one row per entry in an event's `es-links`
map. An event with id `C` and `es-links: {"physical": "A"}` produces
one row `(physical, A, C)` — "C points at A via physical." The reverse
query ("what points at A via physical") is
`SELECT source_id FROM link_edges WHERE link_key = 'physical' AND
target_id = 'A'`.

**Native `FOREIGN KEY ... ON DELETE CASCADE` actually works for this
table, unlike the original per-topic-table problem.** That problem was
specifically that a FK can only target one fixed, named table, and the
per-topic split had an unbounded, dynamically-growing set of targets.
Here both `target_id` and `source_id` reference the *same* single
table (this global event store), so `link_edges` can declare two
ordinary FK columns, each `ON DELETE CASCADE` against it — cleanup
happens natively whether the source event or the target event gets
evicted first, no custom trigger needed anywhere, including on the
global store itself (see `delete-after`, below). Same caveat as
elsewhere: `ON DELETE CASCADE` specifically wasn't
separately confirmed in turso's `COMPAT.md` (only general `FOREIGN
KEY`/`PRAGMA foreign_keys` support was) — folded into
`resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`'s
verify-don't-assume list rather than a new issue.

**Wire exposure: two routes, composing already-established
mechanisms, not new wire concepts.** *(Moved to
`issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` on
2026-11-25. That issue owns `/events/v1` and the `multipart/mixed`
response, which is not built yet; the range-read bundle response that
the next sentence calls "already built" does not exist. This issue
supplies only the `event_store` reverse-lookup function that the routes
call.)*
`GET /events/v1/{group}/{topic}/{id}/links/{key}` (one specific link
key) and `GET /events/v1/{group}/{topic}/{id}/links` (all keys, no key
segment — matching the with/without-id convention already used for
Projections and range-reads) both return a `multipart/mixed` bundle of
the matching events, reusing the exact bundle-response mechanism
already built for range reads. Every returned part carries an
`es-link-key` header identifying which reverse-link key it matched
under — on *both* routes, even though it's redundant on the
single-key variant, so `es-event-card`'s rendering can treat results
from either route identically. No separate "list of keys" part: that
would be fully redundant information, derivable by just collecting the
distinct `es-link-key` values already present across whatever parts
came back — zero reverse-links just means an empty bundle, no
special-casing.

**Per-event TTL, not per-topic TTL looked up at eviction time: a
`delete-after: timestamp` column, computed once at ingestion** from
whatever the topic's TTL configuration was *at that moment* — not a
join against the topic's *current* TTL setting when eviction runs.
This resolves a real semantic ambiguity a naive design would leave
open: if an operator changes a topic's TTL setting, already-ingested
events keep the retention they were ingested under; only future
ingestions see the new setting. TTL eviction becomes a single uniform
query (`DELETE WHERE delete_after < now()`) against one table, with no
per-topic lookup needed at eviction time at all.

**`now()` is the wrong clock, and the `delete_after` column is not what
is wrong with it.** The column is replicated correctly: `delete_after`
is computed from a leader-assigned `ingestion_time` carried inside the
entry, so every member stores the same value. What is not replicated is
the *moment the row disappears*. A member running the eviction query
against its own wall clock deletes at a time unrelated to any log
index, so at the same index one member still holds an expired row and
another does not. That is invisible until something reads those rows to
make a replicated decision — and Gate 2's dedup does exactly that, by
design (see the idempotency entry in `events-api#dedup-against-live-event-rows`, which chose
live event rows as the dedup substrate so that dedup memory would track
the topic's own retention rather than RAFT's compaction cadence). The
cutoff must therefore come from the log rather than from `now()`; see
`resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.
The query itself is unchanged apart from its bound.

**Where event bodies physically live is open.** This design assumes the
body is copied into the event row. An alternative keeps one physical
copy per member, referenced by both the RAFT log and this store under
independent lifetimes, so eviction and compaction each release their
own reference and neither constrains the other; it also changes how a
part is read and how its bytes are destroyed. Exploratory, in
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
Nothing about `delete_after`, the governing TTL ceiling, or `link_edges`
depends on the outcome.

**`delete-after` is what obsoletes the trigger design entirely, not
just an alternative to it.** The original trigger existed because this
table needed to *react* to other tables' deletions (per-topic tables
were the source of truth for eviction timing). Now the roles are
inverted: this table is its own source of truth for eviction (via
`delete-after`), so it doesn't react to anything — and because it's
one fixed, named table, anything that needs to clean up alongside it
(`link_edges`, and any per-topic ordering indexes, if those survive)
can use a plain, native `FOREIGN KEY ... ON DELETE CASCADE` pointing
*at* it. The trigger was a workaround for a structural problem (many
dynamic targets) that no longer exists once everything collapses into
one table.

<a name="null-delete-after-never-evicts"></a>
**`delete_after = NULL` means never-evict — no special-casing needed.**
Standard SQL comparison semantics already do the right thing: any
comparison against `NULL` evaluates to `NULL`, not `TRUE`, so `WHERE
delete_after < now()` naturally excludes null-`delete_after` rows from
eviction with no `IS NOT NULL` guard or sentinel far-future timestamp
needed. This is ANSI SQL behavior, not a turso-specific claim — doesn't
need the same verify-don't-assume treatment as the turso-specific
claims elsewhere in this design. A never-evicted row can still be
removed later by an explicit admin purge, and `link_edges`'
FK+CASCADE still fires correctly regardless of *why* a row was
deleted.

<a name="delete-after-from-ingestion-time"></a>
**Retroactive TTL changes are still possible — per-event TTL isn't a
one-way door, it just makes them explicit instead of implicit.**
*(Moved to
`resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
on 2026-11-25.)* Changing a topic's TTL config alone only affects future ingestions
(the safe default). An operator wanting existing rows to also pick up
a new retention needs a separate, opt-in action: `topic.changed { ttl:
..., recalculateExisting: true }` triggering a bulk `UPDATE` over the
topic's existing rows — chunked/self-paced the same way ordinary TTL
eviction already is (`per-group-storage-layout`), not one giant
transaction. **The recalculation formula is itself a knob, not a
single fixed behavior:** `relative` mode recomputes each row from *its
own* original ingestion time (`delete_after = ingestion_time +
new_ttl`) — for "extend/shorten the rolling retention window"; `absolute`
mode sets every matching row to one fixed timestamp regardless of when
it was ingested (`delete_after = fixed_timestamp`) — for a hard
compliance deadline ("everything gone by this date"), a genuinely
different need from a rolling window, not just an implementation
variant of it.

**Resolved: per-topic tables (`{topic-id}_events`) do not survive.**
Per-event TTL had already removed the TTL-boundary reason for them.
The MVCC reason turned out never to have been real — a group's RAFT
log is a total order applied by one serial `apply()`, so topic-vs-topic
write contention never materialises and disjoint tables buy nothing
against it (`resolved-019f76f4-...`,
`docs/adr/0004-one-shared-event-store-table-per-group.md`). The last
remaining reason, an ordering index for per-topic cursor-based
subscribe, becomes a secondary index (`topic_id`, `log_index`) on this
one shared table. Everything therefore lives here.

**Only the group-topic and this global event stream trivially exist —
everything else, including the topic-metadata registry itself, is
discoverable by reading the event stream, not special-cased.**
*(The registry and `topic.created` moved to
`resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
on 2026-11-25.)* Those
two are structurally required by RAFT and event-sourcing directly (a
RAFT group needs a log; event-sourcing needs an event stream); nothing
else has that status. The topic-metadata registry (what `topic.created`
populates) therefore isn't assumed to exist either — it bootstraps via
an ordinary `topic.created { name: "topics", asProjection: true,
fields: ..., rbac: ... }` event in the group-bootstrap bundle
(Consistency and replication), self-registering the same way any other
`asProjection: true` topic would, no special-casing beyond the two
genuinely foundational things.

**Entity-creation event-kind naming, to avoid colliding with the
already-established entry-upsert marker:** the ordinary per-entity
write marker (formerly `es-event-kind: projection`) is renamed to
`projection-entry.upserted` — more precise, and it frees `projection`
as a prefix from being ambiguous with events *about* projection types
generally. Registering a new *type* (projection or otherwise) doesn't
need a separate `projection-type.created` event kind at all, though —
since topics and projection types are the same underlying concept
(`projections-api`), it's just `topic.created` with an `asProjection`
field, not a parallel mechanism. `fields: map<string, type>` is the
schema declaration the generic admin-UI projection view
(`issue-019f8008-...-admin-ui-generic-projection-view.md`) needs to
introspect and render a table/detail view for any given
`asProjection: true` topic without hardcoded per-type knowledge.

**Unblocked as of 2026-09-03 — both verifications passed.**
`turso-conformance` confirms row-granular MVCC conflict detection
*and* `FOREIGN KEY ... ON DELETE CASCADE` in both directions against
turso `4b59a37`, so `link_edges`' two-FK cleanup design is confirmed
and nothing here waits on an NQAF patch. Historical framing of the
dependency follows, since it shaped the design.

`resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
originally gated this design on whether collapsing into one shared
table preserves a non-contending concurrent-write property. It does
not need to: this table has exactly one latency-sensitive writer
(`apply()`), while eviction and `recalculateExisting` are background
and may share its connection lock, so the layout is correct even under
table-level conflict granularity. Row granularity stays a pinned
`turso-conformance` claim as a performance property (it would let
eviction run without pausing appends), not a prerequisite.
`ON DELETE CASCADE` remains genuinely blocking, since `link_edges`'
two-FK cleanup has no fallback but the retired custom trigger.

## Carried in from grilling `resolved-019f8c19-...-event-bundle-mechanism.md` (2026-09-03..11)

**This issue's one-shared-table design now looks like the winner over
`per-group-storage-layout`'s per-topic split, and the bundle grill is
why.** A bundle is one RAFT entry demuxed in a single transaction, and
its parts are routinely bound for *different* topics (group bootstrap
bundles `group.created` + `topic.created`; an ack bundles follow-ons for
arbitrary topics). One atomic multi-row insert across a shared table is
considerably more natural than one across N dynamically-named tables.
Leaning, not closed — the user's framing was "I tend to think
per-group-event-store is likely better, but still exploring."

**Topics may be closer to labels than to entities.** With one shared
table a topic needs no table of its own; reading one is `SELECT ...
WHERE topic = ?`. Cost of a very large topic namespace is then index
strain on a table already carrying `delete_after` range-deletes (two
indexes, very different access patterns, one hot table), plus registry
rows if a registry exists.

**The topic registry may be an optimization, not a source of truth.**
*(This paragraph and the next, on auto-declaring unknown topics, moved
to
`resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
on 2026-11-25.)* Reframing worth keeping: the registry is an *index* over topic
existence, and an index is never mandatory. Omit it and "list topics"
degrades to `SELECT DISTINCT topic FROM events` — fine for a LAN game
with five topics, bad at scale. This is better than the
declared-vs-ad-hoc two-population split that was the alternative:
under label-only, a topic also *ceases to exist* when its last event
evicts, making existence emergent rather than declared.

**Unresolved and owned here: does publishing to an unknown topic
auto-declare it?** Auto-declare (emit `topic.created` with group
defaults in the same transaction) keeps one population and a complete
registry, at the cost of registry pollution from typos and abuse.
Label-only keeps the core minimal. Deliberately not forced either way
during the bundle grill — event-sorcerer shouldn't mandate a selection,
since a LAN game or a throwaway dev server wants neither RBAC nor TTL
nor a registry.

**Resolved (2026-09-11): a group-level *governing TTL*, configured per
group, and core rather than a plugin.** Needed because `vision.md`'s
Windowed event sourcing section is emphatic that there is no
tiered-storage escape hatch and that this is "enforced from day one" —
if TTL enforcement were a droppable bolt-on, dropping it *is* full event
sourcing. Keeping the governing TTL in the core is precisely what lets
everything *else* about TTL be optional without that happening by
accident. A throwaway dev server satisfies it trivially with, say, 8
hours.

**It is a ceiling, not a flat override:**
`effective = min(requested, governing)`, where a requested
`delete_after = NULL` counts as infinity and therefore clamps to the
governing value. A flat override would force every event to the group
value and break the ordinary case — a metrics topic wanting one hour
under a 90-day governing TTL must get one hour, not ninety days. Shorter
per-topic and per-event TTLs are honoured; only longer ones are clamped.

**"Unlimited" is a settable governing value.** Without it, a governing
TTL forbids `delete_after = NULL` outright and takes
`generational-archival` — which exists specifically to serve never-TTL
events — down with it. Allowing it keeps the principle intact where it
actually matters: immortality becomes a deliberate group-level decision,
never the accident of an unconfigured topic.

**A bundle's parts apply in order, so a part may publish into a topic
created by an earlier part of the same bundle.** Free (one transaction,
ordered application) and a genuinely useful primitive
(create-and-seed atomically). Consequence: topic-existence is never
checked before the entry is proposed.

**Event rows carry the body, not a pointer.** A `bundles` table holding
the raw multipart message with event rows as `(bundle-id, offset)`
pointers was considered and rejected: an event row would then be an
*index entry*, so evicting it deletes a pointer and leaves the body
live in the blob until every part of that bundle expires — defeating
this issue's per-event `delete_after`, its `topic.changed
{ recalculateExisting }`, and `events-evict-immediately`. TTL alignment
can't rescue it, since bundles are inherently cross-topic.

## Relevant files

- `issues/issue-019f6761-...-causal-tracing-links.md` — where the
  original id→topic need surfaced.
- `issues/resolved-019f67cd-...-per-group-storage-layout.md` — Atomic
  tier placement precedent; TTL-eviction chunking/pacing design; the
  per-topic-table split this issue's expansion may simplify or replace.
- `vision.md` (Causal tracing) — `replica-origin`'s existing
  full-position shape, the precedent for cross-group references.
- `issues/issue-019f6c82-...-topic-projection-unification-consequences.md`
  — open question of whether this store needs to resolve
  projection-type destinations too, now that a projection write is
  just an event with its own `es-id`.
- `issues/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
  — the MVCC-conflict-detection verification this expansion depends on.
- `issues/issue-019f6bef-...-event-point-lookup-api.md` — the read
  side that uses this store to resolve bare-id lookups.
- `issues/resolved/resolved-019f80ab-...-events-evict-immediately.md` — a more
  surgical, causal-chain-scoped sibling to the topic-scoped
  `recalculateExisting`/GC mechanism designed here.
- `issues/issue-01a214ba-...-topic-registry-and-ttl-recalculation.md`
  — where `topic.created`, `topic.changed { recalculateExisting }` and
  the registry moved on 2026-11-25.
- `issues/issue-019f6760-...-events-api.md` — where the two reverse-link
  routes moved on 2026-11-25.

## Next steps

**Scope as of 2026-11-25: this issue implements only the `link_edges`
storage layer.** The shared `events` table, per-event `delete_after`,
the governing TTL ceiling and log-anchored eviction already landed
under the bundle-mechanism issue. What remains here:

- the `link_edges (link_key, target_id, source_id)` table in the
  state-machine database, with both id columns `REFERENCES events(id)
  ON DELETE CASCADE`, and `PRAGMA foreign_keys = ON` on the connection;
- populating it from `es-links` in `apply()`, one edge per entry, only
  for an event that was actually inserted (a duplicate adds none), and
  skipping an edge whose target is not in `events` while still storing
  the event;
- rebuilding it from the stored `es-links` headers when a snapshot is
  installed, with the same skip rule (snapshots keep their format);
- an `event_store` reverse-lookup function, `links_to`, optionally
  filtered by link key, with tests.

Moved out:

- The `GET /events/v1/{group}/{topic}/{id}/links[/{key}]` routes, to
  `issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md`, built on
  this issue's reverse-lookup function.
- `topic.created`, `topic.changed { ttl, recalculateExisting:
  relative|absolute }` and the topic registry, to
  `resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`.

Summary before the 2026-11-25 rescope: the reverse-links schema (`link_edges`), wire exposure (`GET
.../{id}/links[/{key}]`), per-event TTL (`delete-after`, superseding
the trigger design entirely), the foundational-vs-bootstrapped
distinction, and the entity-creation naming (`projection-entry.upserted`
vs. `topic.created { asProjection }`) are all now settled — see Grill
Log. Per-topic tables are now settled too: they do not survive
(`docs/adr/0004-one-shared-event-store-table-per-group.md`), and the
`ON DELETE CASCADE` and MVCC-granularity verifications both passed on
2026-09-03 (`turso-conformance`, run via `just conformance`), so
nothing in this design is waiting on the storage engine any more.

## Grill Log

### 2026-07-18

- Q: Should the admin UI's Events-tab design (an `es-event-card`
  component with header/body/children panels) reopen this issue's
  scope? — A: Yes. Rendering "children" needs a reverse-links index
  that doesn't exist yet, and building it well motivates expanding this
  table from a thin pointer into the full event store, with the
  reverse-links capability itself elevated to a general, wire-protocol
  feature rather than an admin-UI-only detail, given its proven
  real-world debugging value. Per-event `ttl_after` (computed at
  ingestion, not looked up per-topic at eviction time) resolves the
  TTL-change semantic ambiguity a naive design would leave open, and
  removes the strongest remaining reason for per-topic tables to exist
  — though whether they fully disappear or survive as thin ordering
  indexes is left explicitly open. Collapsing into one shared table
  depends on verifying MVCC conflict detection still holds at row
  granularity — tracked separately, not assumed
  (`resolved-019f76f4-...`).

### 2026-07-20

- Q: Concrete reverse-links schema and wire exposure? — A: A dedicated
  `link_edges (link_key, target_id, source_id)` table, one row per
  `es-links` entry per event. Unlike the original per-topic-table FK
  problem, native `FOREIGN KEY ... ON DELETE CASCADE` actually works
  here — both `target_id` and `source_id` reference the *same* single
  table (this global store), so cleanup on either the source or target
  event's eviction happens natively, no custom trigger needed for this
  table specifically (verification of `ON DELETE CASCADE` itself still
  folded into `resolved-019f76f4-...`, not assumed). Wire exposure: `GET
  /events/v1/{group}/{topic}/{id}/links/{key}` (one key) and `GET
  /events/v1/{group}/{topic}/{id}/links` (all keys, no key segment,
  matching the existing with/without-id convention) both return a
  `multipart/mixed` bundle, reusing the range-read bundle mechanism.
  Every part carries `es-link-key` identifying which key it matched —
  on both routes, for a uniform shape `es-event-card` can render
  identically regardless of source route. No separate "list of keys"
  part — fully derivable from the `es-link-key` values already present;
  zero reverse-links is just an empty bundle.
- Q: What actually trivially exists vs. what must self-register? — A:
  Only the group-topic and this global event stream — both
  structurally required by RAFT/event-sourcing directly. Everything
  else, including the topic-metadata registry itself, bootstraps via
  an ordinary `topic.created { name: "topics", asProjection: true,
  fields: ..., rbac: ... }` event, no special-casing beyond those two.
- Q: Does `es-event-kind: projection` (entry-upsert) collide with
  registering a new projection *type*? — A: Renamed the entry-upsert
  marker to `projection-entry.upserted` (more precise, frees
  `projection` as a prefix from ambiguity). Registering a type doesn't
  get its own `projection-type.created` event kind, though — since
  topics and projection types are the same underlying concept, it's
  just `topic.created { asProjection: true, fields: map<string, type>,
  ... }`, not a parallel mechanism. `fields` is what the generic
  admin-UI projection view needs to introspect and render any
  `asProjection: true` topic without hardcoded per-type knowledge.
- Q: Does per-event TTL change anything about the trigger-based
  cleanup design? — A: Yes, decisively — `delete-after: timestamp`
  (renamed from `ttl_after`) doesn't just add per-event TTL, it
  **obsoletes the trigger design entirely**. The trigger existed
  because this table needed to react to other tables' deletions; now
  this table is its own source of truth for eviction and reacts to
  nothing, so anything needing to clean up alongside it (`link_edges`,
  surviving per-topic tables) uses plain native `FOREIGN KEY ... ON
  DELETE CASCADE` against it instead.
- Q: Can a topic's TTL still be changed retroactively for
  already-ingested rows, given `delete_after` is computed once at
  ingestion? — A: Yes, but explicitly, not implicitly — changing the
  config alone only affects future ingestions; retroactive recalculation
  is a separate, opt-in `topic.changed { ttl, recalculateExisting: true
  }` action, chunked/self-paced the same way ordinary TTL eviction is,
  not one giant `UPDATE`. The recalculation formula is itself a knob:
  `relative` (recompute from each row's own ingestion time) for
  extending/shortening a rolling window, vs. `absolute` (one fixed
  timestamp for every matching row) for a hard compliance deadline —
  genuinely different needs, not two implementations of the same thing.
- Q: How is "never evict" expressed? — A: `delete_after = NULL` —
  standard SQL comparison semantics already exclude `NULL` rows from
  `WHERE delete_after < now()` with zero special-casing (any comparison
  against `NULL` is `NULL`, not `TRUE`). This is ANSI SQL behavior, not
  a turso-specific claim needing separate verification.

### 2026-09-03

- Propagated from `issue-019f6761-...-causal-tracing-links.md`'s grill
  (see `docs/adr/0001-event-positions-are-not-links.md`). **`link_edges`'
  two-FK-`ON DELETE CASCADE` design survives, but only because
  positions left the links map.** As originally written it would have
  FK-violated on every replicated event: `replica-origin`'s value was a
  `{group, index}` position in a *foreign* group, never a row in this
  group's event store — and it could not be rewritten as an id either,
  since a replica keeps its source's UUID, so `target_id` would equal
  `source_id`. Positions now live in their own `es-positions` header and
  their own table, so every `link_edges` value is a local event id and
  the FK claim holds with no exceptions.

<a name="ingestion-time-is-leader-assigned"></a>
- **`ingestion_time` (`#delete-after-from-ingestion-time`) has an unstated determinism
  requirement.** `delete_after = ingestion_time + ttl` is replicated
  state, so `ingestion_time` must be **leader-assigned pre-commit and
  carried inside the log entry**, never `now()` read in `apply()` — or
  members compute different `delete_after` values and diverge. It should
  be the same single reading as the event's own provenance
  `observed-at`, not a second clock read.
- The new provenance table is a sibling of this store: `event_id`
  FK-CASCADE'd to it, merged via `ON CONFLICT (event_id, group, topic,
  index) DO NOTHING` so duplicate arrivals union rather than drop. A
  topic may also be configured to store no provenance at all
  (`none`), in which case the local position is derived on read from
  this store's own `topic`/`log_index` columns.

- Propagated from `resolved-019f76f4-...`'s grill (see
  `docs/adr/0004-one-shared-event-store-table-per-group.md`).
  **Per-topic tables do not survive, and this design is no longer
  gated on MVCC granularity.** The per-topic split's stated MVCC
  motivation was never load-bearing: a group's RAFT log is a total
  order applied by one serial `apply()`, so topic-vs-topic write
  contention never materialises. This table's only latency-sensitive
  writer is `apply()` itself, with eviction and `recalculateExisting`
  background writers that may share its connection lock — so the
  layout holds even under table-level conflict granularity. Row
  granularity stays a pinned informational claim; `ON DELETE CASCADE`
  is the one verification that still blocks.
- Both verifications then ran and **passed** the same day
  (`turso-conformance` vs. turso `4b59a37`): row-granular conflict
  detection confirmed, and `ON DELETE CASCADE` confirmed firing on
  both the source and the target event's deletion. `link_edges`' FK
  design is settled and no NQAF ask is needed. A bonus consequence of
  row granularity: TTL eviction and `recalculateExisting` may run
  concurrently with `apply()` instead of serializing behind it.


### 2026-09-11 (carried in from grilling `event-bundle-mechanism`)

- Q: Does publishing to an unknown topic auto-declare it, or stay
  label-only? — A: **it creates it, provided no plugin objects.** The
  safeguard is the plugin verdict (an RBAC plugin may say "this actor
  may not create topics" — part-scoped for one part's topic,
  submission-scoped when the actor may create none), not a
  pre-declaration requirement. Composes with the registry being
  optional: auto-create means the *label* is accepted, and whether a
  declaration row is written depends on whether a registry is loaded.
- Q: What does the group-level governing TTL actually override? — A:
  it is a **ceiling**, `effective = min(requested, governing)`, with a
  requested `delete_after = NULL` counting as infinity and clamping. Not
  a flat override, which would force a one-hour metrics topic to the
  group's 90 days. It is core rather than a plugin, which is what lets
  the rest of TTL be optional without "no TTL plugin" silently becoming
  full event sourcing.
- Q: May the governing TTL be unlimited? — A: yes, and it must be —
  otherwise it forbids `delete_after = NULL` and kills
  `generational-archival` with it. Immortality stays possible but
  becomes a deliberate group-level decision.

### 2026-11-25

- Q: What does this issue's PR own, given that the shared `events`
  table, per-event `delete_after`, the governing TTL ceiling and
  log-anchored eviction already landed under the bundle-mechanism
  issue? — A: **Only the `link_edges` storage layer**: the table with
  its two `ON DELETE CASCADE` foreign keys, `PRAGMA foreign_keys = ON`,
  populating it from `es-links` during apply, and an `event_store`
  reverse-lookup function (optionally filtered by link key), with
  tests. The two `GET .../{id}/links[/{key}]` routes move to
  `events-api`, which owns `/events/v1` and the `multipart/mixed`
  response that does not exist yet. `topic.created` /
  `topic.changed { recalculateExisting }` and the topic registry move
  to a new issue. Both follow-on issues were updated in the same
  change as this entry.
- Q: What does `apply()` do with an `es-links` entry whose target id is
  not in `events` (evicted, never published, a typo, or a later part of
  the same bundle)? — A: **Skip that edge and store the event anyway.**
  The event keeps its `es-links` header; only the reverse-index row is
  missing. This is deterministic, since every member holds the same
  `events` rows at the same log index, and it keeps a publish from
  failing because of another event's retention. Rejected: a Gate 2
  "link target not found" rejection (publishing would depend on the
  target's retention), and dropping the `target_id` foreign key (loses
  the cascade cleanup). Defaults accepted alongside: snapshots keep
  their format and `link_edges` is rebuilt from stored `es-links`
  headers on install; a duplicate event, which `apply()` detects with
  a read before inserting, adds no edges.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._
