# Topic registry, `topic.created`, and `topic.changed { ttl }`

## Context

Split out of
`issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
by its 2026-11-25 grill, which scoped that issue's PR to the
`link_edges` storage layer only. The design below was settled in that
issue's grill log (2026-07-20, 2026-09-03, 2026-09-11); it is carried
here so that this issue can be implemented without reading the whole
source issue. The shared `events` table, per-event `delete_after`, the
governing TTL ceiling and log-anchored eviction (`events.ttl_chunk`)
already exist in `event-sorcerer-sdk/src/storage/`.

**Per-event TTL is fixed at ingestion.** `delete_after` is computed once
in `apply()`, from the leader-stamped `es-ingested-at` and the TTL that
applied at that moment, clamped by the group's governing TTL
(`effective = min(requested, governing)`, where an absent TTL counts as
infinity). Changing a topic's TTL configuration therefore affects only
events ingested afterwards. That is the safe default, and it is why a
retroactive change has to be a separate, explicit action.

**Retroactive recalculation is opt-in.** An operator who wants existing
rows to pick up a new retention publishes `topic.changed { ttl: ...,
recalculateExisting: relative | absolute }`. Without
`recalculateExisting`, the change applies only to future ingestions.
The two modes serve different needs:

- `relative` recomputes each row from its own ingestion time:
  `delete_after = ingested_at + new_ttl`. This extends or shortens a
  rolling retention window.
- `absolute` sets every matching row to one fixed timestamp, whatever
  its ingestion time: `delete_after = fixed_timestamp`. This serves a
  hard compliance deadline ("everything gone by this date").

Both modes stay under the governing TTL ceiling, which is computed from
each row's own `ingested_at` in the same way as at ingestion.

**Recalculation is chunked and self-paced, like eviction.** It must not
be one giant `UPDATE` on the single serial applier, for the same reason
that an eviction chunk is bounded
(`docs/adr/0005-log-driven-ttl-eviction.md`). Each chunk must have a
deterministic boundary: ordered by a key that is a group-wide constant,
with an `id` tiebreak, as `event_store::chunk` is. `absolute` mode
stamps an arbitrary number of rows with one identical `delete_after`,
which is exactly the cohort the eviction chunk's `id` tiebreak exists
for.

**Every `delete_after` change must derive from the log, never from
`now()`.** `relative` mode reads each row's stored `ingested_at`, which
the leader stamped into the original entry. `absolute` mode's timestamp
is carried in the `topic.changed` event itself. Neither may read a clock
in `apply()`, and a chunk that runs from a background loop must be
proposed as a log entry, as `events.ttl_chunk` is, rather than run as a
local `UPDATE`. A member-local write would let two members hold
different `delete_after` values at the same log index, and Gate 2's
dedup reads those rows to make replicated decisions. See
`issues/resolved/resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.

**The topic registry self-registers; it is not special-cased.** Only the
group-topic and the group's event stream exist without being declared,
because RAFT and event sourcing require them directly. The registry
that `topic.created` populates bootstraps through an ordinary
`topic.created { name: "topics", asProjection: true, fields: ...,
rbac: ... }` event in the group-bootstrap bundle, in the same way as any
other `asProjection: true` topic. `fields: map<string, type>` is the
schema that the generic admin-UI projection view
(`issue-019f8008-75e9-...-admin-ui-generic-projection-view.md`)
introspects. Registering a projection type is `topic.created` with
`asProjection`, not a separate `projection-type.created` kind; the
per-entity write marker is `projection-entry.upserted`.

**Publishing to an unknown topic creates it, unless a plugin objects.**
The safeguard is the plugin verdict (an RBAC plugin may say "this actor
may not create topics", part-scoped for one part's topic or
submission-scoped when the actor may create none), not a requirement to
declare the topic first. A bundle's parts apply in order, so a part may
publish into a topic that an earlier part of the same bundle created.

**The registry is an optional index, not a source of truth.** Auto-create
means that the topic label is accepted. Whether a declaration row is
written depends on whether a registry is loaded. Without one, "list
topics" falls back to `SELECT DISTINCT topic FROM events`, which is fine
for a small deployment and slow at scale, and a topic stops existing
when its last event is evicted.

## Scope after the 2026-12-03 grill

The grill split this issue. The sections above remain the background
design. This section is what this issue builds; the Grill Log below
has the reasons.

**In scope:**

- **The topic registry.** It is the projection type `es_topics`, stored
  in `es_topics_projections`. Its name is reserved, and a
  `topic.created { name: "es_topics", asProjection: true }` is Applied
  only in the group's first application entry, which is normally its
  bootstrap bundle
  (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`).
  `apply()` decides, using a persistent `bootstrapped` fact in
  `es_group_config` that it writes at the end of the group's first
  application entry. Gate 1 does not check the declaration, because
  only `apply()` knows which entry is first.
- **The registry is loaded** exactly when `es_topics` has been declared.
  Without it:
  - `topic.created { asProjection: true }` is Rejected (part-scoped).
  - `topic.changed` is Rejected.
  - A plain `topic.created` or an auto-create stores the event and
    writes no row.
- **Event shapes.** Both are published on the group-topic, with camelCase bodies:
  - `topic.created { name, asProjection?, ttlMillis? }`
  - `topic.changed { name, ttlMillis }`, where `null` clears the TTL.
- **Lifecycle rules:**
  - `topic.created` for a topic that already has a row is Rejected.
  - `asProjection` cannot be changed after creation.
  - `topic.changed` for a topic with no row is Rejected.
  - Rename and delete are out of scope.
- **Names.** A projection type's name must match `^[a-z][a-z0-9_]{0,62}$`
  and must not be `es` or start with `es_`; `es_topics` is the only
  exception. It must not be `sqlite` or start with `sqlite_` either,
  because the storage engine refuses tables under that prefix.
  Plain topics accept any string. Gate 1 checks this, and
  `apply()` repeats the check. The topic-to-table mapping
  (`{name}_projections`) lives with the registry, and projections-api
  calls it.
- **Table creation.** Applying `topic.created { asProjection: true }`
  creates `{name}_projections`. Its columns are `id` PK, the source
  index, headers and body BLOBs, and nullable `delete_after`. Projected
  entities are unstructured MIME documents; there is no `fields` map.
- **Shared projection helper.** It creates, upserts and deletes rows,
  with the ordering guard settled in projections-api:
  - A write whose source index does not outrank the stored one is a
    silent no-op, recorded as Applied.
  - Registry writes made inside `apply()` use the triggering event's
    log index as the source index.
- **Registry rows.** Each row in `es_topics_projections` is a JSON MIME
  document `{ name, asProjection, ttlMillis }`.
- **Auto-create.** When a registry is loaded and a stored event names a
  topic with no row, `apply()` writes a row with `asProjection: false`
  and no TTL. The group-topic and `es.evict` are skipped.
- **Topic TTL for future ingestions.** It is stored only in the
  registry row, and `apply()` reads it.
  `effective = min(es-ttl, topic ttl, governing)`, where an absent
  value counts as infinity.
- **Lookup API.** It returns a topic's registry entry (whether it is a
  projection type, its table name and its TTL), or None. projections-api
  uses it to route reads and subscriptions.
- **Checkpoints** carry every table that the registry lists as a
  projection type.
- **A dev bootstrap bundle** that declares the registry, wired into
  `dev-single` and `dev-cluster`.

**Split out into their own issues:**

- `issues/issue-01a23f93-f437-7217-bb3c-642501e989a9-ttl-recalculate-existing.md`
  covers `recalculateExisting`, together with the former open questions on
  the chunk's event kind and its ordering key.
- `issues/issue-01a23f93-f43a-728b-9424-2a8b172a7482-topic-auto-create-plugin-verdicts.md`
  covers plugin verdicts on auto-create.
- `issues/issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`
  covers declared fields, indexes and unique keys.
- `issues/resolved/resolved-01a23f8a-5342-75fd-b32a-e6f15b063a29-per-type-consensus-bypass.md`
  (filed by projections-api) covers the per-type `consensus: bypass`
  opt-out.

## Relevant files

- `issues/issue-019f6bef-6442-7f51-95f0-d21f9cd2def3-global-per-group-event-store.md`
  is the source design and its grill log.
- `docs/adr/0005-log-driven-ttl-eviction.md` explains why any
  `delete_after` change must come from the log.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` and
  `docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`.
- `event-sorcerer-sdk/src/storage/demux.rs`: `apply_part` dispatch,
  `store_event`, `effective_ttl`.
- `event-sorcerer-sdk/src/storage/event_store.rs`: the schema and the
  config accessors.
- `event-sorcerer-sdk/src/group_config.rs`: a model for a
  control event that writes state.
- `event-sorcerer-sdk/src/storage/checkpoint.rs` and
  `event-sorcerer-sdk/src/storage/state_machine.rs`: what checkpoints carry.
- `event-sorcerer-sdk/src/ttl.rs`: the former `projection_table`, which the
  registry's mapping replaces.
- `event-sorcerer-sdk/src/bundle/validate.rs`: Gate 1.
- `api/src/lib.rs`: `bootstrap_bundle`.

## Next steps

Implement the in-scope list above. The projections-api issue (branch
`earlye/d46212111129/projections-api`) is waiting for it.

## Grill Log

### 2026-12-03

- Q: Scope. With the projections-api handoff, this issue covers six things. Should it be split? (Issue d46212111129 hands this issue the creation of `{type}_projections`, topic-name validation, the topic-to-table mapping, a shared create/upsert/delete helper with the source-index guard, and a lookup API.) — A: Split.
  - This issue does `topic.created`, with the registry as projection type `topics` (name validation, mapping, lookup), the shared projection helper, checkpoint support for `*_projections`, and `topic.changed { ttl }` for future ingestions.
  - `recalculateExisting` moves to its own issue, together with the open questions on the chunk's event kind and its ordering key. Those questions are left for that issue's grill.
  - Plugin verdicts on auto-create also move to their own issue. Here, auto-create only writes a registry row when a publish names an unknown topic.
- Settled in the projections-api grill (issue d46212111129, Grill Log 2026-12-03), and implemented by this issue's shared helper: the ordering guard for projection writes.
  - A write whose `es-source-index` does not outrank the stored row's value is a silent no-op, recorded as Applied.
  - That is safe only because every write replaces the full entity. There is no column-level or PATCH write, and a partial write that lost a race would lose data.
  - `es-source-index` is required on every `projection-entry.*` write, and Gate 1 checks that it is a non-negative integer.
  - For registry writes made inside `apply()`, the triggering event's own log index serves as the source index.
- Q: What does "a registry is loaded" mean, and what happens without one? — A:
  - The registry is loaded exactly when a `topic.created { name: "topics", asProjection: true }` has been applied. Applying that event creates `topics_projections` and writes its own row into it. This is apply-visible state, so every member agrees on it at every log index.
  - Without a registry, `topic.created { asProjection: true }` for any other topic is Rejected (part-scoped), because the type would have nowhere to be recorded.
  - Without a registry, a plain `topic.created` or an auto-create on publish stores the event and writes no row.
  - Declaring the registry later does not backfill rows for topics created earlier. They stay visible through the `SELECT DISTINCT topic FROM events` fallback for as long as their events exist.
  - A dev bootstrap bundle that declares the registry ships in the repo, wired into `dev-single` and `dev-cluster`.
  - The user expects to iterate on this during testing.
- Q: Where does a topic's TTL live, how does it combine with `es-ttl`, and where does ingestion read it? (This was an open question.) — A:
  - It lives only in the topic's registry row. Without a registry, `topic.changed { ttl }` is Rejected. A per-topic key in `es_group_config` was rejected because it would become a second registry that holds only TTLs.
  - `effective = min(es-ttl, topic ttl, governing)`, where an absent value counts as infinity. The topic TTL is therefore both the default and a ceiling, so a publisher cannot keep data longer than the operator allows.
  - `apply()` reads the registry row; there is no leader-stamped header for it. The row is apply-visible state, so the value is exact at each log index, including a bundle whose earlier part changes the TTL.
  - Per-row TTL specification may come later.
- Q: Should indexed/unique projected fields (natural-key lookup, raised by projections-api) be part of this issue? — A: No. They move to a new "projection schema" issue.
  - For now, projected entities are stored as unstructured MIME documents. Eventually they will optionally be marshalled to and from regular SQL tables.
  - So `topic.created` carries no `fields` map in this issue, and the generic admin-UI projection view has no schema to introspect yet.
- Q: Who adds checkpoint support for `*_projections`? — A: This issue. Checkpoints carry every table that the registry lists as a projection type, not only `topics_projections`. Without it, a member that installs a snapshot would lose the registry and compute different `delete_after` values. projections-api gets it for free.
- Q: Event shapes, projection-type names, duplicates and changes, auto-create, and registry row contents. — A: As recommended (see "Scope after the 2026-12-03 grill"), with one change to names: the registry is reserved.
  - The registry is the projection type `es_topics`, and its table is `es_topics_projections`, so that the table follows the same mapping as every projection.
  - `es_topics` is the one exception to the `es`/`es_*` name ban. It may be declared only in a bundle where an earlier part is an Applied `group.created`. Gate 1 checks the bundle as an advisory early rejection, and `apply()` decides, with a flag that lasts for one entry. There is no persistent flag in the validator.
  - This reverses part of the answer to the question on what "a registry is loaded" means: a group that bootstraps without the registry can never declare it later, so backfill does not arise.
  - Recorded in `docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`.

### 2026-12-04

- Q: The bootstrap-only rule leaks when the group is bootstrapped without `group.created` or the bootstrap `group.created` is evicted. Infinite TTL for `group.created`, a persistent fact, or a documented gap? — A: A persistent `bootstrapped` fact in `es_group_config`, written at the end of the group's first applied entry; `es_topics` is declarable only while it is absent. Infinite TTL was rejected because the governing TTL is a ceiling on every event, and because it would not close gap (a).
