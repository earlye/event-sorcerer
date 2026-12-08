# Admin UI: generic well-known-projection view

## Context

Spun out of scoping `resolved-019f3da9-...-implement-admin-ui.md`'s own
implementation. Originally two separate named views in `vision.md`'s
Observability section ("group topology with member health/metrics
graphs" plus, implicitly, some way to see topics/projection types
generally) — revised to **one generic mechanism**: render a
projection type's current state as a view, parameterized by which
type. `metrics.health` (the current-health projection,
`resolved/resolved-019f6761-...-metrics-as-events-convention.md`), `topics`, and
`projections` (the Atomic-tier metadata projections already
established for those entity types) are its first three configured
instances — not three bespoke, hand-built views.

## Blocked on

- `issue-019f8166-...-admin-ui-crate-scaffold.md` — implementation
  sequencing dependency: needs a running admin-ui process/routing
  skeleton to mount into. Not a design dependency — this issue's own
  design is fully resolved below.

## Relevant files

- `issues/resolved/resolved-019f3da9-...-implement-admin-ui.md` — parent issue.
- `issues/resolved/resolved-019f6761-...-metrics-as-events-convention.md` — the
  `metrics.health` instance's data source.
- `issues/issue-019f67cd-...-per-group-storage-layout.md` — topic/
  projection-type metadata, the `topics`/`projections` instances' data
  source.

## Field schema and rendering

Projection type registration is `topic.created { asProjection: true,
fields: map<string, type> }` (no separate registration event kind —
see `issue-019f6bef-...-global-per-group-event-store.md`'s topics/
projections unification). `type` is a fixed enum for now:

- `uuid`
- `number`
- `timestamp`
- `duration`
- `boolean`
- `string`

(Other types deferred until a concrete need arises.) `boolean` is
required, not optional polish — the bootstrap-time `topics` registry
itself has an `asProjection: true/false` field, and that registry is
meant to be viewable through this same generic mechanism (it's the
well-known projection admin UI looks into to find other projections),
so the type enum has to be able to describe its own metadata.

**Rendering: a literal `<table>`**, not a div-based CSS approximation.
Each entry in `fields` becomes a column; each projection entry becomes
a row. This isn't just simpler to build — a real `<table>` gives
row/column semantics (sortable headers, screen-reader navigation by
cell) that div+ARIA-grid reconstructions only clumsily approximate.

## Next steps

Not yet scoped: how new "well-known" *projection types* get registered
in the admin UI's own navigation/menu (distinct from the
already-resolved data-schema question above — this is about UI
discoverability, not data shape).

**Confirmed not a dependency:** the deferred `query-filter-grammar`
mechanism. Filtering/sorting a large collection is a genuine future
enhancement, not something the generic view needs to exist at all —
it can bolt on later without touching this mechanism's own design.

## Grill Log

### 2026-07-20

- Q: Concrete field-type enum and rendering approach? — A: Fixed enum
  `uuid | number | timestamp | duration | boolean | string` (boolean
  added because the bootstrap `topics` registry's own `asProjection`
  field needs it to be self-describing through this same mechanism).
  Rendering is a literal `<table>` (columns = fields, rows = entries),
  not a div-based CSS table approximation — real semantic HTML gives
  accessibility behavior for free that div+ARIA reconstructions don't.
