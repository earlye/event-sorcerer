# Implement admin UI

**Resolved/superseded as of 2026-07-20** — the design work this
placeholder tracked is complete. Implementation is split into three
ordered sibling issues (see Grill Log); this issue itself is no longer
where further design or implementation work happens.

## Context

event-sorcerer needs an admin UI. This is a placeholder for future work,
not a spec — intentionally light on detail for now.

Known scope, per `vision.md`'s Observability section:

- Tree-based causal tracing view
- Linear event history view
- Group topology view with member health/metrics graphs

The backing data model for these views is already described in
`vision.md` (Observability): metrics are per-RAFT-group timeseries
events, and the admin UI is architecturally just an ordinary,
admin-scoped `client-sdk` consumer — not a special backdoor into the
core.

Preferred display mechanism: HTMX (server-rendered UI, minimal
client-side JS).

## Relevant files

- `vision.md` — Observability section describes the data model this UI
  consumes.

## Blocked on

This issue is a forward-looking placeholder, not shovel-ready — the
repo (`event-sorcerer-sdk` + `api` only, as of this writing) has none
of the backend surface an admin UI would consume yet. Spun out as
independent sibling issues (may get consolidated later):

- `issue-019f6760-...-multi-group-instantiation-routing.md` (renamed
  from "groups-topics-data-model" once grilling separated topics out)
- `issue-019f6760-...-events-api.md`
- `issue-019f6761-...-causal-tracing-links.md` (renamed from
  "causal-tracing-parent-map"; now closed out, split into the two
  issues below)
- `issue-019f6761-...-projections-api.md`
- `issue-019f6761-...-client-sdk-crate.md`
- `issue-019f6761-...-metrics-as-events-convention.md`
- `issue-019f6762-...-minimal-admin-scoped-authz.md`
- `resolved-019f67cd-...-per-group-storage-layout.md` (new — spun out of
  grilling multi-group-instantiation-routing)
- `issue-019f6bef-...-global-per-group-event-store.md` (renamed/
  expanded from "event-topic-index" — reopened while scoping this
  issue's own Events-tab UI design)
- `issue-019f6bef-...-event-point-lookup-api.md` (new — spun out of
  grilling causal-tracing-links)
- `issue-019f6c0c-...-query-filter-grammar.md` (new — deferred
  placeholder, spun out of grilling events-api/projections-api)
- `issue-019f6c82-...-topic-projection-unification-consequences.md`
  (new — deferred placeholder, spun out of grilling projections-api)
- `issue-019f6ce8-...-cross-language-sdk-generation.md` (new —
  deferred placeholder, spun out of grilling client-sdk-crate)
- `issue-019f76f4-...-verify-mvcc-single-global-event-store.md` (new —
  deferred placeholder, spun out while scoping this issue's own
  implementation)
- `issue-019f8008-...-admin-ui-events-tab.md` (new — the Events tab;
  no longer blocked, reverse-links design resolved)
- `issue-019f8008-...-admin-ui-generic-projection-view.md` (new — the
  generic well-known-projection view: health/topics/projections)
- `resolved-019f80ab-...-events-evict-immediately.md` (new — deferred
  placeholder, surfaced while grilling global-per-group-event-store's
  retroactive-TTL/compliance-eviction design)
- `resolved-019f80ae-...-generational-archival.md` (new — deferred
  placeholder, a deliberately-scoped reconsideration of the
  windowed-event-sourcing/no-tiered-storage stance for never-evicted
  events specifically)

## Grill Log

### 2026-07-15

- Q: Is "implement admin UI" the next actionable slice, or blocked on
  prerequisite work (events API, projections API, client-sdk crate,
  groups/topics, metrics-as-events)? — A: Blocked. Keep this issue as
  a placeholder (don't force it into prerequisite work or a vertical
  slice); track each missing dependency as its own sibling issue
  instead, spun out as a chain that may get consolidated as the grill
  continues.

### 2026-07-17

- Status check: all seven of the original sibling blockers spun out
  above are now fully resolved — `multi-group-instantiation-routing`,
  `events-api`, `causal-tracing-links`, `projections-api`,
  `client-sdk-crate`, `metrics-as-events-convention`, and
  `minimal-admin-scoped-authz` — plus `per-group-storage-layout` and
  `event-topic-index`, both spun out along the way and also fully
  designed. Three deliberately-deferred placeholders remain open
  (`query-filter-grammar`, `topic-projection-unification-consequences`,
  `cross-language-sdk-generation`), and `event-point-lookup-api` has
  one small open detail (exact route naming/response shape) — none of
  these block starting implementation. This issue itself is still a
  placeholder — the backend design surface it depends on is now fully
  specified across `vision.md` and the sibling issues, but the admin
  UI's own implementation (HTMX routes, the three views) hasn't been
  scoped or started.

### 2026-07-18

- Q: Is the admin UI a separate deployable using `client-sdk` over the
  wire, or embedded in `api`? — A: Separate — unlike the current-health
  projector (a small internal computation, embedded in `api` via the
  SDK's direct callback API), a full browser-facing web application is
  a meaningfully heavier kind of coupling, and staying a genuine,
  separate `client-sdk` consumer is what gives `client-sdk` real
  dogfooding pressure (the same role `vision.md` already assigns the
  replicator). A future `heavy-server` convenience binary bundling
  `api` + admin-ui in one process (still talking over real HTTP via
  `client-sdk`, just co-located) is a plausible later addition, not
  needed now.
- Q: Browser-facing live-update transport? — A: WebSocket, not SSE —
  reversing an initial recommendation once a real, lived constraint
  came up: `EventSource`/SSE connections hold a slot in the browser's
  small per-origin HTTP connection pool for their entire lifetime,
  and multiple tabs can exhaust that pool and starve ordinary page
  traffic. WebSocket connections aren't subject to the same limit.
  `htmx-ext-ws` covers this without losing the minimal-client-JS goal.
- Q: HTML templating? — A: `handlebars` (Mustache-style, logic-less),
  not `askama` (Jinja2-style) — matches a stated preference against
  embedded-logic templating. A separate, unrelated future project
  exploring a builder-pattern alternative was mentioned but is
  explicitly out of event-sorcerer's own scope.
- Q: View/issue split? — A: Revised from "one issue per view" —
  "Events" is one tab with a mode selector (linear / `links[{key}]`),
  built around a reusable `es-event-card` component (header panel,
  content-type-driven body panel, children panel) — not two separate
  views. The other two originally-named views (group topology/health,
  and — newly recognized — topics and projections generally) are all
  instances of one generic "render a well-known projection type" view,
  not three bespoke implementations. Scoping the two issues themselves
  (Events tab, generic projection view) is still to be done.
- Q: Does the Events-tab design (rendering "children" of an event)
  reopen anything? — A: Yes, substantially — see
  `issue-019f6bef-...-global-per-group-event-store.md` (renamed/
  expanded from `event-topic-index`) and the new
  `issue-019f76f4-...-verify-mvcc-single-global-event-store.md`. The
  "fully designed" status recorded for `event-topic-index` in the
  previous entry no longer holds — it's reopened.

### 2026-07-20

- Q: Is this issue itself now shovel-ready for `md-issue-fix`, or does
  it still need splitting? — A: Splitting. The remaining work bundles
  three separable chunks (standing up the admin-ui deployable itself;
  the Events tab; the generic projection view), and `md-issue-fix`
  works one branch/PR per issue — feeding it the whole epic risked one
  unreviewable PR. Split into three ordered sibling issues instead,
  and this epic is now resolved/superseded:
  1. `issue-019f8166-...-admin-ui-crate-scaffold.md` (new) — the
     deployable/crate skeleton, auth wiring, base HTMX/WS shell,
     `handlebars` layout, routing mount points. No remaining design
     blockers; first implementable slice.
  2. `issue-019f8008-...-admin-ui-events-tab.md` — fully designed
     (`es-event-card` structure, lazy children/pagination/ordering,
     link-click dialog, keyboard navigation). Blocked on #1 for
     implementation sequencing only.
  3. `issue-019f8008-...-admin-ui-generic-projection-view.md` — fully
     designed (fixed field-type enum incl. `boolean`, literal `<table>`
     rendering). Blocked on #1 for implementation sequencing only.
  The deliberately-deferred placeholders (`query-filter-grammar`,
  `topic-projection-unification-consequences`,
  `cross-language-sdk-generation`,
  `verify-mvcc-single-global-event-store`, `events-evict-immediately`,
  `generational-archival`) remain open but non-blocking, as previously
  established.
