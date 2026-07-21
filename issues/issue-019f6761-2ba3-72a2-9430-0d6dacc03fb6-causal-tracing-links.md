# Causal-tracing links

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's "Core model >
Causal tracing: physical and logical links" section describes a **map
of `link name -> target event id`**: each projection/view a downstream
write participates in records its own link independently, producing a
per-view lineage graph. This is also the mechanism that ties a
cross-group replica back to its source (`replica-origin` entry
recording `{group, index}`).

The admin UI's "tree-based causal tracing" view is explicitly a
UI-layer visualization of these links (per vision.md's Observability
section: "the data's already modeled, this is presentation").

Originally titled "Causal-tracing parent map" — renamed to match
`vision.md`'s own rename (`4b7f`, resolved: "parent map" → `links`,
since entries span both causation and attribution, e.g. `actor`).

## Relevant files

- `vision.md` (Core model > Causal tracing: physical and logical
  links) — the links model, the `{entity}.created`-id convention,
  actors-as-entities.
- `vision.md` (Carrying causal-tracing metadata over the wire) — wire
  encoding (`es-links`, one JSON-valued header).
- `issues/issue-019f6760-...-events-api.md` — where almost all of this
  issue's actual design work happened (see Grill Log).

## Next steps

None remaining — see Grill Log. This issue's original scope is fully
resolved, either directly by grilling `events-api` or by the two
issues it spun out below.

## Grill Log

### 2026-07-16

- Q: What's actually left to design here, given how much of "causal
  tracing" got resolved while grilling `events-api`? — A: The links
  model itself, its wire encoding (`es-links`), the entity-creation-id
  convention, and actors-as-entities are all fully resolved there —
  nothing left to add on that front. What hadn't been addressed: how a
  *consumer* (e.g. the admin UI's tree-tracing view) actually uses
  links to walk the graph.
- Q: Does event-sorcerer need to provide server-side graph-walking
  (e.g. "stream events following chain {link-name} starting at
  {id}")? — A: No — rejected. Recursive link-following has no natural
  stopping point (unbounded once the server auto-follows chains), and
  that's exactly the kind of presentation/business-logic decision that
  belongs in a consumer, not the core. A client fetches one event,
  reads its `es-links`, and decides what to fetch next itself — no new
  core capability needed for *that* part.
- Q: Does a bare `es-id` in a link tell a client where to actually
  fetch it? — A: No, and this was a real, previously-unnoticed gap —
  bare ids are only resolvable *within* the event's own group (matching
  why `replica-origin` already carries a full `{group, index}` position
  instead of a bare id for the cross-group case). Resolving "which
  topic is this id in" needs a system-level index. Spun out as
  `issue-019f6bef-...-event-topic-index.md`.
- Q: Is there a way to actually fetch one event once you know its
  topic and id? — A: Not yet designed — everything so far is the
  cursor-based subscribe stream (a range read), not a point lookup.
  Spun out as `issue-019f6bef-...-event-point-lookup-api.md`, modeled
  on the Projections API's existing `GET .../{type}/{id}` point-lookup
  precedent.

This issue is now closed out — its remaining open threads live in the
two spun-out issues above.
