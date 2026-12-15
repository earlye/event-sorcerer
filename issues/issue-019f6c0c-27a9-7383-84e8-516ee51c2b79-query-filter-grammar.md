# Query/filter grammar for projections and events

## Context

Deferred while grilling `issue-019f6761-...-projections-api.md` and
`issue-019f6760-...-events-api.md` — both defer to this same
mechanism (projections' collection filtering/field-selection, events'
subscribe filtering), per `vision.md`'s `c745` resolution: "GraphQL
selection-set syntax, repurposed for two narrow jobs... not full
GraphQL."

High-level direction leaned toward, but not committed: field-selection
reuses real GraphQL selection-set syntax (`{ id name status }`),
parsed via a standalone GraphQL grammar/AST parser (e.g. a crate like
`graphql-parser`), not a full GraphQL execution engine (no
resolvers/introspection). Collection filtering would layer a `where:`
argument convention on top (Hasura/PostGraphile-style) — not part of
the GraphQL spec itself, but a common de facto shape.

Explicitly out of scope for now: actual comparison operators,
nested-filtering rules, pagination interaction, exact query-param
encoding. This is a genuine placeholder — deliberately not designed
further right now.

## Relevant files

- `vision.md` (API surface section — the `c745` resolution).
- `issues/issue-019f6760-...-events-api.md` — subscribe filtering
  defers here.
- `issues/resolved/resolved-019f6761-...-projections-api.md` — collection
  filtering/field-selection defers here.

## Grill Log

### 2026-12-15

- Q: What counts as done for this issue? (spec only / spec plus standalone
  crate / spec, crate, and endpoint wiring) — A: Spec plus a standalone
  crate that parses a query and evaluates it against a JSON entity or event
  envelope, not wired to any endpoint. Wiring is tracked separately in
  `issue-01a27a79-2da1-70ae-9135-957fe68450ec-wire-query-filter-into-endpoints.md`,
  which also covers the `event-kind` to `event_kind` change needed to stay
  within GraphQL's name rules.
