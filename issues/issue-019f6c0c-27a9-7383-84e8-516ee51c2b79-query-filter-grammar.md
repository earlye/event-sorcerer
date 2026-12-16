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
- Q: What does a query look like, and which operators ship first? — A: The
  root field is always `entries`. An event and a projection row are both an
  **entry**, so `entries` serves both, and `vision.md` is to standardize on
  the one term "entry". Filtering is a `where:` argument. Operators are the
  Hasura-style set: `_eq`, `_neq`, `_gt`, `_gte`, `_lt`, `_lte`, `_in`,
  `_nin`, `_is_null`, `_and`, `_or`, `_not`. A bare `{status: "open"}` is
  shorthand for `_eq`, and several keys in one object mean AND. `_like` and
  `_regex` are deferred to
  `issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`.
- Q: How does a client send the query, and does the wrapper stay? — A: Two
  query parameters, both supported from the start. `?q=` is the short form:
  its value is everything after the root field name, parsed as
  `entries` plus that text, for example
  `?q=(where: {status: "open"}) { id name }`. `?gql=` is the long form: a
  full document such as `{ entries(where: ...) { id name } }`, restricted for
  now to what `q` could express. This replaces the `?query=` name in
  `vision.md`, which is to be updated. The subscribe filter in a WebSocket
  message uses the same two forms.
- Q: How does a filter behave on nested, missing, mismatched, or array
  fields? — A: A nested object recurses, for both `where` and selection. A
  missing field counts as `null`: `_is_null: true` matches it and every
  other operator does not. A type mismatch (such as `_gt: 2` against a
  string) is a non-match, not an error, and the response carries a warning
  header. Invalid queries (unknown operator, non-object `where`, syntax
  error) are rejected before evaluation. Arrays must be supported from the
  first production version, not deferred: the first real user is a
  structural-analysis system where in-member stress checks are arrays of
  result values. Array semantics are still to be settled.
- Q: How does a filter match against an array? — A: Explicit quantifiers,
  with no implicit any-element meaning: `_some`, `_every`, `_none` (each
  takes a filter for an array of objects, or a comparison for an array of
  scalars) and `_size`. On an empty array `_every` and `_none` are true and
  `_some` is false. A plain comparison on an array field is a type
  mismatch (non-match plus warning). No indexing in the first version.
  Selection on an array applies the sub-selection to each element.
  Arrays of scalars must be selectable whole, because the structural-analysis
  consumer ships deformed shapes such as
  `members: [{id: 1, length: 3, dx: [0,1,0], dy: [0,0.25,1]}, ...]`.
  Aggregate functions are also required: the common question is "maximum
  deflection greater than length / 240 (or 360)". Aggregate and
  cross-field-expression syntax is still to be settled.
- Q: Where does the mismatch warning go on a WebSocket, which has no HTTP
  headers? — A: Every message, on HTTP and WebSocket alike, is a MIME
  document (`vision.md` around line 2122), so a warning is an ordinary
  per-message MIME header.
- Q: How are aggregates and "max deflection > length / 240" written? — A:
  Aggregates are `_max`, `_min`, `_sum`, `_avg` over an array of numbers,
  each taking a comparison; an aggregate of an empty array is `null` and
  never matches. Comparisons are against constants only: `_ref` and
  arithmetic are out of the first version, because they require defining
  what a reference is relative to (entry root or array element). The
  caller computes the constant, or the producer stores a derived field.
  Example: with `length / 240 = 0.25`,
  `(where: {absDeflection: {_max: {_gt: 0.25}}})`. No `_abs` operator;
  producers store `absDeflection`. Deferred to
  `issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`.
- Q: Does this issue wire the new `event-sorcerer-query` crate into the
  `api` crate? — A: No. The crate stands alone, with no dependency on `api`,
  the SDK, the wire crate, or the RAFT layer, so that anyone who dislikes
  the language can fork `api` and use their own. Wiring is the separate
  wiring issue, which now records the same constraint.
- Q: Should the `api` seam be a trait, with the default implementation behind
  a feature? — A: Yes, as a wiring concern. The trait lives in `api`, the
  default adapter is behind a default-on feature, and the implementation is
  chosen in code at startup. Recorded in the wiring issue; it does not
  change the scope of this issue.
- Q: Who owns the query parameter names? — A: The trait implementation. The
  trait's `build_query` takes the request's raw query string, and `q` and
  `gql` are parameters of the default GraphQL-subset implementation, not of
  the API, because `gql` abbreviates "graphql" and would be odd for another
  language. API-level names (`since`, `until`, `length`) stay reserved. The
  `es-query-warning` header and the `400` for a bad query remain API
  contract. `vision.md` must therefore describe `q` and `gql` as the default
  query language's parameters.
