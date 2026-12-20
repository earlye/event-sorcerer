# Query/filter grammar for projections and events

## Context

Deferred while grilling `issue-019f6761-...-projections-api.md` and
`issue-019f6760-...-events-api.md` — both defer to this same
mechanism (projections' collection filtering/field-selection, events'
subscribe filtering), per `vision.md`'s `c745` resolution: "GraphQL
selection-set syntax, repurposed for two narrow jobs... not full
GraphQL."

## What this issue delivers

A specification, plus a standalone reference crate named
`event-sorcerer-query-graphql`. The crate parses a query and evaluates it
against a JSON entry. It is not wired to any endpoint and has no dependency
on `api`, the SDK, the wire crate, or the RAFT layer, so that anyone who
dislikes this language can fork `api` and use another. Wiring is
`issue-01a27a79-2da1-70ae-9135-957fe68450ec-wire-query-filter-into-endpoints.md`.

Deliverables:

- The crate, with tests for every operator, nested objects, arrays,
  aggregates, missing fields, type mismatches, rejected queries, the limits
  below, and the sampled-series example.
- `vision.md` now holds the Entry query language section (the grammar, the
  `q` and `gql` parameters of the default implementation, and the limits).
- A `CONTEXT.md` definition of **Entry**: one item in a topic, either an
  event or a projection row. "RAFT log entry" keeps its qualifier.
- An ADR for the grammar, since the choice of a GraphQL subset with explicit
  quantifiers is hard to reverse.

## Decided design

**Entry.** An event and a projection row are both an *entry*, so the root
field is always `entries`. `vision.md` standardizes on the word "entry".

**Query text.** The query is the text after the root field name, parsed as
`entries` plus that text. Examples: `(where: {status: "open"}) { id name }`,
`{ id name }` (selection only), `(where: {status: "open"})` (filter only).
The default implementation reads it from `?q=`. A long form, `?gql=`, takes a
full document such as `{ entries(where: ...) { id name } }`, restricted for
now to what `q` can express. `q` and `gql` are parameters of this
implementation, not of the API; the wiring issue's trait owns the names. A
subscribe filter uses the same two forms. A single-entity read takes a
selection set only.

**Parser.** Use a standalone GraphQL parser crate (`graphql-parser` or
`apollo-parser`) for parsing only, chosen during implementation. The
evaluator is our own code. No resolvers or introspection.

**Names.** GraphQL names are `[_A-Za-z][_0-9A-Za-z]*`, so hyphenated names
such as `event-kind` cannot appear in a query. The mapping from hyphenated
header and field names is decided in the wiring issue.

**Filtering.** `where:` takes an object. A bare `{status: "open"}` means
`_eq`, and several keys in one object mean AND. Operators: `_eq`, `_neq`,
`_gt`, `_gte`, `_lt`, `_lte`, `_in`, `_nin`, `_is_null`, `_and`, `_or`,
`_not`. `_like` and `_regex` are deferred to
`issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`.

**Nested, missing, mismatched.** A nested object recurses, for both `where`
and selection. A missing field counts as `null`. A condition is true, false
or unknown, as in SQL. A missing field under any operator other than
`_is_null`, and any type mismatch, is unknown. `_not` of unknown is unknown,
`_and` and `_or` follow the usual rules (false and unknown is false, true or
unknown is true), and `_some`, `_every` and `_none` follow the same rules
over their elements. Only true matches at the top level, so `_is_null: true`
matches a missing field, and `{a: {_not: {_eq: 9}}}` does not. A type
mismatch is never an error: it is unknown and adds a warning. An invalid
query (unknown operator, non-object `where`, repeated key in an object,
syntax error, over a limit) is rejected before evaluation.

**Arrays.** Explicit quantifiers only: `_some`, `_every`, `_none` (each takes
a filter for an array of objects, or a comparison for an array of scalars)
and `_size`. On an empty array `_every` and `_none` are true and `_some` is
false. A plain comparison on an array field is a type mismatch. No indexing.
Selection on an array applies the sub-selection to each element, and arrays
of scalars are selectable whole.

**Aggregates.** `_max`, `_min`, `_sum`, `_avg` over an array of numbers, each
taking a comparison. An aggregate of an empty array is `null` and never
matches. Example: `(where: {absDisplacement: {_max: {_gt: 0.25}}})`.
Comparisons are against constants only. Field references and arithmetic are
deferred to
`issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`.

**Warnings.** The crate collects warnings (field path and what mismatched)
into a list returned with the result. It does not know any header name. The
`api` layer carries the warnings to the caller and writes them as
`es-query-warning` MIME headers, which works on HTTP and WebSocket alike
because every message is a MIME document.

**Limits** on untrusted queries, enforced at parse time: query text up to
8 KiB, nesting depth up to 8, up to 64 operators in one `where`, and up to
1,000 values in an `_in` or `_nin` list.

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
  consumer that stores arrays of numeric simulation results, such as
  per-item check results. Array semantics are still to be settled.
- Q: How does a filter match against an array? — A: Explicit quantifiers,
  with no implicit any-element meaning: `_some`, `_every`, `_none` (each
  takes a filter for an array of objects, or a comparison for an array of
  scalars) and `_size`. On an empty array `_every` and `_none` are true and
  `_some` is false. A plain comparison on an array field is a type
  mismatch (non-match plus warning). No indexing in the first version.
  Selection on an array applies the sub-selection to each element.
  Arrays of scalars must be selectable whole, because the consumer that stores
  arrays of numeric simulation results ships sampled series such as
  `samples: [{id: 1, length: 3, dx: [0,1,0], dy: [0,0.25,1]}, ...]`.
  Aggregate functions are also required: the common question is "maximum
  displacement greater than length / 100". Aggregate and
  cross-field-expression syntax is still to be settled.
- Q: Where does the mismatch warning go on a WebSocket, which has no HTTP
  headers? — A: Every message, on HTTP and WebSocket alike, is a MIME
  document (`vision.md` around line 2122), so a warning is an ordinary
  per-message MIME header.
- Q: How are aggregates and "max displacement > length / 100" written? — A:
  Aggregates are `_max`, `_min`, `_sum`, `_avg` over an array of numbers,
  each taking a comparison; an aggregate of an empty array is `null` and
  never matches. Comparisons are against constants only: `_ref` and
  arithmetic are out of the first version, because they require defining
  what a reference is relative to (entry root or array element). The
  caller computes the constant, or the producer stores a derived field.
  Example: with a length of 25, so that `length / 100 = 0.25`,
  `(where: {absDisplacement: {_max: {_gt: 0.25}}})`. No `_abs` operator;
  producers store `absDisplacement`. Deferred to
  `issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`.
- Q: Does this issue wire the new `event-sorcerer-query` crate (since renamed
  to `event-sorcerer-query-graphql`) into the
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
- Q: Final confirmation of crate name, parser, limits, warning header and
  deliverables. — A: Accepted, with two changes. The crate is named
  `event-sorcerer-query-graphql`, since it is now the reference
  implementation for GraphQL. The crate only fills in a list of warnings and
  does not know any header name; the `api` layer carries them to the caller,
  who writes the `es-query-warning` header.
