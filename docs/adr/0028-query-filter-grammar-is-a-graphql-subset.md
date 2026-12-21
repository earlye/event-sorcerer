# The query and filter grammar is a GraphQL subset in a replaceable crate

Collection filtering, field selection and subscribe filters all use one
query language: a subset of GraphQL with a single root field, `entries`,
and Hasura-style `where:` filters. The reference implementation is the
standalone crate `event-sorcerer-query-graphql`. It depends on neither
`api`, the SDK, the wire crate nor the RAFT layer, so a fork of `api`
can plug in another language.

Tracked in
`issues/resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`.
Wiring the crate into the endpoints is
`issues/issue-01a27a79-2da1-70ae-9135-957fe68450ec-wire-query-filter-into-endpoints.md`.

## Context

`vision.md` resolved `c745` (REST versus GraphQL) as "GraphQL's
selection-set syntax, repurposed for two narrow jobs", and left the
grammar open. A consumer that stores arrays of numeric simulation results needs
filters over arrays, such as `samples: [{id: 1, length: 3, dx: [0, 1,
0], dy: [0, 0.25, 1]}, ...]`, and the question "is the maximum
displacement greater than `length / 100`?". The grammar is hard to
reverse, because clients write queries in it.

## Decision

1. **The language is a GraphQL subset, and the root field is
   `entries`.** An event and a projection row are both an *entry*
   (`CONTEXT.md`), so one root field serves both. The query is parsed
   as GraphQL and evaluated by our own code. There are no resolvers,
   no introspection and no schema. Variables, aliases, directives and
   fragments are rejected.
2. **The query text is what follows the root field.** The short form
   is `entries` plus the text, such as `(where: {status: "open"}) { id
   name }`, `{ id name }` or `(where: {status: "open"})`. The long
   form is a full document, `{ entries(where: ...) { id name } }`,
   restricted for now to what the short form can express. The crate
   offers one constructor for each. The crate knows neither the
   parameter names `q` and `gql` nor any header name: those belong to
   the `api` trait and the default implementation behind it.
3. **Filters are Hasura-style.** `where:` takes an object. A bare
   `{status: "open"}` means `_eq`, and several keys mean AND. The
   operators are `_eq`, `_neq`, `_gt`, `_gte`, `_lt`, `_lte`, `_in`,
   `_nin`, `_is_null`, `_and`, `_or` and `_not`. A nested object
   recurses for both `where` and selection. A key that starts with
   `_` must be an operator, so an unknown one is an error and a
   misspelling never silently becomes a field name. A key
   that repeats within one object literal is also an error, because
   the parser keeps only one value per key and would drop the other
   condition silently.
4. **Missing is null, a mismatch is a warning, and logic has three
   values.** A missing field counts as `null`. A condition evaluates
   to true, false or unknown, as in SQL. A missing field under any
   operator other than `_is_null`, and any type mismatch, is unknown.
   `_not` of unknown is unknown. `_and` and `_or` use the Kleene
   rules: false and unknown is false, and true or unknown is true.
   `_some`, `_every` and `_none` follow the same rules over the
   elements of the array, and `_none` is `_not` of `_some`. Only true
   matches at the top level. So `{a: {_not: {_eq: 9}}}` does not match
   an entry that lacks `a`, and `{tags: {_none: {_gt: 5}}}` does not
   match `["a"]`. A type mismatch also adds a warning (field path and
   message) to a list that the crate returns with the result. The
   `api` layer writes the warnings as `es-query-warning` headers. An
   invalid query is rejected before evaluation.
5. **Arrays need explicit quantifiers.** `_some`, `_every`, `_none`
   and `_size`. `_every` and `_none` are true on an empty array, and
   `_some` is false. A plain comparison on an array is a type
   mismatch. There is no indexing, because `samples[3]` makes a query
   depend on the order of an array that the producer may not promise.
   Selection applies per element, and an array of scalars is
   selectable whole.
6. **Aggregates are `_max`, `_min`, `_sum` and `_avg`** over an array
   of numbers, each taking a comparison. An empty array aggregates to
   `null`, which never matches.
7. **Comparisons are against constants only.** There is no `_ref`, no
   arithmetic and no `_abs`. A reference needs a definition of what it
   is relative to (the entry root or the array element), and that is
   deferred to
   `issues/issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`.
   The caller computes `length / 100`, or the producer stores a
   derived field such as `absDisplacement`. `_like` and `_regex` are
   deferred to
   `issues/issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`.
8. **The parser is `graphql-parser`.** It parses a document into a
   small owned syntax tree, which is all that the evaluator needs. It
   brings in `combine` and `thiserror`, with their own dependencies.
   `apollo-parser` is a lossless, error-recovering parser built for
   tooling, and walking its concrete syntax tree for a language this
   small takes more code and a larger dependency. Neither parser
   limits nesting. The crate therefore checks the bracket depth
   before parsing, so that 8 KiB of `{` cannot exhaust the stack.
9. **Limits apply to untrusted queries, at parse time:** text up to 8
   KiB, nesting up to 8 levels (objects and lists in `where`, braces
   in a selection), up to 64 operators in one `where`, and up to 1,000
   values in an `_in` or `_nin` list. Each is an error that names the
   limit.
10. **Integers compare exactly, and other numbers compare as 64-bit
    floats.** When both numbers are integers, they compare as `i64` or
    `u64`, so ids and sequence numbers above 2^53 stay distinct. A
    comparison that involves a non-integer converts both numbers to
    `f64`. An integer constant that does not fit in `i64` is rejected.

## Rejected alternatives

- **Full GraphQL.** A typed schema, resolvers and introspection solve
  a relationship-graph problem that denormalized projections do not
  have (`c745`, `3a49`).
- **Implicit array semantics (`{samples: {dx: 1}}` meaning "some
  sample").** It is ambiguous between "some" and "every" and
  produces surprising answers on an empty array.
- **A custom syntax.** Clients and editors already know GraphQL's
  tokens, and a parser exists.
- **Wiring the language into `api` directly.** A fork that dislikes
  the language would have to rewrite `api`. A trait in `api` with the
  default behind a feature keeps the language replaceable.
- **A fixed `?query=` parameter in the API.** The `gql` parameter
  abbreviates "graphql" and would be odd for another language, so the
  parameter names belong to the implementation, not to the API.

## Consequences

- **Hyphenated names are not queryable as written.** GraphQL names are
  `[_A-Za-z][_0-9A-Za-z]*`, so every `-` in an entry's key becomes `_`
  in queries, and nothing else changes: `es-event-kind` is
  `es_event_kind`. Two keys of one object that map to the same name are
  both hidden from the query, with a warning (`vision.md`, What a query
  sees). `api` does this, not the query crate.
- **A field whose name starts with `_` cannot be filtered by name**,
  because a key that starts with `_` is read as an operator.
- **Quantifiers make the common array questions longer to write**,
  such as `{samples: {_some: {dy: {_max: {_gt: 0.9}}}}}`. This is the
  cost of having no ambiguity.
- **Warnings depend on short-circuit evaluation.** `_and`, `_or`,
  `_some` and `_every` stop at the first decisive result (false for
  `_and` and `_every`, true for `_or` and `_some`), so a warning
  appears only when evaluation reached the mismatch.
