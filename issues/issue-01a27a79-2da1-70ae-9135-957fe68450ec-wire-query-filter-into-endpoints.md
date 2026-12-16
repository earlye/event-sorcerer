# Wire the query/filter grammar into the endpoints

## Context

Split out of `issue-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`,
which now covers only the specification and a standalone parse-and-evaluate
crate. This issue connects that crate to the two places that need it:

- Projection reads: `GET /topics/v1/{group}/{topic}?query=` for collection
  filtering, and field selection on both single-entity and collection reads.
- Event subscription: filtering on WebSocket subscribe.

## Keep the query crate independent of the API

The `event-sorcerer-query-graphql` crate (built under the grammar issue) must not
depend on the `api` crate, the SDK, the wire crate, or the RAFT layer. This
issue adds the dependency in one direction only, from `api` to the query
crate. The goal is that someone who dislikes this query language can fork
`api` and substitute their own, without touching the query crate or anything
below the API layer. The wiring should therefore sit behind a narrow seam in
`api` (parse a request's query text once, then match or select per entry),
not be spread through the route handlers.

Proposed shape for that seam:

- A trait defined in `api`, not in the query crate, so that a replacement
  language never depends on the query crate. Its `build_query` method takes
  the request's raw query string and returns a compiled query (or a
  `QueryError`, which becomes a `400`). The implementation finds and decodes
  its own parameters: `q` and `gql` belong to the default implementation, not
  to the API. The compiled query has two methods: `matches(&Value)`,
  which returns match or no-match plus a list of warnings (the `api` layer writes them as `es-query-warning` headers), and
  `select(&Value)`, which returns the reduced entry. Nothing in it mentions
  GraphQL.
- The default implementation is a thin adapter to `event-sorcerer-query-graphql`,
  behind a cargo feature (for example `query-graphql`) that is on by default.
  A fork turns the feature off, and the GraphQL parser is then not compiled.
- Cargo features are additive, so the feature only decides whether the default
  implementation exists. `api` picks the implementation in code when it is
  built up at startup.
- The `es-query-warning` header and the `400` for a bad query stay part of
  the API contract, so clients handle errors the same way whichever language
  is installed. Parameter names do not: the implementation chooses them.
- API-level parameters (`since`, `until`, `length`, and any others) are
  reserved. An implementation must ignore them and must not claim them, and
  `api` must not reject a parameter only because it does not recognize it,
  since it may belong to the query implementation.
- Check how a WebSocket subscribe carries its parameters, and confirm that the
  same raw-string interface fits it.

## Adhere to GraphQL parsing limitations

GraphQL names must match `[_A-Za-z][_0-9A-Za-z]*`. `vision.md` (around line
2064) writes the subscribe filter as `events(where: {event-kind: "foo"})`.
`event-kind` contains a hyphen, so a standard GraphQL parser rejects it.
Event header names (`es-event-kind` and similar) are hyphenated, and
projection field names may be too.

This issue must:

- Change the examples in `vision.md` to `event_kind` (underscore form).
- Decide how hyphenated `es-*` header names and projection field names map to
  GraphQL-legal names (for example, hyphen becomes underscore, applied
  mechanically), and what happens if two fields collide after the mapping.
- Update every `vision.md` example that uses a hyphenated name in a query.

## Blocked by

- `issue-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md` — it
  provides the grammar and the evaluator crate.
- The events API issue (subscribe route) and the projections read route; these
  must exist before there is anything to wire into.

## Relevant files

- `vision.md` — the `c745` resolution (near line 1662) and the subscribe
  filtering paragraph (near line 2062).
