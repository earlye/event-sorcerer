# Wire the query/filter grammar into the endpoints

## Context

Split out of `issue-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`,
which now covers only the specification and a standalone parse-and-evaluate
crate. This issue connects that crate to the two places that need it:

- Projection reads: `GET /topics/v1/{group}/{topic}?query=` for collection
  filtering, and field selection on both single-entity and collection reads.
- Event subscription: filtering on WebSocket subscribe.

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
