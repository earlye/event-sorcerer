# Add `_like` and `_regex` operators to the query/filter grammar

## Context

The first version of the query/filter grammar (see
`resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`) ships
without pattern-matching operators. This issue adds them:

- `_like` — SQL-style wildcard match on a string field.
- `_regex` — regular-expression match on a string field.

Open design points, not yet discussed:

- Which regex dialect and engine to use, and how to bound its cost so that a
  hostile pattern cannot stall a subscription or a read (the Rust `regex`
  crate has no backtracking, which may be enough).
- Whether `_like` and `_regex` need case-insensitive variants.
- Whether pattern matching on a field the caller may only see part of (see the
  field-level read masks in `vision.md`) can leak masked content through
  match/no-match results.

## Blocked by

- `resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`
