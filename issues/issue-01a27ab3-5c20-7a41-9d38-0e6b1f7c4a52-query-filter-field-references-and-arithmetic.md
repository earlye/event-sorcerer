# Field references and arithmetic in query/filter comparisons

## Context

The first version of the query/filter grammar (see
`resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`) compares a
field only against constants. This issue would let the right-hand side of a
comparison read another field and do arithmetic on it. The motivating query is
"maximum displacement is greater than length / 100", where `length` differs per
entry:

```graphql
(where: {displacement: {_max: {_gt: {_div: [{_ref: "length"}, 100]}}}})
```

It was left out of the first version because the caller can compute
`length / 100` themselves when it is a known constant, and the analysis can
store a derived field such as `absDisplacement` instead. Build this only if
that proves insufficient: for example, when one query must cover entries whose
`length` differs.

Questions to settle before building it:

- What does `{_ref: "length"}` resolve against? The top of the entry, the
  current array element, or either? The answer has to be unambiguous inside
  `_some`, `_every` and `_none`, where there is an element and an entry.
- Whether nested paths (`"limits.span"`) are allowed.
- Arithmetic operators (`_add`, `_sub`, `_mul`, `_div`), their operand rules,
  and the rule for division by zero (proposed: `null`, which never matches).
- Whether an element-wise `_abs` is needed, if derived fields prove awkward.

## Blocked by

- `resolved-019f6c0c-27a9-7383-84e8-516ee51c2b79-query-filter-grammar.md`
