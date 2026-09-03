# Event positions are not causal-tracing links

An event's position (`group`, `topic`, `log-index`) was originally recorded as a
`replica-origin` key inside the `es-links` map, on the reasoning that "no separate
replication metadata concept is needed." That was a category error: a link
references *another event*, while a position locates *the same event elsewhere* —
and it broke the `link_edges` schema, which FK-CASCADEs both of its id columns
against the local event store, something a foreign group's position can never
satisfy (nor can it be rewritten as an id, since a replica shares its source's
UUID, making `target_id` equal `source_id`). Positions therefore live in their own
JSON-array-valued `es-positions` header and their own table, leaving `es-links`
uniformly `name -> local event id`.

## Considered Options

- **A per-key exception inside `link_edges`** — rejected: silently special-cases
  the schema, and the exception list grows with every future non-id-valued key.
- **A second table for position-valued keys** — rejected: two mechanisms for what
  the wire presents as one map.
- **Encoding positions as strings for wire uniformity** — rejected: loses the
  FK+`ON DELETE CASCADE` guarantee and reinstates the custom cleanup trigger that
  collapsing into one table had just eliminated.

## Consequences

- Provenance is a 1:n *set*, merged non-destructively across duplicate arrivals via
  `ON CONFLICT (event_id, group, topic, index) DO NOTHING`, so a diamond replication
  topology keeps every path it learns about. The set is bounded by merge idempotency,
  not unbounded.
- Each entry carries two timestamps: the observing group's own reading and,
  optionally, the owning group's. Both come from unsynchronized clocks, so values are
  non-monotonic along a chain and a computed lag can be negative. **The difference is
  a lag metric only, never an ordering key** — consistent with there being no fact of
  the matter about cross-group ordering, only receipt-order relations.
- `vision.md`'s claim that no separate replication-metadata concept is needed is
  reversed by this decision and needs updating.

See `issues/issue-019f6761-2ba3-72a2-9430-0d6dacc03fb6-causal-tracing-links.md`
for the full design and grill history.
