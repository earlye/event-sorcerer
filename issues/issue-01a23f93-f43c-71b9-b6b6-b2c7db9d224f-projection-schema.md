# Projection schema: declared fields, indexes and unique keys

## Context

Split out of
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
by its 2026-12-03 grill, after the projections-api session
(`issue-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`)
raised the need.

For now, a projected entity is stored as an unstructured MIME document
in `{type}_projections`, keyed by its UUID `es-id`. `topic.created`
carries no `fields` map. Eventually, a projection type should be able
to declare a schema, and its entities should optionally be marshalled
to and from regular SQL tables.

The motivating need is natural-key lookup: finding an account by email
address while entity ids stay UUIDs. That calls for declaring some
fields as indexed or unique.

## Open

- The shape of the declaration in `topic.created` (and whether
  `topic.changed` can alter it, which would mean migrating tables).
- What happens when an upsert inside `apply()` violates a unique
  constraint. It could be Rejected, which makes one projector's write
  fail because of another entity's data. Or the earlier row could win.
- How the generic admin-UI projection view
  (`issue-019f8008-75e9-75c1-8cfb-da48ed96bbce-admin-ui-generic-projection-view.md`)
  introspects the schema.
- How marshalled SQL tables are carried by checkpoints.
