# A `projections` registry projection type for projection-type metadata

## Context

Found while trying to implement
`issue-019f8008-75e9-75c1-8cfb-da48ed96bbce-admin-ui-generic-projection-view.md`
on 2026-12-13. That issue names three first instances of the generic
projection view: `metrics.health`, `topics` and `projections`. The first
two exist in the code (`metrics.health` as the health projection type,
`es.topics` as the topic registry). Nothing defines a `projections`
registry type. The only other mention of "projections" in the code is
the WebSocket meta-kind constant.

The admin view needs a projection type that lists the registered
projection types, so that it can find them without reading `es.topics`
and filtering on `asProjection`.

## Open

- Is a separate `projections` type needed at all? `es.topics` rows
  already carry `asProjection`, so the generic view could show a
  filtered `es.topics` instead. If that is enough, this issue closes
  without code and the admin view issue should drop its third instance.
- If a separate type is wanted: its name (the system topic namespace
  rules are in
  `issues/resolved/resolved-01a24422-a0e0-70b4-88a9-d563ff5911bf-system-topic-namespaces.md`),
  its row fields, and what maintains it (a projector over `es.topics`
  changes, or a derived view).
- Whether it needs the declared field schema from
  `issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`
  before it can describe its own rows.

## Relevant files

- `issues/issue-019f8008-75e9-75c1-8cfb-da48ed96bbce-admin-ui-generic-projection-view.md`
  — the consumer.
- `issues/resolved/resolved-019f6c82-f6e7-7a22-aa95-fcd03612136d-topic-projection-unification-consequences.md`
  — the topics/projections unification.
- `issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
  — the `es.topics` registry.
