# Topics are namespaced by a dotted prefix in their name

A topic's namespace is part of its name: `{namespace}.{name}`, such as
`metrics.health`. A name without a dot is in the user's default
namespace. `es` is the core's namespace, so the core's own topics are
`es.evict` and the topic registry, which is renamed from `es_topics`
to `es.topics`. The metrics crate's topics become `metrics.samples`
and `metrics.health`. A projection type's table is still
`{name}_projections`, so a namespaced type's table has a dot in its
name, and every SQL statement names it as a quoted identifier
(`"metrics.health_projections"`). The `es-topic` header, the registry
key, the event store's `topic` column and the `/topics/v1/{group}/{topic}`
routes all keep a single string.

This amends `docs/adr/0010-topics-and-projection-types-are-one-concept.md`
(a projection type's name and its table),
`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`
(the registry's name and table), and
`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`
(the metrics crate's topic names).

Settled while grilling
`issues/resolved/resolved-01a24422-a0e0-70b4-88a9-d563ff5911bf-system-topic-namespaces.md`
(2026-12-06).

## Context

The metrics crate (`event-sorcerer-sdk-metrics`, ADR 0014) wrote its
samples to a topic named `metrics` and its health projection to a
projection type named `health`. An application in the same group
could want a topic of its own with either name, and the two would
collide. The same problem waits for every future system crate,
community crate and user crate that ships a topic.

The core already reserved the `es_` prefix for its tables and for the
registry's name, and SQLite reserves `sqlite_`. The core's evict topic
was already named `es.evict`, a plain topic that accepts any string.

## Decision

1. **The namespace is part of the name.** A topic named `ns.name` is
   in namespace `ns`; a name without a dot is in the user's default
   namespace. Nothing outside the name carries the namespace, so the
   header, the registry row's key, the event column and the routes are
   unchanged. A dotted name is one path segment in
   `/topics/v1/{group}/{topic}`.
2. **The projection-type name rule.** A projection type is `name` or
   `ns.name`, with at most one dot. Each segment matches
   `^[a-z][a-z0-9_]*$`, and the whole name, namespace and dot
   included, is at most 63 characters.
3. **Reserved prefixes apply to the first segment.** For a dotted
   name the reserved check applies to the namespace, and for an
   undotted name it applies to the name itself. That segment must not
   be `es` or start with `es_`, which are the core's, and must not be
   `sqlite` or start with `sqlite_`. The table name starts with that
   segment, so no user projection type can name a table under `es_`,
   `es.` or `sqlite_`. The segment after a namespace is not checked:
   `metrics.es_x` is allowed, because its table
   `metrics.es_x_projections` is not under any reserved prefix. Only
   the core names the registry, through `ProjectionType::registry` and
   `ProjectionType::new_or_registry`.
4. **Plain topics stay free-form, except in the core's namespace.**
   A plain topic's name is still any non-empty string, but a name that
   starts with `es.` is refused unless it is one of the core's own
   topics (`es.evict`, `es.topics`). The check runs on the names in
   `topic.created` and `topic.changed` bodies and on the `es-topic` of
   every other event, at Gate 1 on the leader and again when `apply()`
   stores it, so that publishing to
   `es.anything` cannot auto-create a registry row in the core's
   namespace.
5. **Tables are named by quoted identifiers.** The table for
   `metrics.health` is literally `"metrics.health_projections"`, and
   its index is `"metrics.health_projections_delete_after_id"`.
   `ProjectionType::table()` returns a value whose `Display` is the
   quoted identifier, so `format!` quotes it, and whose `name()` is
   the unquoted name that `sqlite_master` holds. Quoting doubles any
   `"` in the name, although the name rule forbids it.
6. **The registry moves into the core's namespace.** `es_topics`
   becomes `es.topics`, with the table `"es.topics_projections"`.
   Every core topic except the group-topic, whose name is the group's
   id, is now under `es.`. The `es_` prefix rule remains, to protect
   core table names such as `es_events`. The freshness check that runs
   when a member opens its db treats a table under `es.` as a core
   table, as it does one under `es_`.
7. **A crate claims its namespace by its name, by convention.** The
   metrics crate uses `metrics`. The name rule does not enforce which
   crate may use which namespace. See ADR 0020.
8. **No migration.** No deployed group must keep loading old data, so
   an old store or checkpoint that holds `es_topics` need not load.

## Rejected alternatives

- **A separate namespace field: a header, a registry body field, a
  column in `es_events`, or a route segment.** Rejected. It touches the
  registry schema, the event store, the wire headers and the routes,
  and every place that compares topics would have to compare pairs.
  Making the namespace part of the name solves the collision with
  none of those changes.
- **`ATTACH DATABASE` per namespace.** Rejected. SQLite does not commit
  atomically across attached files in WAL mode, which would break the
  one-transaction-per-entry rule of `apply()`. The default limit is 10
  attached databases, checkpoints would have to span several files,
  and Turso's support for `ATTACH` is uncertain.
- **Mapping the dot to `__` in table names** (`metrics__health_projections`).
  Rejected so that a table's name matches its type's name. With quoted
  identifiers, every SQL statement has to quote the name, and
  `quote_identifier` does that in one place.
- **A non-reserved prefix convention, such as `metrics_*`.** Rejected.
  Future system crates, community crates and user crates each need a
  namespace of their own, and a naming convention cannot keep them
  apart.
- **An `es_` exception for the metrics crate** (`es_health`).
  Rejected. The metrics crate is not core, and an exception would blur
  what the `es_` reservation means.

## Consequences

- **Every SQL statement that names a projection table must quote
  it.** An unquoted `metrics.health_projections` parses as table
  `health_projections` in schema `metrics`. The quoting lives in
  `ProjectionType::table()` and in the event store's `count` and
  `probe`, which take an unquoted name. Whether Turso handles quoted
  names with a dot like SQLite does is pinned by
  `turso-conformance/tests/claim_quoted_dotted_table_names.rs`.
- **Old data does not load.** A store or checkpoint written before
  this change holds `es_topics_projections` and registry rows for
  `metrics` and `health`. The freshness check refuses to open such a
  store, because `es_topics_projections` is now a core table that this
  build does not know. The operator wipes the member's storage.
- **Bootstrap bundles change.** Both dev bootstrap bundles declare
  `es.topics`.
- **A user can no longer publish to a topic under `es.`** other than
  the core's own. Such an event is Rejected rather than stored.
