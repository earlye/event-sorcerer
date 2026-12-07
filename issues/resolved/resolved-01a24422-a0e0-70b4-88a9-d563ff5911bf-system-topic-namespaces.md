# Give topics a namespace, as a dotted prefix in their name

## Context

Raised during the grill of
`issues/issue-01a242ae-f76d-72c6-94ca-9337af27c593-health-projector-projection-rows.md`,
which kept the health projection's name as `health` for now.

The metrics crate (`event-sorcerer-sdk-metrics`, ADR 0014, External tier)
wrote two topics with plain names: `metrics` (samples) and `health` (the
health projection). A user's application could want its own topic named
`metrics` or `health`, and the two would collide. Future system crates,
community crates and user crates have the same problem, so each needs a
namespace of its own.

The decision is recorded in
`docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`.

## Decided plan

- **The namespace is part of the name**, as `{namespace}.{name}` (for
  example `metrics.health`). A name without a dot is in the user's
  default namespace. `es` is the core's namespace. The `es-topic`
  header, the registry key, the event store's `topic` column and the
  `/topics/v1/{group}/{topic}` routes keep a single string.
- **Projection-type names** are `name` or `ns.name`, with at most one
  dot. Each segment matches `^[a-z][a-z0-9_]*$`, and the whole name is
  at most 63 characters (`MAX_PROJECTION_TYPE_LEN`). The reserved
  prefixes (`es`/`es_*` and `sqlite`/`sqlite_*`) apply to the namespace
  of a dotted name and to an undotted name itself, so that no user type
  can name a table under `es_`, `es.` or `sqlite_`. Only
  `ProjectionType::registry()` and `ProjectionType::new_or_registry()`
  name the registry.
- **Plain topics** accept any non-empty string, except a name under
  `es.` that is not a core topic (`es.evict`, `es.topics`). The check
  runs on `topic.created` and `topic.changed` bodies and on the
  `es-topic` of every other event, at Gate 1 on the leader and again
  when `apply()` stores it, so that publishing cannot auto-create a
  registry row in the core's namespace.
- **SQL names projection tables by quoted identifiers.** The table for
  `metrics.health` is `"metrics.health_projections"`.
  `ProjectionType::table()` returns a `ProjectionTable` whose `Display`
  is the quoted identifier; `event_store::count` and
  `event_store::probe` quote the unquoted names that they take.
  `turso-conformance/tests/claim_quoted_dotted_table_names.rs` pins
  that Turso treats a quoted name with a dot as one identifier.
- **The registry moves into the core's namespace**: `es_topics` becomes
  `es.topics`, with the table `"es.topics_projections"`. Both dev
  bootstrap bundles declare `es.topics`. The db freshness check treats
  tables under `es.` as core tables, as it does those under `es_`.
- **The metrics crate's topics** become `metrics.samples`
  (`METRICS_TOPIC`) and `metrics.health` (`HEALTH_TOPIC`). A crate
  claims its namespace by its name, by convention; the name rule does
  not enforce it.
- **No migration or compatibility shim.** A store written before the
  change holds `es_topics_projections`, an `es_` table that the new
  build does not know, so the freshness check refuses to open it.

## Relevant files

- `check_projection_type_name`, `check_topic_name`, `is_core_topic`,
  `is_in_core_namespace`, `gate_one_checks`, `ProjectionTable` and
  `quote_identifier` in
  `event-sorcerer-wire/src/topic.rs`.
- `create_sql` and the other statements in
  `event-sorcerer-sdk/src/storage/projection.rs`.
- `count` and `probe` in `event-sorcerer-sdk/src/storage/event_store.rs`.
- `store_event` in `event-sorcerer-sdk/src/storage/demux.rs`.
- `classify_schema` in `event-sorcerer-sdk/src/storage/turso_db.rs`.
- `event-sorcerer-sdk-metrics/src/health.rs` (`HEALTH_TOPIC`) and
  `event-sorcerer-sdk-metrics/src/sample.rs` (`METRICS_TOPIC`).
- `dev-single/bootstrap.bundle` and `dev-cluster/bootstrap.bundle`.
- `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`, which
  amends ADR 0010, ADR 0013 and ADR 0014.

## Grill Log

### 2026-12-05

- Q: Prefix convention (`metrics_*`), an `es_` exception for the metrics crate, or a real `{ namespace }` attribute on topics? — A: A real namespace attribute. Future system crates, community crates and user crates each need their own unique namespace, which a naming convention cannot guarantee.
- Q: Is the namespace a separate field (header, registry body, `es_events` column, route segment) or part of the topic name? — A: Part of the name, as `{namespace}.{name}` (for example `metrics.health`). A name without a dot is in the user's default namespace; `es` is the core's namespace, which `es.evict` already fits. The header, registry key, event column and route stay a single string.

### 2026-12-06

- Q: Name rule for namespaced projection types? — A: At most one level (`name` or `ns.name`); each segment matches `^[a-z][a-z0-9_]*$`; the whole qualified name is at most 63 characters; `es`/`es_*` and `sqlite`/`sqlite_*` stay reserved for the core as a namespace or undotted name; a non-core plain topic may not start with `es.`. (Proposed, and not objected to.)
- Q: SQLite has no namespaces short of `ATTACH DATABASE`. Use `ATTACH`, quoted identifiers, or a `__` prefix mapping in table names? — A: Quoted identifiers. The table is literally `"ns.name_projections"`, so every SQL statement that names a projection table must quote it. `ATTACH` was ruled out: SQLite does not commit atomically across attached files in WAL mode, the default limit is 10 attached databases, checkpoints would span several files, and Turso's support is uncertain. The `__` mapping was rejected so that table names match type names.
- Q: Move the core registry into the `es` namespace (`es_topics` → `es.topics`)? — A: Yes. Every core topic other than the group-topic (a UUID) is then under `es.`; the `es_` prefix rule remains only to protect core table names such as `es_events`. Bootstrap bundles, registry constants and tests change.
- Q (stated assumptions, not objected to): Migration, and the metrics crate's names? — A: No migration or compatibility shim; no deployed group must keep loading old data. The metrics crate's topics become `metrics.samples` and `metrics.health`. A crate claims its namespace by its name, by convention; the name rule does not enforce that.

### 2026-12-07

- Q: Namespace ownership is only a convention — enforce it? — A: No; convention is fine, recorded in ADR 0022. Rejected: registry-recorded owners, UUID namespaces. Enforcement, if ever needed, belongs in access control, as Postgres does with schemas.
