# Move the metrics health projector to projection rows

## Context

Requested by the user from the metrics-as-events-convention session
(`issues/resolved/resolved-019f6761-f077-7d30-9f81-a01008c7b80c-metrics-as-events-convention.md`), after PRs #46 and #48 merged.

- PR #46 added the `event-sorcerer-sdk-metrics` crate. Its health
  projector (`spawn_health_projector` in
  `event-sorcerer-sdk-metrics/src/health.rs`) runs on the leader. It folds
  `metrics.sampled` events from the `metrics` topic into per-node health,
  then writes that health back as `health.updated` events on a `health`
  topic, sent through the `MetricsForwarder`.
- PR #48 (projections-api) added projection writes:
  `projection-entry.upserted` and `projection-entry.deleted` with the
  `es-source-index` header, tombstones, `node.projection_writes()`,
  `read_projection_page`, and `/ws/v1` projection subscriptions.
- The doc comment in `health.rs` already says that the SDK applies
  projection writes, but that the projector has not moved to them yet.

## Work

- Have the health projector write one projection row per node, keyed by
  node id, with `projection-entry.upserted`. Its `es-source-index` points
  at the sample that it folded.
- Write `projection-entry.deleted` (a tombstone) when a node leaves the
  membership.
- Decide whether to retire the `health` topic and the `HEALTH_UPDATED`
  events, or keep them beside the projection.
- Update ADR 0014 and the `health.rs` doc comment to match.

## Open questions

- Metrics events have a 14-day TTL. How does that interact with a health
  row whose `es-source-index` refers to a sample that has since expired?

## Related

- `issues/issue-01a24297-fbd4-7353-9560-6b80d57d7b28-projection-ttl-expiry-not-announced.md`
  — TTL expiry of projection rows is not announced to subscribers.

## Relevant files

- `event-sorcerer-sdk-metrics/src/health.rs` — `spawn_health_projector`,
  `HEALTH_UPDATED`, and the doc comment.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`

## Grill Log

### 2026-12-04

- Q: Retire the `health` topic and `HEALTH_UPDATED`, or keep them beside the projection? — A: Retire them. Nothing but the projector itself (and one cluster test) reads them, and an ordinary event on `health` would auto-create it as a plain topic, which can then never be declared a projection type. The projector reads its own rows back with `read_projection_page` instead of re-reading the topic.
