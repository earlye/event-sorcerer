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
- Q: Who declares `health` as a projection type? — A: The projector emits `topic.created { name: "health", asProjection: true }` every time it becomes active, because operators may turn health off and on while chasing performance or stability.
- Q: `topic.created` for an existing name is rejected ("already exists", `storage/demux.rs:699-704`). Work around it in the projector, or fix the core? — A: Fix the core in this issue: a `topic.created` that matches the existing registry row exactly is applied as a no-op; one whose attributes differ is still rejected. The projector then reads the registry to confirm that `health` is a projection type, and warns and stays idle if it is a plain topic or the group has no registry.
- Q: Name the projection `es_health`, add a topic namespace, or keep `health`? — A: Keep `health` (consistent with `metrics`). `es_*` is reserved for the core and the metrics crate is External tier. Topic namespaces are tracked as a separate issue.
- Q: What goes in each row's `es-source-index`? The node's own latest sample would carry the same index for an `Up` and a later `Down` write, and the guard silently drops the second. — A: The projector's `last_applied` raft index at the time of the write. Each health write is itself a later log entry, so the index strictly increases across writes, rebuilds and leader changes. This also answers the TTL open question: nothing dereferences `es-source-index`, so an expired sample does not matter. The user noted that a node can time out from inactivity with no new sample; a separate watchdog that posts an event (bumping the log index) could own that.
- Q: What happens when a node leaves, and do health rows expire? — A: A node outside the leader's membership gets a tombstone (`projection-entry.deleted`) with `es-deleted-by` = the `es-id` of the leader sample that first showed it missing, and `es-source-index` = `last_applied`. The `Removed` status is dropped. The `health` type has no `ttlMillis` and no `tombstoneTtlMillis`.
- Q: Track the inactivity watchdog separately? — A: Yes: `issues/issue-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`.
