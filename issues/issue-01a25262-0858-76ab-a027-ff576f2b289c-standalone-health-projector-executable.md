# Run the health projector as a standalone executable

## Context

The health projector (`spawn_health_projector` in
`event-sorcerer-sdk-metrics`) runs inside the `api` process. The issue
`health-projector-leader-only` (PR #66) made its placement tunable with a
per-node `api` CLI flag (`on` / `off` / `when-leader`, default
`when-leader`). That flag is the interim answer. The user wants a separate
executable that connects to a group through `event-sorcerer-client-sdk` and
runs the projector there, outside any member, with its writes going to the
leader.

What is known so far:

- `spawn_health_projector` takes an `Arc<EventSorcererNode>` and reads the
  node's local replica: the `metrics` topic with `read_after`, the current
  `health` rows with `read_projection_page`, and `RaftMetrics` for its
  activation predicate and `last_applied`. A client-SDK process has none of
  these locally, so the projector needs a read path that works over the
  client SDK.
- Each write stamps `es-source-index` from `last_applied`, and the fold is
  bounded so that it never reads past that index. A remote projector needs
  an equivalent index from the group, or the guard in `upsert_row` cannot
  order its writes against other projectors' writes.
- Writes already go through `HttpForwarder`, which posts to the leader's
  `/events/v1/{group}`. A leader whose `--allowed-event-kinds` leaves out
  the projector's kinds refuses those writes.

## Relevant files

- `event-sorcerer-sdk-metrics/src/health.rs` — `spawn_health_projector`,
  `run`, `catch_up`, the module doc "Why it can run anywhere".
- `api/src/metrics.rs` — `start`, `HttpForwarder`.
- `event-sorcerer-client-sdk/` — the SDK that the executable would use.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`

## Related

- `issues/resolved/resolved-01a246e2-e7dd-70c6-9ab7-86d2de4d3103-health-projector-leader-only.md`
