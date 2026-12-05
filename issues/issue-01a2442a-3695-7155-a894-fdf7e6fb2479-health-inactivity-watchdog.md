# Add a watchdog that times out silent nodes in the health projection

## Context

Raised during the grill of
`issues/issue-01a242ae-f76d-72c6-94ca-9337af27c593-health-projector-projection-rows.md`.

The health projector (`event-sorcerer-sdk-metrics/src/health.rs`) judges
staleness against the timestamp of the newest sample that it has folded
(`HealthFold::newest_at`), not against the wall clock. The unit test
`a_node_whose_clock_runs_ahead_does_not_make_the_others_stale` relies on
that. A silent node is therefore marked `Down` only when some other node's
sample arrives, usually the leader's own. If no samples arrive at all, no
node times out.

The user proposed a separate watchdog that posts an event on a timer. That
event would let the projector re-judge health, and because it is a log
entry, it also raises the log index. The projection rows use the
projector's `last_applied` raft index as `es-source-index`, so each write
after the watchdog's event still orders correctly.

## Relevant files

- `event-sorcerer-sdk-metrics/src/health.rs` — `HealthFold`, `newest_at`,
  `HealthConfig::stale_after`.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`
