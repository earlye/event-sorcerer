# Health rules beyond liveness, such as "node X has used 90% of its RAM"

## Context

Split out of
`issues/resolved/resolved-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
by the user during its grill. The watchdog issue keeps liveness only: a
silent node times out without needing another node's sample. This issue
covers health rules about a node's resources, such as "node X has used 90% of
its RAM".

- Samples carry only raft metrics today (`Sample::from_metrics`,
  `event-sorcerer-sdk-metrics/src/sample.rs:152@840631dfed67`). They have no RAM, CPU or
  disk figures. So the emitter (`event-sorcerer-sdk-metrics/src/emitter.rs`)
  would first need to collect host statistics.
- The rules need a format, which includes deciding where thresholds are
  configured.
- A broken rule needs a way to report its verdict. Two ideas: a `Degraded`
  status on the node's `metrics.health` row, or separate alert events.

Neither the rule format nor the verdict is decided.

## Related

- `issues/resolved/resolved-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
  — liveness, which stays in that issue.
- `issues/resolved/resolved-01a246e2-e7dd-70c6-9ab7-86d2de4d3103-health-projector-leader-only.md`
  — where the projector runs decides which node checks the rules.

## Relevant files

- `event-sorcerer-sdk-metrics/src/sample.rs` — `Sample::from_metrics`.
- `event-sorcerer-sdk-metrics/src/emitter.rs` — where host statistics would
  be collected.
- `event-sorcerer-sdk-metrics/src/health.rs` — the health fold and its
  statuses.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`
