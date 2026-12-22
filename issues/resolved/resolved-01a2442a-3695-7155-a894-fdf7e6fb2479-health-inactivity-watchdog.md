# Add a watchdog that times out silent nodes in the health projection

## Context

Raised during the grill of
`issues/issue-01a242ae-f76d-72c6-94ca-9337af27c593-health-projector-projection-rows.md`.

The health projector (`event-sorcerer-sdk-metrics/src/health.rs`) judges
staleness against the timestamp of the newest sample that it has folded
(`HealthFold::newest_at`), not against the wall clock. The unit test
`a_node_whose_clock_runs_ahead_does_not_make_the_others_stale` relies on
that. A silent node is therefore marked `Down` only when some other node's
sample arrives. If no samples arrive at all, no node times out.

While the projector writes into its own group, a live leader's own
`metrics.sampled` event already acts as the tick. The gap appears when a
projector projects elsewhere (another group or an external service): it can
outlive the leader of the group it reads, and then no sample arrives and no
log event can be posted.

## Decisions

- The watchdog is a **projector-local timer on a monotonic clock**, not a log
  event. The projector records `Instant::now()` when it folds each node's
  sample. On a timer it re-judges every node, and a node not heard from in
  `stale_after` is `Down`. Local receipt time avoids clock skew between
  nodes. Accepted trade-off: the projection is no longer a pure function of
  the log, because replaying the same log later can give different verdicts.
- `storage/projection.rs` drops a write whose `source_index` does not exceed
  the stored row's, and a timer re-judge runs at an unchanged `last_applied`.
  So the timer applies only to sinks that do not order by `last_applied`.
  Rejected: a synthetic index above `last_applied` (a later real entry could
  carry a lower index and lose) and bypassing the `source_index` guard.
- **Sink abstraction (in scope).** A trait for where the projector delivers
  verdicts. A sink receives only the nodes whose health changed, as
  `apply(changes, at)`, where each change holds the node, the old health, and
  the new health. The projector keeps a baseline per sink. A failed delivery
  leaves the baseline unchanged. The next delivery attempt (any watch change
  or timer tick) sends the current verdicts' difference from the baseline,
  which need not be the change that failed. Whether a sink orders by `last_applied` is a method on the trait; the
  timer drives only sinks that return false. Rejected: sending every sink the
  full verdict set and making each sink de-duplicate.
- Sinks in scope: the in-group projection sink (today's `LocalForwarder`
  path, which keeps reading the stored rows as its own state and keeps the
  timer off), a broadcast sink (fans out to a collection of sinks, one
  baseline per child so that one failing child does not stop the others), and
  a console/file sink (stdout, stderr, or a file). Datadog, Slack, and
  PagerDuty sinks are out of scope.
- Where the projector runs is chosen per node (`--health-projector`) and is unchanged by this issue.

## Relevant files

- `event-sorcerer-sdk-metrics/src/health.rs` — `HealthFold`, `newest_at`,
  `HealthConfig::stale_after`, `ActivePredicate`, `deliver`, `recheck`.
- `event-sorcerer-sdk/src/storage/projection.rs` — the `source_index` guard.
- `api/src/metrics.rs` — `start`, which wires the projector to a forwarder.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`

## Related

- `issues/resolved/resolved-01a246e2-e7dd-70c6-9ab7-86d2de4d3103-health-projector-leader-only.md`:
  resolved: where the projector runs is chosen per node with `--health-projector`. It does not block this issue.
- `issues/issue-01a24cb0-ad92-75f1-86f7-4708ad001b8c-health-rules-beyond-liveness.md`:
  threshold rules such as "node X has used 90% of its RAM", split out of
  this issue during the grill.

## Open question (not blocking)

Raft heartbeats are not log entries, so the projector cannot read them as a
tick. openraft 0.9.24's leader `RaftMetrics` exposes `millis_since_quorum_ack`
and a per-follower `replication` map. The local timer makes this unnecessary.

## Grill Log

### 2026-12-05

- Q: Does a watchdog add anything beyond the leader's own `metrics.sampled`
  event, given that the projector runs only on the leader? — A: The premise
  is wrong. The projector was not meant to be confined to the leader; that
  is now tracked separately.
- Q: Can raft's heartbeat serve as the tick? — A: Open, and made unnecessary
  by the local timer (see Decisions).
- Q: Should this issue grow to cover threshold rules such as "node X has
  used 90% of its RAM"? — A: No, split it. This issue covers liveness only.
  Threshold rules go in a separate issue.

### 2026-12-21

- Q: Is a watchdog needed at all, given that the leader's own sample moves
  `newest_at`? — A: Yes. The projector may project elsewhere, so it can
  outlive the leader of the group it reads.
- Q: Log event or projector-local timer? — A: Projector-local timer; loss of
  log-purity accepted.
- Q: How are timer verdicts written, given the `source_index` guard? — A: The
  timer applies only to sinks that do not order by `last_applied`.
- Q: Is the sink abstraction part of this issue? — A: Yes: the trait, the
  in-group sink, a broadcast sink, and a console/file sink. Datadog, Slack,
  and PagerDuty sinks are out.
- Q: What does a sink receive? — A: Per-sink transitions only, with a
  baseline per sink.
- Q: Should the `health-projector-leader-only` blocker be dropped? — A: Yes.
