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

## Blocked by

- `issues/resolved/resolved-01a246e2-e7dd-70c6-9ab7-86d2de4d3103-health-projector-leader-only.md`:
  resolved. Where the health projector runs is chosen per node with
  `--health-projector` (`api/src/cli.rs:368@840631dfed67`): `when-leader`
  (the default, so by default only the leader runs it), `on` (whatever the
  node's role) or `off`. Every running projector writes through
  `HttpForwarder` (`api/src/metrics.rs:278@840631dfed67`), and several nodes may
  run it at once. Who posts the watchdog event, and whether the leader's
  own sample already acts as the tick, can now be decided on that basis;
  the watchdog cannot assume that any particular node runs the projector.

## Related

- `issues/issue-01a24cb0-ad92-75f1-86f7-4708ad001b8c-health-rules-beyond-liveness.md`:
  threshold rules such as "node X has used 90% of its RAM", split out of
  this issue during the grill.

## Grill Log

### 2026-12-05

- Q: Does a watchdog add anything beyond the leader's own `metrics.sampled`
  event, given that the projector runs only on the leader? — A: The premise
  is wrong. The projector was not meant to be confined to the leader; that
  is now tracked separately (see "Blocked by").
- Q: Can raft's heartbeat serve as the tick? — A: Open. Raft heartbeats
  are not log entries, so the projector can't read them. The leader's
  `RaftMetrics` (openraft 0.9.24) does expose `millis_since_quorum_ack`
  and a per-follower `replication` map. A per-follower heartbeat
  timestamp may need openraft 0.10 (unconfirmed).
- Q: The user wants the watchdog to check more than liveness, for
  example "node X has used 90% of its RAM". Should this issue grow to
  cover threshold rules? — A: No, split it. This issue covers liveness
  only: a silent node times out without needing another node's sample.
  Threshold rules (host statistics in samples, a rule format, how a
  verdict is reported) go in a separate issue, filed through
  event-sorcerer-secretary.
