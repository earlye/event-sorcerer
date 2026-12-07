# The health projector runs only on the leader, which was not intended

## Context

Found by the session that is grilling
`issues/issue-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
(branch `earlye/fdf7e6fb2479/health-inactivity-watchdog`). The user says that
the health projector was not supposed to be confined to the leader. Today it
is. Code references are as of main 62cbb62.

- `start` in `api/src/metrics.rs` (around lines 182-210) starts the health
  projector with the `while_leader()` predicate and writes through a
  `LocalForwarder`. The emitter, by contrast, writes through an
  `HttpForwarder`, so that a follower's samples reach the leader.
- The doc comment on `start` gives the current reason: only the leader's
  projector should write the `health` projection. If a node loses leadership
  mid-write, the write should fail as a routine `ForwardToLeader` rather than
  reach the new leader as rows that the new leader's projector did not decide
  on.
- `while_leader()` and `always()` are defined in
  `event-sorcerer-sdk-metrics/src/health.rs` (around lines 446-453), next to
  the `ActivePredicate` type.
- ADR 0014 says that the projector is External tier, and that its rows'
  `es-source-index` is the projector's `last_applied` raft index.

Fixing this means deciding where the projector should run instead (every
member, say, with `always()`), how its writes reach the leader, and whether
the reason in the doc comment still holds. With `es-source-index` set from
`last_applied`, a write from a projector that is behind may already be
ordered correctly. That has not been checked.

## Blocking

- `issues/issue-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
  — the watchdog's design depends on where the projector runs.

## Relevant files

- `api/src/metrics.rs` — `start`, its doc comment, and the choice of
  `while_leader()` and `LocalForwarder`.
- `event-sorcerer-sdk-metrics/src/health.rs` — `ActivePredicate`,
  `while_leader()`, `always()`, `spawn_health_projector`.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`

## Grill Log

### 2026-12-07

- Q: Where should the projector run, and how do its writes reach the
  leader? — A: On every member, with `always()`, writing through
  `HttpForwarder` (the emitter's path). The apply-side guard in `upsert_row`
  (`event-sorcerer-sdk/src/storage/projection.rs`) already drops any write
  whose `es-source-index` is not newer than the stored row's, and
  `store_projection_entry` (`demux.rs`) already treats that as the ordinary
  race between projector replicas. Rows carry no projector-node data, so the
  doc comment's reason for leader-only no longer holds. Rejected: computing
  on every member but writing only while leading, which saves write traffic
  but leaves followers computing verdicts they never publish.
