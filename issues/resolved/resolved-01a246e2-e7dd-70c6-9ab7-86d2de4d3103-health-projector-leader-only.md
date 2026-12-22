# The health projector runs only on the leader, which was not intended

## Context

Found by the session that is grilling
`issues/resolved/resolved-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
(branch `earlye/fdf7e6fb2479/health-inactivity-watchdog`). The user says that
the health projector was not supposed to be confined to the leader. Today it
is. Code references are as of main 62cbb62.

- `start` in `api/src/metrics.rs` (around lines 182-210) starts the health
  projector with the `while_leader()` predicate and writes through a
  `LocalForwarder`. The emitter, by contrast, writes through an
  `HttpForwarder`, so that a follower's samples reach the leader.
- The doc comment on `start` gives the current reason: only the leader's
  projector should write the `metrics.health` projection. If a node loses
  leadership mid-write, the write should fail as a routine `ForwardToLeader`
  rather than reach the new leader as rows that the new leader's projector
  did not decide on.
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

- `issues/resolved/resolved-01a2442a-3695-7155-a894-fdf7e6fb2479-health-inactivity-watchdog.md`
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
  leader? — A (superseded on 2026-12-07, see the later entry: placement is a
  per-node flag, default leader-only; the safety argument and
  `HttpForwarder` still hold): On every member, with `always()`, writing through
  `HttpForwarder` (the emitter's path). The apply-side guard in `upsert_row`
  (`event-sorcerer-sdk/src/storage/projection.rs`) already drops any write
  whose `es-source-index` is not newer than the stored row's, and
  `store_projection_entry` (`demux.rs`) already treats that as the ordinary
  race between projector replicas. Rows carry no projector-node data, so the
  doc comment's reason for leader-only no longer holds. Rejected: computing
  on every member but writing only while leading, which saves write traffic
  but leaves followers computing verdicts they never publish.
- Q: `catch_up` captures `last_applied` before paging the `metrics` topic,
  so a projector can fold events past the index it stamps; two members can
  then submit different rows at the same `es-source-index` and the first to
  commit wins. Fix here or separately? — A: Fix in this PR if cheap: bound
  the read so nothing past the stamped index is folded, or stamp the index
  of the last event actually folded. If neither is simple, split it into
  its own issue instead of growing this PR.
- Defaults accepted without objection: rewrite the doc comment on `start`,
  and amend ADR 0014 in place (no new ADR) to say the projector runs on
  every member and why that is safe. (Superseded by the later 2026-12-07
  entry: ADR 0014 now says placement is per node.)

### 2026-12-07 (correction)

- User correction: the intent was that the projector may run on *any*
  node, that is, that its placement is tunable. It was not that every
  member runs it. Running it on every member changed the default, which
  was not wanted.
- Decided: a per-node `api` flag, `--health-projector`
  (`EVENT_SORCERER_HEALTH_PROJECTOR`), with `on` (`always()`), `off` (no
  projector on this node) and `when-leader` (`while_leader()`), default
  `when-leader` (`api/src/cli.rs:368@840631dfed67`,
  `api/src/metrics.rs:278@840631dfed67`). All writes go through the shared
  `HttpForwarder`. The work done for "every member" stays, because it is
  what makes a follower, or several nodes, safe to run the projector:
  the fold bounded by `up_to`, TTL eviction in the fold, per-kind refusal
  warnings, and the module doc's argument.
- A standalone executable that runs the projector through the client SDK
  is tracked in
  `issues/issue-01a25262-0858-76ab-a027-ff576f2b289c-standalone-health-projector-executable.md`.

## Plan (post-grill)

Step 1 is superseded by the 2026-12-07 correction: `start` takes the
`--health-projector` value and picks `always()`, `while_leader()` or no
projector; every projector shares the emitter's `HttpForwarder`.

1. (Superseded) `api/src/metrics.rs` `start`: use `always()` and `HttpForwarder` for the
   projector (share the emitter's forwarder); rewrite the doc comment.
2. `event-sorcerer-sdk-metrics/src/health.rs`: make the folded prefix agree
   with the stamped `es-source-index` (see above), or split out.
3. Amend ADR 0014's leader-activation wording.
4. Remove `while_leader()` if nothing uses it any more, or keep it if it is
   public SDK surface that embedders may want.

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
