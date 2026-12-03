# `/cluster/add-learner` accepts a learner that it never checks

## Context

Split out of
`issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.
The test `add_learner_accepts_a_learner_that_cannot_be_reached` in
`api/tests/cluster.rs` recorded the behaviour before the fix.

The rest of this section describes the code before the fix.

`/cluster/add-learner` answers 200 at once in two cases where the
learner can never catch up:

- nothing listens at the learner's `base_url`;
- a node listens there, but under a different id, so it refuses every
  RAFT request for the given id with 421.

The route records the learner either way, and
`/cluster/promote-learners` will then promote it. In a three-voter
group, the joint configuration and the new one each reach a majority
without the new member, so the promotion succeeds and leaves the group
with a voter that never answers. That lowers the group's fault
tolerance without any error.

The handler calls `raft.add_learner(id, node, true)`, which asks
openraft to block until the learner is up to date. openraft counts a
learner as up to date once it is within `replication_lag_threshold`
entries of the leader (5000 by default, and this project does not
override it). A young group's whole log is shorter than that, so the
call returns as soon as the leader's replication metrics list the
learner, whether or not anything has been replicated. Also, in
openraft 0.9.24 the blocking wait uses a 100-year timeout and its
result is only logged: `add_learner` returns `Ok` regardless. So the
fix needs its own checks; tuning openraft config is not enough.

## Plan

### `add-learner`

1. **Preflight, before committing anything.** `GET` the learner's
   `/cluster/{group}/metrics`, derived from `base_url` the way
   `spawn_bootstrap` (`api/src/lib.rs`) derives it. Bound it with a
   short timeout.
   - No usable answer (connect error, timeout, non-2xx, unparseable
     body) → **502**, body names the URL and the error.
   - Answers with a different `id` → **409**, body says "base_url
     answered as node X, not Y".
2. **Commit** the learner (`raft.add_learner`). Don't rely on its
   blocking wait.
3. **Replication check.** Wait up to a fixed **10 s** for the leader's
   `RaftMetrics.replication[learner]` to become `Some(_)`. That proves
   RAFT traffic gets through. It means replication has started, not that
   the learner has caught up. If the leader has purged early entries,
   `Some` arrives only after a checkpoint transfer.
   - Still `None` at the deadline → **504**. Leave the learner
     registered (no rollback). The body says it stays registered, that a
     retry resumes the wait, and that no admin route removes a learner
     (`remove-voters` skips an id that is not a voter).

### `promote-learners`

Record the leader's last log index when the request arrives. Wait up to
the same 10 s for every requested learner's `replication[id]` to reach
it. If all do, call `change_membership`. If any doesn't,
promote none and answer **504**, naming each lagging learner and its
matched index (or "none"). The gap between the check and the joint
commit is accepted.

### Other

- 421 stays reserved for the RAFT router (see
  `issues/resolved/resolved-01a220e2-b3a6-7ce7-8b22-c7eab1d871a1-admin-client-errors-as-500.md`).
- Invert `add_learner_accepts_a_learner_that_cannot_be_reached` to
  assert 502 (unreachable), 409 (wrong id), that neither is recorded,
  and add coverage for the 504 paths and for promote-learners refusing a
  learner that has gone away.
- Update the documented statuses in `dev-cluster/tmprocs.yml`.
- A configurable wait belongs with
  `issues/issue-01a22ac8-a7e8-77f5-846f-4ff5e9704d93-raft-timeouts-as-group-configuration.md`.

## Relevant files

- `api/src/routes/admin.rs` — `add_learner`, `promote_learners`,
  `membership_refusal`.
- `api/src/lib.rs` — `spawn_bootstrap`'s metrics discovery.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::add_learner`,
  `promote_learners`.
- `dev-cluster/tmprocs.yml` — operator runbook and statuses.
- `api/tests/cluster.rs` — `add_learner_checks_that_it_can_reach_the_learner`
  (formerly `add_learner_accepts_a_learner_that_cannot_be_reached`) and
  `promote_learners_refuses_a_learner_that_has_gone_away`.

## Grill Log

### 2026-12-01

- Q: What should `add-learner` check before it answers 200? — A: Both,
  in order. First a preflight: `GET` the learner's
  `/cluster/{group}/metrics` (derived from `base_url` the way
  `spawn_bootstrap` does) and refuse if it does not answer or reports a
  different `id`; nothing is committed in that case. Then, after the
  learner is committed, wait a bounded time for the leader's
  `RaftMetrics.replication[learner]` to become `Some(_)`, which proves
  that RAFT traffic gets through. This checks that replication has
  started, not that the learner has caught up. In a group whose leader
  has purged early entries, `Some` arrives only after a checkpoint
  transfer, so "started" can include one.
- Q: What status does each refusal get? — A: Preflight gets no usable
  answer (connect error, timeout, non-2xx, unparseable body) → 502.
  Preflight answers with a different `id` → 409. Learner committed but
  `replication[learner]` still `None` at the deadline → 504. Each body
  says what happened (e.g. "base_url answered as node X, not Y"). 421
  stays reserved for the RAFT router.
- Q: On the 504, roll the learner back, and how long is the wait? — A:
  Leave it registered (a learner doesn't count toward quorum; a rollback
  is another membership change that can fail; re-adding is a no-op in
  openraft, so a retry resumes the wait). The 504 body says that it stays
  registered and how to remove it. The wait is a fixed 10 s; making it
  configurable belongs with `raft-timeouts-as-group-configuration`.
- Q: Should `promote-learners` also check learners? — A: Yes. Wait up
  to 10 s for each requested learner to reach the leader's last log
  index as of the request; otherwise promote none and answer 504 naming
  the laggards. Refusing only `None` entries was rejected because it
  would pass a learner that acknowledged once and then went away.
