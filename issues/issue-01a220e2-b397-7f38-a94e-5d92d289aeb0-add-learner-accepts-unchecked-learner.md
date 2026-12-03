# `/cluster/add-learner` accepts a learner that it never checks

## Context

Split out of
`issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.
The test `add_learner_accepts_a_learner_that_cannot_be_reached` in
`api/tests/cluster.rs` records the current behaviour.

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
learner, whether or not anything has been replicated.

## Scope

- Decide what `add-learner` should check before it answers 200: that
  the learner answers at all, that it answers under the given id, that
  it has caught up, or some combination.
- Decide what status a refusal gets. See
  `issues/resolved/resolved-01a220e2-b3a6-7ce7-8b22-c7eab1d871a1-admin-client-errors-as-500.md`.
- Invert the assertions of `add_learner_accepts_a_learner_that_cannot_be_reached`
  to match.

Open question:

- Should `promote-learners` also refuse to promote a learner that has
  not caught up, since a learner can go away after `add-learner`
  succeeded?

## Relevant files

- `api/src/routes/admin.rs` — `add_learner`.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::add_learner`.
- `api/tests/cluster.rs` — `add_learner_accepts_a_learner_that_cannot_be_reached`.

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
