# The voter routes test fails when the leader changes during the test

## Context

`voter_routes_are_idempotent_and_show_a_mistyped_id_as_still_a_voter` in
`api/tests/cluster.rs` failed once in CI because leadership moved to
another node partway through the test. A re-run passed with no code change.

### What was observed (verified from the CI log)

- On PR #62, CI run 47871344431 (job 146811342752, head `270f4f1`) failed
  this test.
- The panic is in `post_voter_change`, at
  `api/tests/cluster.rs:2897@840631dfed67`, which asserts that the response is
  a 200. The message was:
  `assertion left == right failed: remove-voters: has to forward request
  to: Some(<node id>), Some(Node { ... port: Some(19187) ... })`, with
  left 307 and right 200.
- So the node that the test posted to was no longer the leader. It answered
  with a 307 redirect instead of making the change.
- Port 19187 is node `d`, the node that the test adds as a learner and then
  promotes to voter. The failing call was `remove-voters`, and `d` was the
  new leader at that point. That places the failure in the second half of
  the test, after `d` was promoted. (The first `remove-voters` call, with
  only the mistyped id, runs before `d` joins, so `d` could not be leader
  then.)
- Re-running the failed job passed with no code change.
- PR #62 does not touch the voter or membership routes.

### What the test does

The test starts four nodes, bootstraps a three-voter group from `a`, `b` and
`c`, and looks up the leader once. It then sends every request to that
same node:

1. `remove-voters` with a mistyped id, which must leave every voter listed.
2. `add-learner` for `d`, then `promote-learners` for `d` twice, to show
   that a repeated promotion returns the same voter set.
3. `remove-voters` for one follower twice (the first time with the
   mistyped id as well), to show that a repeated removal returns the same
   voter set.

Each request goes through `post_voter_change`, which asserts a 200. The
test assumes that the node it looked up at the start stays leader for the
whole test. A leader change at any point fails the assertion with a 307
(or a 503 if the node knows no leader).

### How this relates to PR #60

`issues/resolved/resolved-01a246de-6474-759b-b0f8-ab0edcd545d9-flaky-raft-cluster-tests.md`
tracked the same kind of failure in two other cluster tests:
`add_learner_checks_that_it_can_reach_the_learner` (a 503 with
"has to forward request to: None, None") and
`every_member_compacts_its_log_past_a_completed_purge` (a write refused
with ForwardToLeader). Both tests also looked up the leader once and
assumed that it stayed leader.

PR #60 fixed those two by adding helpers that send each request to the
leader that every node agrees on, and repeat it on the new leader (for up
to 30 s) when the node answers that it is not the leader:

- `agreed_leader` waits until every node names the same leader.
- `post_admin_on_leader` posts to an admin route and retries a 307 or 503
  whose body contains openraft's "has to forward request to" text.
- `on_leader` and `submit_on_leader` do the same for in-process writes.

openraft commits nothing for a request that it refuses with
ForwardToLeader, so repeating it cannot apply the change twice.

This test was not one of the failures that PR #60 saw, so it still uses
`post_admin` through `post_voter_change` on a fixed node.

## Possible fix (not chosen, not verified)

Make `post_voter_change` (and the `add-learner` call) use
`post_admin_on_leader` over all four nodes instead of `post_admin` on one
fixed address. Because a refused request commits nothing, the test's
"attempt 1" and "attempt 2" checks would still test what they mean to: the
second attempt that reaches a leader is still a repeat of a change that
already applied.

Things to check before choosing this:

- The follower that the test removes is chosen as "not the leader" at the
  start. If leadership moves, that node might be the new leader when the
  test removes it. openraft allows a leader to remove itself, but the test
  would then be exercising a different path from the one it describes.
- Leadership moved to `d` right after `d` was promoted. The test's own
  comment already notes that a re-added node can depose the leader. It is
  not known why a newly promoted node took over here; it may simply be a
  slow CI runner.

## Related

- `issues/issue-01a24dff-7c78-7346-8119-47284d1866f5-large-bundle-replication-stalls.md`
  tracks other leader-change failures, in
  `three_node_convergence_and_leader_failover`.

## Relevant files

- `api/tests/cluster.rs:2895-2899@840631dfed67` — `post_voter_change`, which
  asserts the 200 that failed.
- `api/tests/cluster.rs:3138@840631dfed67` — the test.
- `api/tests/cluster.rs:2829-2847@840631dfed67` — `post_admin_on_leader`, the
  helper that PR #60 added.
- `api/tests/cluster.rs:2732@840631dfed67` — `agreed_leader`.
