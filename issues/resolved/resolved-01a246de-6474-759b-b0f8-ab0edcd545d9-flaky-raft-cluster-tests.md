# Raft timing tests in api/tests/cluster.rs fail intermittently in CI

## Context

Reported by the session that finished PR #57 (ws-time-until-never-ends).
The cluster tests in `api/tests/cluster.rs` fail from time to time in CI. This
happens on main as well as on PR branches, and a rerun with no code change
passes.

### Evidence

- **PR #57, run 47487391930, head 10dde59.**
  `add_learner_checks_that_it_can_reach_the_learner` failed. Its last
  `add-learner` call
  (`cluster.rs add_learner_checks_that_it_can_reach_the_learner() :3446@840631dfed67`)
  got 503 with the body `has to forward request to: None, None`. So at that moment the 3-node raft
  group had no known leader. The other 48 cluster tests passed. When the job
  was rerun with no code change, all 49 passed.
- **Main's own CI has failed on other tests in the same file:**
  - `every_member_compacts_its_log_past_a_completed_purge`, run 47472074717;
  - `three_node_convergence_and_leader_failover`, run 47411407982.
- PR #57 is not the cause. Its only change to `cluster.rs` passes a new grace
  argument to `router(...)`, and only the `/ws` routes use that value.

## Root cause hypothesis

Not verified. These tests assume that a leader is elected, or stays elected,
within a fixed time. On a loaded CI runner, an election can take longer than
that, or a re-election can happen in the middle of a test.

## Next steps

Possible fixes:

- make the tests wait for a stable leader before they act;
- retry a request that fails with "forward request to: None".

Before choosing, read the failing job logs to see whether each failure has
the same signature (no known leader).

### Reading CI logs from a worktree session

The worktree sandbox blocks `gh run view --log-failed`, because it writes to
`~/.cache/gh`. Read a job's log with
`gh api repos/earlye/event-sorcerer/actions/jobs/<job_id>/logs` instead.

## Relevant files

- `api/tests/cluster.rs` — the cluster tests; `add-learner` call near line 2948.

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
