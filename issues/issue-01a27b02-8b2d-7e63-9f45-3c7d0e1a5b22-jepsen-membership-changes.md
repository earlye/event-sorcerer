# Add membership changes to the Jepsen test

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

Drive cluster membership changes while faults run, using the admin routes
`/cluster/{group}/init`, `/cluster/{group}/add-learner`,
`/cluster/{group}/promote-learners`, `/cluster/{group}/remove-voters`,
and `/cluster/{group}/metrics`.

Why it matters: membership change is a classic place for Raft
implementations to lose data or allow two quorums. Group creation needs
peer agreement (ADR "group creation requires peer agreement") and group
bootstrap is an operator-supplied bundle (ADR "group bootstrap is an
operator-supplied bundle"), so init must be exercised with those rules in
force.

Scenarios:

- Add a learner, promote it, and remove a voter while partitions, kills,
  and pauses run.
- Wipe a node's data directory and rejoin it as a fresh learner.
- Remove the current leader.
- Concurrent or repeated membership requests, including retries after a
  timeout.

Claims to check:

- No acknowledged write is lost across any membership change.
- Never two disjoint quorums (no split brain) during joint or sequential
  changes.
- Learners do not count toward quorum until promoted.
- A wiped and rejoined node converges to the same state as the others.
- The `metrics` route reports membership consistent with what the test
  last committed.

Related: the checkpoint catch-up issue
(`jepsen-checkpoint-catch-up`), since a wiped node rejoins via a
streamed checkpoint.
