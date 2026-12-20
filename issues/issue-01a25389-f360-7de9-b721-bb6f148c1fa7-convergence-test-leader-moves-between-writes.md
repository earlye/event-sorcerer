# The convergence test fails when leadership moves between its large writes

## Context

Split out of
`issues/resolved/resolved-01a24dff-7c78-7346-8119-47284d1866f5-large-bundle-replication-stalls.md`,
which recorded this as a second failure mode of
`three_node_convergence_and_leader_failover`. That issue's fix, which moved the
cluster tests to a multi-threaded runtime, was aimed at a different failure,
where a follower never received a 3 MiB entry. It does not address this one.

### What was observed (verified from the CI log)

- On PR #62, CI run 47841341815 (`test` job, head `d279207`) failed
  `three_node_convergence_and_leader_failover`. The 1 MiB publish succeeded
  and replicated to every node. Then the 3 MiB publish to the same node was
  refused, because that node was no longer the leader.
- The panic is at `api/tests/cluster.rs:391@840631dfed67`. The log shows:
  `3145728-byte publish -> WsError { code: "unavailable", message: "not the
  leader; forward to: Some(Node { ... port: Some(19103), ... })" }`.
- The test passed on the next head, `627c060`, with no change to the test.
- That run used the single-threaded `#[tokio::test]` runtime, from before the
  switch to `multi_thread`.

### Hypotheses (low confidence, not verified)

- A slow large append delayed the leader's heartbeats long enough for a
  follower to time out and start an election.
- On the single-threaded runtime, blocking Turso calls by one node could
  delay another node's heartbeat task in the same way. If that is the cause,
  the switch to `multi_thread` makes this failure less likely but does not
  rule it out.

The log does not show why leadership moved. Debug logs that show an election
starting while a large entry was being replicated would support the first
hypothesis. An election that started before either large publish was sent
would rule it out.

### Related

- `issues/issue-01a25185-c1ec-76d6-bdd4-4303ed755b74-voter-routes-test-leader-change-flake.md`
  covers the same kind of failure, a leader change during the test, in the
  voter routes test.
- PR #60 fixed leader-change flakes in two other cluster tests by having them
  follow the current leader.

## Possible fixes (not chosen)

- Make the test send each publish to whichever node is the leader at that
  moment, as PR #60 did for the other two tests. This hides a leader change
  rather than explaining it.
- First find out why leadership moved, using debug logs from a failing run,
  and fix the cause if it is in our code.
