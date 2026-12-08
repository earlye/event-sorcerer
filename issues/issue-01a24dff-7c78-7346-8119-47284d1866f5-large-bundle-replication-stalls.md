# A 3 MiB bundle sometimes never replicates to one follower

## Context

Split out of
`issues/resolved/resolved-01a246de-6474-759b-b0f8-ab0edcd545d9-flaky-raft-cluster-tests.md`.
That issue named three flaky cluster tests. PR #60 fixed the two that failed
because the leader changed during the test. It deliberately left this one
alone: the replication check in `three_node_convergence_and_leader_failover`
was not loosened, because a longer wait would hide the problem rather than
fix it.

### What was observed (verified from the CI log)

- CI run 47411407982 on `main` failed
  `three_node_convergence_and_leader_failover` (`api/tests/cluster.rs`) with
  `a 3145728-byte bundle did not replicate to every node`.
- The leader accepted and committed the 3 MiB publish, but one follower
  never received the entry within the test's 20 s wait.
- In the log, the wait ran from about 19:46:20 to 19:46:40. The other cluster
  tests had finished by about 19:46:23, so the runner was mostly idle during
  the stall. That makes plain CPU starvation an unlikely explanation.

### A second failure mode: leadership moved between the writes (verified from the CI log)

- On PR #62, CI run 47841341815 (`test` job, head `d279207`) failed
  `three_node_convergence_and_leader_failover` in a different way. The
  1 MiB publish succeeded and replicated to every node. Then the 3 MiB
  publish to the same node was refused because that node was no longer
  the leader. The panic is at `api/tests/cluster.rs:384@1ea1b1a`, and the
  log shows:
  `3145728-byte publish -> WsError { code: "unavailable", message: "not
  the leader; forward to: Some(Node { ... port: Some(19103), ... })" }`.
- The test passed on the next head, `627c060`, with no change to the
  test.
- PR #60 fixed leader-change flakes in two other cluster tests but left
  this test alone, so no other issue tracks this failure mode.

Hypothesis (low confidence, not verified): this may share a cause with
the stall above. A slow large append could delay the leader's heartbeats
long enough for a follower to time out and start an election. The log
does not show why leadership moved, so this is only a guess. Debug logs
that show an election starting while a large entry was being replicated
would support it; an election that started before either large publish
was sent would rule it out.

### Root cause hypothesis (moderate confidence, not verified)

openraft 0.9.24 gives each append-entries RPC a timeout equal to
`heartbeat_interval` (openraft crate, version 0.9.24, file
`src/replication/mod.rs`, around line 435: `the_timeout =
Duration::from_millis(self.config.heartbeat_interval)`). Our heartbeat
defaults to 100 ms. If a follower cannot receive and persist a 3 MiB entry
within 100 ms, the RPC times out. If every retry also takes longer than
100 ms, that follower never catches up, while the leader still commits with
the other follower's vote.

3 MiB is far below the default `--max-bundle-bytes` (64 MiB at a 100 ms
heartbeat). So if this is right, it is a production problem, not only a
test problem.

One fact argues against the hypothesis, or at least limits it. The doc
comment on `DEFAULT_MAX_BUNDLE_BYTES` (`api/src/cli.rs:13-30@8ef64ec`)
records a measurement on loopback in a release build: bundles up to 256 MiB
all reached every member, and from about 48 MiB some `append_entries` calls
timed out, were sent again, and still succeeded. So retries do normally
get through. The hypothesis needs something that makes a 3 MiB entry take
longer than 100 ms on every attempt in CI, for example the debug build, the
CI runner's disk, or something that holds the follower's write path. That
part is unknown.

### What would confirm or rule it out

- Debug logs from the leader's replication task that show repeated
  append-entries `Timeout` errors for that follower (openraft logs
  `append_entries res` at debug level, just after the timeout).
- A local reproduction with a large bundle and a deliberately slowed
  follower, for example a delay injected into the follower's append path.

## Possible fixes (not chosen)

- Raise the per-RPC timeout for append-entries, or set it apart from the
  heartbeat. openraft 0.9.24's `Config` has `install_snapshot_timeout` (used
  for snapshots only) and the deprecated `send_snapshot_timeout`, but no
  separate append-entries timeout, so this may need an openraft change or a
  timeout applied inside our own network layer.
- Cap the entry size below what reliably replicates within the heartbeat,
  which would mean lowering `--max-bundle-bytes`'s default.
- Split large bundles into several smaller entries.

## Relevant files

- `api/tests/cluster.rs:251@8ef64ec` — `three_node_convergence_and_leader_failover`.
- `api/tests/cluster.rs:371@8ef64ec` — the loop that publishes the 1 MiB and
  3 MiB bundles.
- `api/tests/cluster.rs:387-397@8ef64ec` — the 20 s wait and the panic
  message seen in CI.
- `event-sorcerer-sdk/src/node.rs:299-306@8ef64ec` — where the openraft
  `Config` is built; `heartbeat_interval` comes from `RaftTimeouts`.
- `api/src/cli.rs:13-30@8ef64ec` — `DEFAULT_MAX_BUNDLE_BYTES` and the
  measurement that it is based on.
- `issues/issue-01a22ac8-a7e8-77f5-846f-4ff5e9704d93-raft-timeouts-as-group-configuration.md`
  — related: the raft timeouts, including the heartbeat, are per-member
  flags today.
