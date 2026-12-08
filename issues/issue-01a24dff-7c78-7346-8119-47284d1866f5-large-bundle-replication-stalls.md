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

### Root cause (moderate confidence; confirm with the reproduction below)

openraft 0.9.24 gives each append-entries RPC a timeout equal to
`heartbeat_interval`, which defaults to 100 ms for us (openraft 0.9.24,
`src/replication/mod.rs`, around line 435). On a timeout it does not back
off. It resends the same entry in full straight away. It cannot make the
batch smaller, because `max_payload_entries` counts entries, not bytes.

A timed-out attempt loses its work only if the timeout fires before the
follower hands the request to openraft's core:

- The leader encodes the 3 MiB body inside the timeout
  (`event-sorcerer-sdk/src/network.rs:225-245@df15480`).
- The follower's axum handler collects and decodes the whole body, then
  calls `raft.append_entries`
  (`event-sorcerer-sdk/src/network/routes.rs:114-123@df15480`). That call
  passes the request to RaftCore over an unbounded channel. From then on,
  RaftCore finishes the append even if the leader disconnects.
- A resend of an entry that RaftCore already holds appends nothing, so
  retries after a successful hand-off cost almost nothing. A slow disk write,
  or a wait for the Turso connection lock that `apply()` also uses, can
  delay catching up but cannot cause a 20 s stall.

So the follower stays behind only if encoding, sending, collecting and
decoding 3 MiB takes longer than 100 ms on every attempt. In CI the likely
reason is the test runtime: `three_node_convergence_and_leader_failover`
uses a plain `#[tokio::test]` (`api/tests/cluster.rs:250@df15480`), which
runs on a single thread. All three nodes share that thread, and Turso calls
block it synchronously, so another node's disk work can push each transfer
past 100 ms.

The measurement in the doc comment on `DEFAULT_MAX_BUNDLE_BYTES`
(`api/src/cli.rs:13-30@8ef64ec`) fits this. It used a release build, and
retries of entries up to 256 MiB eventually succeeded there.

Nothing reports a follower that is stuck one entry behind. The health
projector flags a member as lagging only after 1,000 entries
(`event-sorcerer-sdk-metrics/src/health.rs:95@df15480`). openraft does log
each failed send at warn level.

This is a CI-only problem, because there is no production deployment.

## Chosen fix

1. Reproduce locally first. Add a test-only delay of about 150 ms before the
   follower decodes the append body, publish a 3 MiB bundle in a three-node
   cluster, and expect the follower to stay behind permanently. As a
   control, put the same delay inside the log store's `append` and expect
   the follower to catch up. If the first variant does not stall, stop and
   report back instead of changing the runtime. The delays are for the
   reproduction only and are not merged.
2. If the reproduction stalls, switch the cluster tests in
   `api/tests/cluster.rs` from `#[tokio::test]` to
   `#[tokio::test(flavor = "multi_thread")]`. Keep the 20 s wait and the
   strict replication check as they are.
3. File a separate issue for the weakness that remains: a large entry on a
   slow enough link (3 MiB at 100 Mbit/s takes about 250 ms) would stall a
   follower forever, because the append-entries timeout does not grow with
   the payload size and openraft resends with no backoff. That issue waits
   until something runs on such a link.

### Rejected

- A per-payload append-entries timeout in our network layer now: more code
  for a problem that appears only in CI today. The follow-up issue tracks it.
- Switching the runtime without reproducing first: if the single test
  thread is not the real cause, the switch would only make the failure rarer
  and harder to see.
- Lowering `--max-bundle-bytes`, or splitting bundles: these address the
  slow-link case, which nothing hits today.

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

## Grill Log

### 2026-12-07

- Q: Is this a production problem or a test problem? — A: A test problem. There
  is no production deployment; CI is the only place this runs. The slow-link
  argument (3 MiB at 100 Mbit/s takes longer than the 100 ms timeout) does not
  apply to anything that runs today.
- Q: Which fix? — A: Reproduce first with a delay injected before the
  follower decodes the append body. If it stalls, switch the cluster tests
  to a multi-threaded tokio runtime, and file a separate issue for a
  per-payload append-entries timeout. Rejected: adding that timeout now, and
  switching the runtime without a reproduction.
