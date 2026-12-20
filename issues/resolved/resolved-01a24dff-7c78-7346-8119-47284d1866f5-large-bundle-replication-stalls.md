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
  the leader. The panic is at `api/tests/cluster.rs:391@840631dfed67`, and the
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

The fix for the stall does not address this failure mode. It is now
tracked in
`issues/issue-01a25389-f360-7de9-b721-bb6f148c1fa7-convergence-test-leader-moves-between-writes.md`.

### Root cause (mechanism confirmed; the single-thread cause in CI is inferred)

The reproduction below confirmed the mechanism, but the CI stall itself was
not reproduced.

openraft 0.9.24 gives each append-entries RPC a timeout equal to
`heartbeat_interval`, which defaults to 100 ms for us
(`openraft@0.9.24:src/replication/mod.rs:435-437`). On a timeout it does not back
off. It resends the same entry in full straight away. It cannot make the
batch smaller, because `max_payload_entries` counts entries, not bytes.

A timed-out attempt loses its work only if the timeout fires before the
follower hands the request to openraft's core:

- The leader encodes the 3 MiB body inside the timeout
  (`event-sorcerer-sdk/src/network.rs:467-473@840631dfed67`).
- The follower's axum handler collects and decodes the whole body, then
  calls `raft.append_entries`
  (`event-sorcerer-sdk/src/routes.rs:114-123@840631dfed67`). That call
  passes the request to RaftCore over an unbounded channel. From then on,
  RaftCore finishes the append even if the leader disconnects.
- A resend of an entry that RaftCore already holds appends nothing, so
  retries after a successful hand-off cost almost nothing. A slow disk write,
  or a wait for the Turso connection lock that `apply()` also uses, can
  delay catching up but cannot cause a 20 s stall.

So the follower stays behind only if encoding, sending, collecting and
decoding 3 MiB takes longer than 100 ms on every attempt. In CI the likely
reason is the test runtime: `three_node_convergence_and_leader_failover`
uses a plain `#[tokio::test]` (`api/tests/cluster.rs`), which
runs on a single thread. All three nodes share that thread, and Turso calls
block it synchronously, so another node's disk work can push each transfer
past 100 ms.

The measurement in the doc comment on `DEFAULT_MAX_BUNDLE_BYTES`
(`api/src/cli.rs`) fits this. It used a release build, and
retries of entries up to 256 MiB eventually succeeded there.

Nothing reports a follower that is stuck one entry behind. The health
projector flags a member as lagging only after 1,000 entries
(`event-sorcerer-sdk-metrics/src/health.rs:125@840631dfed67`). openraft does log
each failed send at warn level.

Only CI hits this: there is no production deployment (2026-12-07).

### Reproduction result

All runs were local debug builds of `three_node_convergence_and_leader_failover`
with temporary code that was not committed.

- A 150 ms delay before one follower decodes the append body stalled that
  follower for good, on both the single-threaded and the multi-threaded
  runtime. The leader timed out 174 times in 20 s, and the follower never
  applied the 3 MiB entry.
- The control put the same delay inside the log store's `append`, after the
  hand-off to openraft. It cost one timeout, and every node applied the
  entry within about 380 ms.
- With no delay, the time from commit to apply on every node was 364-371 ms
  on a single thread and 223-232 ms on the multi-threaded runtime. No
  append-entries call timed out on either.
- Per-attempt timing of the 3 MiB append, three runs on each runtime (six
  attempts each). "Round trip" runs from the start of the leader's encode
  until it reads the response; it includes the follower's
  `raft.append_entries`, which happens after the hand-off and does not count
  against the timeout race described above.

  | Runtime        | Round trip (median / max) | Follower `raft.append_entries` | Encode to hand-off (approx.) |
  | -------------- | ------------------------- | ------------------------------ | ---------------------------- |
  | Single thread  | 75 ms / 163 ms            | 24-47 ms                       | 14-116 ms                    |
  | Multi-threaded | 27 ms / 27 ms             | 24-26 ms                       | about 2 ms                   |

  Every attempt completed on the first try, even the ones that took longer
  than 100 ms. The 163 ms round trip and the 116 ms hand-off likely both
  succeeded because, on one thread, the leader's timer cannot fire until
  the leader's task runs again, and when it does, openraft checks for the
  response before it checks the timer. On a single thread the time before
  the hand-off varied widely and came close to, or passed, the 100 ms
  budget. On the multi-threaded runtime it stayed at about 2 ms.
  An attempt does time out if the leader's task runs after 100 ms while
  the follower is still collecting the body, and a slow shared thread makes
  that more likely.
- The CI stall itself was not reproduced. CI will show whether the switch
  removes it.

## Chosen fix

1. We reproduced the mechanism locally first, with a test-only delay of
   150 ms before the follower decodes the append body, and a control with
   the same delay inside the log store's `append`. The first variant stalled
   and the control caught up, as expected. The delays were for the
   reproduction only and were not merged.
2. Because the time from encode to hand-off was 14-116 ms on a single
   thread and about 2 ms on the multi-threaded runtime, switch the cluster
   tests in `api/tests/cluster.rs` from `#[tokio::test]` to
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
  and harder to see. The reproduction confirmed the mechanism but not the
  cause in CI, so CI will show whether the single thread was the real cause.
- Lowering `--max-bundle-bytes`, or splitting bundles: these address the
  slow-link case, which nothing hits today.

## Relevant files

- `api/tests/cluster.rs:259@840631dfed67` — `three_node_convergence_and_leader_failover`.
- `api/tests/cluster.rs:379@840631dfed67` — the loop that publishes the 1 MiB and
  3 MiB bundles.
- `api/tests/cluster.rs:395-405@840631dfed67` — the 20 s wait and the panic
  message seen in CI.
- `event-sorcerer-sdk/src/node.rs` — where the openraft
  `Config` is built; `heartbeat_interval` comes from `RaftTimeouts`.
- `api/src/cli.rs` — `DEFAULT_MAX_BUNDLE_BYTES` and the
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

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
