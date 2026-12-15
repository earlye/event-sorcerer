# Add checkpoint catch-up to the Jepsen test

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

Make a member fall behind, or wipe its data, and have it catch up from a
streamed checkpoint while client writes continue. (CONTEXT.md uses the
term "checkpoint". It replaced the earlier term "snapshot".)

Why it matters: checkpoints stream as MIME documents (ADR "checkpoints
stream as MIME documents"), and catch-up is the path a lagging or
replaced node takes to rejoin. Bugs here tend to show up as silent
divergence: a node that looks healthy but is missing or duplicating
entries around the checkpoint boundary.

Scenarios:

- Pause or partition a follower until the log is compacted past it, then
  heal.
- Wipe a node and restart it so that it must install a checkpoint.
- Kill the leader or the sending node in the middle of a checkpoint
  transfer, then retry.
- Keep writing, including large payloads and TTL expiry, during the
  transfer.

Claims to check:

- After catch-up, the node's applied state equals that of the other
  members, including entries committed during the transfer.
- No acknowledged write is lost or applied twice across the checkpoint
  boundary.
- An interrupted transfer does not leave a half-installed state that
  gets served to readers.
- Consumer positions and acks (ADR "acks live on the reserved es-acks
  topic") are preserved by the checkpoint.

Related: `jepsen-membership-changes` (wipe and rejoin) and
`jepsen-large-payloads`.
