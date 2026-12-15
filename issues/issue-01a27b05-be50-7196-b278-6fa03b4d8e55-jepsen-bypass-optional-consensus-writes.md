# Add bypass and optional-consensus projection writes to the Jepsen test

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

Projection writes can choose whether they use consensus (ADR "optional
consensus lets each write choose"), and bypassed projection writes go
through the leader (ADR "bypassed projection writes go through the
leader"). The Jepsen test needs a precise statement of what each mode
promises before it can assert anything.

Current understanding, to confirm when this is picked up:

- Required-consensus writes: an acknowledged write is durable and
  linearizable. These must never be lost.
- Bypassed or optional-consensus writes: the ack comes after the local
  commit only. A bypassed row can be lost when leadership changes before
  it replicates. That is expected and is not a safety bug.

Work:

1. Write down the promises for each mode (in the issue, then in
   vision.md or an ADR if the grill says so).
2. Add a workload that mixes required and bypassed writes on the same
   projection, and a checker that applies a different rule to each.
3. Under partitions, kills, and leader changes, assert the weaker rule
   for bypassed writes: any row that survives is one that was written
   (no invented or corrupted rows), replicas converge, and no required
   write is lost or reordered because of the bypassed ones.
4. Confirm that bypassed writes never weaken the guarantees of
   required-consensus writes.

Open questions: whether a lost bypassed write should be visible to the
client in some way, and how the checker tells a legitimately lost bypassed
row from a lost required one.
