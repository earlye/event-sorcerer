# Decide and check read linearizability under Jepsen faults

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

This item starts with a decision, not code. vision.md makes no explicit
claim about read linearizability, and axis 2 allows optimistic
leader-local reads. A stale leader that has been deposed but does not know
it yet can serve a read that is not linearizable. Before the test can
check reads, we have to decide which reads promise what.

Step 1, grill (use `/md-issue-grill` or `/grill-with-docs`):

- Which read paths exist (leader-local, follower, subscribe, history
  or query) and which of them, if any, should claim linearizability?
- Should optimistic leader-local reads be documented as
  not-linearizable, or should a read-index or lease check be added?
- Record the outcome in vision.md and/or an ADR, and use the terms in
  CONTEXT.md.

Step 2, test: for each read path that claims linearizability, add checks
during partitions, pauses, kills, and clock skew, for example by using Elle
or Knossos on the combined read and write history. For paths that make the
weaker claim, assert only what is promised (for example monotonic reads
per client, or no reads of uncommitted data that later vanishes) and make
the weaker claim explicit in the report.

Open question: whether a failing check on an optimistic read is a test
bug (the claim was too strong) or a product bug.
