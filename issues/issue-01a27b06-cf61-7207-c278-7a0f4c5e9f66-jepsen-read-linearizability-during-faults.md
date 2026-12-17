# Decide and check read linearizability under Jepsen faults

## Context

Status: decided (see Decision below); implementation in progress. The first Jepsen version (issue `54b3bf0f98a7`, `resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) is resolved.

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

## Decision (from grill, 2026-12-17)

No read path promises linearizability for now. All reads are *local reads*:
they answer from the serving member's own applied state and may be stale.
What we do promise: reads never show data that is later lost, and one client
never sees data go backward (monotonic reads per client).

Rejected: linearizable reads by default (extra round trip per read, product
change), and an opt-in linearizable mode inside this issue (it is product
work, not test work). The opt-in mode is tracked separately as
`01a2848c-ea1c-768e-87f7-c3c0c81c4afc-es-read-mode-header`
(`es-read-mode: local|near-linear-redirect|linear-redirect|linear-catchup`).

Scope of this issue:

1. Record the decision in vision.md, a new ADR (0030), and CONTEXT.md
   (term: *local read*).
2. Extend the Jepsen test to record reads during partitions, pauses and
   kills, and check only the weaker promises. No Elle or Knossos. The report
   states the weaker claim. Clock skew stays with its own issue.
3. A later issue adds a linearizability check for the `linear-*` modes once
   `es-read-mode` ships.

Answer to the open question: a check that asserts more than the weaker
promise and fails is a test bug (the claim was too strong). A failing check
of the weaker promise is a product bug.

## Grill Log

### 2026-12-17

- Q: Should the product promise linearizability for any read path? — A: No, not for now. All reads are local reads and may be stale.
- Q: Opt-in header for stronger reads? — A: Yes, as a separate issue: `es-read-mode` with four modes (`01a2848c-ea1c-768e-87f7-c3c0c81c4afc-es-read-mode-header`).
- Q: Scope of this issue given that decision? — A: Document the decision (vision.md, ADR 0030, CONTEXT.md) and extend Jepsen to check the weaker promises during faults.
