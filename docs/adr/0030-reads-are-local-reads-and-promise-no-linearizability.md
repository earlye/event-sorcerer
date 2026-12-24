# Reads are local reads and promise no linearizability

No read path promises linearizability for now. Every read is a
**local read**: the serving member answers from its own applied state,
and the answer may be stale. A read does promise two things for data
written through consensus. It never shows data that is later lost, and
one client never sees data go backward.

Settled while grilling
`issues/resolved/resolved-01a27b06-cf61-7207-c278-7a0f4c5e9f66-jepsen-read-linearizability-during-faults.md`
(2026-12-17).

## Context

`vision.md` axis 2 allows optimistic reads from the leader's
locally applied state, and it made no claim about what a reader may
observe during a leader change. A leader that a newer leader has
deposed, but that does not know yet, can serve a read that is not
linearizable. A follower can lag. Before the Jepsen test can check
reads during faults, we had to decide which reads promise what.

## Decision

1. **Every read is a local read** (`CONTEXT.md#local-read`). Reads of a
   topic, history, queries and subscriptions all answer from the
   serving member's applied state. None asks the leader or a quorum.
2. **No read promises linearizability.** A read can miss a write that
   a client has seen acknowledged, if the serving member has not
   applied it yet.
3. **A read never shows data that is later lost.** For a write through
   consensus, this holds because a member makes an entry readable by
   applying it, and openraft calls `apply()` only for committed
   entries (`event-sorcerer-sdk/src/storage/state_machine.rs`). We
   rely on openraft for that rule and have not written a test of our
   own for it. The Jepsen check below detects a violation.
4. **One client never sees data go backward.** Successive reads of a
   topic from the same member never lose an entry that an earlier read
   showed. Member storage is durable, and an apply is never undone, so
   a member's applied state only grows. A checkpoint install replaces
   state with a newer state. The promise is per member, not per
   client across members: a client that moves to a lagging member
   may see an older state, and we make no promise for that case.
5. **A bypassed write is outside both promises.** The leader stores it
   without the log, and a leader change can lose it
   (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`). A
   reader can see such a row and then not see it. The Jepsen workload
   publishes events through consensus only, so it does not exercise
   this.
6. **Stronger reads are a separate feature.** An `es-read-mode` request
   header will choose `local`, `near-linear-redirect`,
   `linear-redirect` or `linear-catchup`
   (`issues/issue-01a2848c-ea1c-768e-87f7-c3c0c81c4afc-es-read-mode-header.md`).
   It has shipped since this decision: see
   `docs/adr/0031-es-read-mode-covers-subscriptions-and-keeps-confirming.md`.
   A read without the header is still a local read.
7. **The Jepsen test checks only these promises.** It reads during
   partitions, pauses and kills, and asserts decision 3 and
   decision 4. It does not use Elle or Knossos, because there is no
   linearizability claim to check. A later issue adds a
   linearizability check for the `linear-*` modes once they ship.
   Clock skew stays with its own issue.

A check that asserts more than these promises and fails is a test bug,
because the claim was too strong. A failing check of these promises is
a product bug.

## Rejected alternatives

- **Linearizable reads by default.** Each read would cost an extra
  round trip (a read index or a lease check), which is a product
  change that this decision does not take on.
- **An opt-in linearizable mode inside the Jepsen issue.** It is
  product work, not test work, so it has its own issue (decision 6).

## Consequences

- **A client can read a state older than its own acknowledged write.**
  A client that needs to read its own write has to wait for the
  `es-read-mode` header.
- **The rollback and visibility question for optimistic reads is still
  open, for a mode that does not exist.** `vision.md` keeps it listed.
  If a future mode reads before commit, that mode needs its own
  answer to what a reader observes when the write fails to reach
  quorum, and a Jepsen check of that answer.
- **Open item: reads of uncommitted entries are not proven
  impossible.** Decision 3 rests on openraft applying only committed
  entries, and on no code path reading the log's uncommitted tail. We
  read the apply path and found no such read, but did not audit every
  read route. The Jepsen check for decision 3 would catch one that
  exists (an id that a read showed during a fault and that the final
  converged state lacks), so a violation shows up as a failed test and
  not as a silent gap.
