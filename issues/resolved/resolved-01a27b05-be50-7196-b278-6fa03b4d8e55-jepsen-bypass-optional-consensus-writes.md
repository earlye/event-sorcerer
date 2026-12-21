# Add bypass and optional-consensus projection writes to the Jepsen test

## Context

Status: implemented, not yet run against a cluster. The workload, the checker and the checker's unit tests are written. The Jepsen run in CI is on demand and has not exercised this workload yet.

Projection writes can choose whether they use consensus (ADR "optional
consensus lets each write choose"), and bypassed projection writes go
through the leader (ADR "bypassed projection writes go through the
leader"). The Jepsen test needs a precise statement of what each mode
promises before it can assert anything.

Promises of each mode (vision.md#projection-writes-default-to-consensus and
ADRs 0020 and 0024 already describe the modes, so no new ADR):

- Required-consensus writes: an acknowledged write is durable and
  linearizable. These must never be lost or reordered, and every member
  holds them after the cluster heals.
- Bypassed or optional-consensus writes: the ack comes after the leader's
  local commit only. A bypassed row can be lost when leadership changes
  before it replicates, and a member can lack a row that another member
  holds (the push is best effort, and a follower gets a missed row only
  from a checkpoint install). That is expected and is not a safety bug. A
  row that is present must still be one that a client wrote, and must
  appear once.

How the checker applies them (`check-mixed-history` in
`jepsen/src/event_sorcerer/jepsen/checker.clj`): the workload tags each write with its mode, and the
checker classifies a lost row by that tag in the history, never by what a
node returns. A lost acknowledged required row, a duplicated row, an id
that no client wrote, or required rows that differ between nodes in `es-id` order (a missing row; log order is not visible)
fails the run. A lost acknowledged bypassed row is reported under
`:lost-bypassed` and does not fail it. The ADR 0020 convergence promise is
checked for required rows only, because ADR 0020 does not promise that
members agree on bypassed rows. Each row is a new entity at source index
1, so the ordering guard cannot skip one write because of another; ADR
0024 accepts that a bypassed and a required write to the same entity can
leave members different, so the workload does not write one entity in
both modes. Corrupted row bodies are not checked: a read yields ids only.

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

Open question: whether a lost bypassed write should be visible to the
client in some way. Not implemented; the checker only counts such losses.
(How the checker tells a legitimately lost bypassed row from a lost required
one is settled: the write-mode tag in the history.)

Follow-up: the Jepsen unit tests (`lein test` in `jepsen/`) have no automatic CI job yet.
