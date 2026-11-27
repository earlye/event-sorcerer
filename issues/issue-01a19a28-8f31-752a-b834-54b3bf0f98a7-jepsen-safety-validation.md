# Validate database safety with Jepsen

## Context

The user wants to use [Jepsen](https://github.com/jepsen-io/jepsen) to
check that Event Sorcerer is safe — that is, that it keeps its
consistency and durability guarantees under network partitions, node
crashes, clock problems, and similar faults.

Event Sorcerer is one binary that forms a RAFT group per group for
replication and availability (`vision.md`). Its claims include
deterministic per-topic ordering assigned by the RAFT log, and
replicated per-group storage on Turso. Those claims are what a Jepsen
test would check against.

## Relevant files

- `vision.md` — states the RAFT replication model and the ordering
  guarantees that a Jepsen test would need to verify.
- `dev-cluster/tmprocs.yml` — the existing multi-node local cluster
  setup; a possible starting point for a test cluster.
- `issues/resolved/resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
  — a known replication instability that fault injection may touch.
