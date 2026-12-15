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
- `api/tests/cluster.rs` and `event-sorcerer-sdk/src/network.rs` — the
  existing fault-injecting TCP proxy, reusable for fault injection.
- `api/src/routes/events.rs` — the publish API (`POST /events/v1/:group`),
  which returns `es-outcome` and `es-positions` after the RAFT commit.

## Grill Log

### 2026-12-15

**Q: What is Jepsen, and which tooling should we use?**

A: Jepsen is a Clojure framework made of a workload, a nemesis that
injects faults, and a history checker such as Elle. Options considered:
real Jepsen, a Rust black-box harness, Rust simulation (turmoil or
madsim), and model checking (stateright).

Decision: use real Jepsen now. This accepts a JVM dependency (OpenJDK,
not Oracle) and a container-runtime dependency (docker or podman
compose). The reason is to avoid spending development effort on a custom
harness that would grow into a Jepsen clone.

Rejected: a Rust-native harness as the first step, because it would
become a long-running project of its own. A separate issue tracks
building a Rust replacement later.

**Candidate claims to check** (from `vision.md`):

- Acknowledged publishes survive a leader crash or partition, as long as
  only a minority of nodes fail.
- The per-topic RAFT log order is gap-free and identical across nodes.
- `es-id` retries are idempotent: a retried publish produces one entry.

Writes to projections that bypass consensus are excluded from the strict
checks, because `vision.md` says they can be lost on a leader change.

`vision.md` makes no explicit linearizability claim. Which reads are
linearizable is still to be decided.

**Q: How do nodes run?**

A: Use the upstream-style Jepsen Docker Compose setup: privileged Debian
node containers `n1` through `n5` plus a control container. The Linux
`api` binary is built in a container stage and copied to the nodes by
Jepsen. OpenJDK is sufficient. Docker is the supported runtime, and
`docker compose` already works on the owner's machine. Podman is untested
and unsupported for now. The context is due diligence ahead of
production.

**Q: Where does it run?**

A: On a laptop only, for the first version. This issue adds no CI job. A
separate issue tracks CI.
