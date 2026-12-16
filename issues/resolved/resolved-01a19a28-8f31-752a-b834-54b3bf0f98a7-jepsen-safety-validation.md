# Validate database safety with Jepsen

## Context

The user wants to use [Jepsen](https://github.com/jepsen-io/jepsen) to
check that Event Sorcerer is safe — that is, that it keeps its
consistency and durability guarantees under network partitions, node
crashes, process pauses, and similar faults.

Event Sorcerer is one binary that forms a RAFT group per group for
replication and availability (`vision.md`). Its claims include
deterministic per-topic ordering assigned by the RAFT log, and
replicated per-group storage on Turso. Those claims are what a Jepsen
test checks against.

## Settled plan

- **Tooling:** real Jepsen, a Clojure framework, running on OpenJDK (not
  Oracle). A Rust-native replacement is a later project, tracked as
  `rust-jepsen-replacement`.
- **Runtime:** Docker Compose, using the upstream Jepsen layout: a
  control container plus privileged Debian node containers with sshd,
  iptables and `NET_ADMIN`. Podman is untested and unsupported.
- **Where it runs:** a laptop only. No CI job in this issue
  (`jepsen-ci-workflow`).
- **First-version scope:** a 3-node cluster running one group. See the
  scope decision in the Grill Log.
- **Done:** one command, `just jepsen`, builds the image, brings up the
  compose cluster, runs the test, and reports pass or fail. A pass is
  not required for done. Each failure that the test finds becomes its
  own issue.

### First-version workload

Concurrent clients append events to a few topics with
`POST /events/v1/:group` to any node. A client follows the 307 or 503
not-the-leader answers, and retries a timed-out publish with the same
`es-id`.

### First-version faults

Kill and restart a random node; kill and restart the leader; partition
the leader from the other two; pause a process. Each fault alternates
with a heal period.

### First-version checks

After the final heal, the test reads every topic from every node and
checks that:

1. Every acknowledged publish appears.
2. Each topic's order is gap-free and identical across nodes.
3. A publish that was retried with the same `es-id` leaves exactly one
   entry.

### Candidate claims (from `vision.md`)

- Acknowledged publishes survive a leader crash or partition, as long as
  only a minority of nodes fail.
- The per-topic RAFT log order is gap-free and identical across nodes.
- `es-id` retries are idempotent: a retried publish produces one entry.

Writes to projections that bypass consensus are excluded from the strict
checks, because `vision.md` says they can be lost on a leader change.
`vision.md` makes no explicit linearizability claim; which reads are
linearizable is tracked as `jepsen-read-linearizability-during-faults`.

### Out of scope for the first version

Each of these is its own tracked issue:

- `jepsen-clock-skew-nemesis`
- `jepsen-membership-changes`
- `jepsen-large-payloads`
- `jepsen-checkpoint-catch-up`
- `jepsen-bypass-optional-consensus-writes`
- `jepsen-read-linearizability-during-faults`
- `jepsen-five-node-cluster`
- `jepsen-ci-workflow`
- `rust-jepsen-replacement`

## Relevant files

- `vision.md` — states the RAFT replication model and the ordering
  guarantees that the test verifies.
- `dev-cluster/tmprocs.yml` — the existing multi-node local cluster
  setup; the model for how the test cluster is started and how its group
  is formed.
- `issues/resolved/resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
  — a known replication instability that fault injection may touch.
- `api/tests/cluster.rs` and `event-sorcerer-sdk/src/network.rs` — the
  existing fault-injecting TCP proxy. Jepsen uses iptables instead, so
  these are not reused in the first version.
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
node containers plus a control container. The Linux `api` binary is built
in a container stage and copied to the nodes by Jepsen. OpenJDK is
sufficient. Docker is the supported runtime, and `docker compose` already
works on the owner's machine. Podman is untested and unsupported for now.
The context is due diligence ahead of production. (The first version uses
three nodes, `n1` through `n3`; see the scope decision below. A
five-node cluster is tracked separately.)

**Q: Where does it run?**

A: On a laptop only, for the first version. This issue adds no CI job. A
separate issue tracks CI.

**Q: What is in the first version, and what is deferred?**

A (2026-12-15): The first version is a 3-node cluster with one group.

- Workload: concurrent clients append events to a few topics via
  `POST /events/v1/:group` to any node, follow 307 and 503
  not-the-leader redirects, and retry timeouts with the same `es-id`.
- Faults: kill and restart a random node, kill and restart the leader,
  partition the leader from the other two, and pause a process,
  alternating with heal periods.
- Checks, after heal, reading every topic from every node: every
  acknowledged publish appears; per-topic order is gap-free and
  identical across nodes; a retried `es-id` leaves exactly one entry.
- Done: one command, `just jepsen`, builds the image, brings up the
  compose cluster, runs the test, and reports pass or fail. A pass is
  not required for done; failures that the test finds become their own
  issues.

Deferred, each as its own issue: `jepsen-clock-skew-nemesis`,
`jepsen-membership-changes`, `jepsen-large-payloads`,
`jepsen-checkpoint-catch-up`, `jepsen-bypass-optional-consensus-writes`,
`jepsen-read-linearizability-during-faults`, `jepsen-five-node-cluster`,
`jepsen-ci-workflow` and `rust-jepsen-replacement`.
