# Run the Jepsen test with a five-node cluster

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

The first Jepsen version is expected to use a small cluster (likely
three nodes). Add a five-node configuration and partitions that sit on
the edge of quorum.

Why it matters: with three nodes, a partition leaves either a majority or
a minority and little else. With five nodes the tests can create
interesting shapes: a 2/3 split, a majority-minority ring (every node sees
a different majority), an isolated leader with one follower, and bridge
partitions where one node connects two halves. These are the shapes that
expose bugs in leader election, vote counting, and commit-index
advancement, and where a deposed leader may keep acting.

Work:

- Extend the docker compose setup and test configuration to run N nodes
  (3 or 5, chosen by an option).
- Add nemeses for 2/3 splits, majority-minority ring, isolate-leader,
  and bridge partitions, composed with kills and pauses.
- Run the same safety checks as the three-node test and confirm that
  they hold.

Claims to check:

- An acknowledged write is on a quorum of 3 and is never lost, even when
  the nodes that hold it are the ones partitioned away.
- At most one leader can commit per term.
- The cluster recovers and makes progress after every partition heals.

Open question: runner resources. Five nodes plus the Jepsen control node
need more CPU and RAM, which matters for the CI workflow issue
(`jepsen-ci-workflow`).
