# Add membership changes to the Jepsen test

## Context

Status: the implementation is on the branch and has not been run. The first Jepsen version (issue `54b3bf0f98a7`, `resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) and the five-node cluster (`8b1a5d6fa077`) are merged.

Drive cluster membership changes while faults run, using the admin routes
`/cluster/{group}/init`, `/cluster/{group}/add-learner`,
`/cluster/{group}/promote-learners`, `/cluster/{group}/remove-voters`,
and `/cluster/{group}/metrics`.

Why it matters: membership change is a classic place for Raft
implementations to lose data or allow two quorums. Group creation needs
peer agreement (ADR "group creation requires peer agreement") and group
bootstrap is an operator-supplied bundle (ADR "group bootstrap is an
operator-supplied bundle"), so init must be exercised with those rules in
force.

Scenarios:

- Add a learner, promote it, and remove a voter while partitions, kills,
  and pauses run.
- Wipe a node's data directory and rejoin it as a fresh learner.
- Remove the current leader.
- Concurrent or repeated membership requests, including retries after a
  timeout.

Claims to check:

- No acknowledged write is lost across any membership change.
- Never two disjoint quorums (no split brain) during joint or sequential
  changes.
- Learners do not count toward quorum until promoted.
- A wiped and rejoined node converges to the same state as the others.
- The `metrics` route reports membership consistent with what the test
  last committed.

## Decisions (from the 2026-12-16 grill)

- **Topology.** Add spare nodes that start outside every `--group` list and
  join only through `add-learner`. The wipe, remove and rejoin scenarios reuse
  existing machines. Build on the five-node setup already on main (PR #88):
  `just jepsen` takes a node count, compose has a `five` profile, and
  `nemesis.clj` holds the nemesis. In that setup n4 and n5 are voters from the
  start, so the membership mode must start the spare nodes outside every
  `--group` list.
- **Wipe and rejoin.** Follow the ADR 0007 operator procedure: keep the node
  stopped and wipe it, `remove-voters` the old id on the leader, restart it
  (without `--bootstrap-group` if it is n1), read the new id from its own
  metrics, `add-learner`, `promote-learners`, then check convergence. The
  refusal check for a wiped node that was not removed first is out of scope.
  This issue owns the scenario but does not force the checkpoint path; that
  belongs to `jepsen-checkpoint-catch-up`.
- **Per-node flags.** A per-node atom in the test (bootstrap yes or no, peer
  list) that the membership nemesis updates before every restart.
- **Init.** Setup keeps using `--bootstrap-group`. The test also calls `/init`
  on an already-initialized node and asserts `initialized: false` with nothing
  submitted.
- **Observation.** A background poller records every reachable node's
  `/cluster/{group}/metrics` into the history. The checker asserts: no two
  nodes report Leader in the same term; learners that were added but not yet
  promoted never appear in a voter set; after each acknowledged change the
  metrics converge to the voter set the test last committed. A learner write
  probe (partition so that only a minority of voters can reach the leader and
  the learner; writes on that side must not be acknowledged) runs only in
  windows where the test controls the partition.
- **Membership client.** `:ok` on 200, `:fail` on 400, 409 and 502, `:info`
  otherwise (timeout, 504, no answer). Follow 307, retry 503 and 500, and ask a
  remaining member for `current_leader` after a leader removes itself. For an
  `:info` op the checker accepts the old or the new membership until a metrics
  poll shows which took effect; report a mismatch only when the poll matches
  neither.
- **Switch.** Opt-in locally (a flag and a `just` option), on by default in the
  CI workflow. Update the README: drop the line that says the test makes no
  claim about membership changes, and document the new claims and the flag.
  - Implementation note, added when the work was recreated after the repository
    restart: the workflow now has a 180 s pull request smoke run (see the
    resolved jepsen-pr-smoke-and-scheduled-run issue). Membership mode is on by
    default for manual and scheduled runs, and off for the pull request smoke
    run, because the README asks for at least 300 s so that every scenario is
    reached, and a shorter run would end `:unknown` and fail the check.
- **Implementation notes (from review).** These refine the decisions above and
  do not change them.
  - A 400, 409 or 502 that follows an earlier 500 is `:info`, not `:fail`,
    because the request that got the 500 may have been applied. A connection
    that was refused or timed out before it was made means that nothing was
    sent, so the client tries the next node.
  - Both voter sets of an `:info` change stay accepted for the rest of the run.
    The checker does not narrow them when a later poll shows which one took
    effect. This is weaker than "until a later poll shows which took effect",
    and it can only hide a mismatch, never report a false one.
  - The `/init` check asserts only `initialized: false`. It does not compare
    the membership before and after the call.
  - The probe sends a control write through the leader before the partition.
    If that write is not acknowledged, the probe result is `:unknown`. Only a
    rejection, a 500, a 503, a 504, or no answer at all (timeout or failed
    connection) counts as a refused probe write.
  - A check that assessed nothing returns `:unknown`, not `true`.

## Related issues

- `jepsen-checkpoint-catch-up` — adds compaction and asserts checkpoint use.
- `tombstone-lost-node-data` — server change; adds a Jepsen scenario later.
- `setup-group-local-config` — server change that would remove the need for
  the per-node flags atom.

## Grill Log

### 2026-12-16

- Q: Where does the learner come from, given a fixed three-node cluster? — A: Both. Add a spare node n4 (outside every `--group` list) as the learner source for the add/promote scenario, and reuse the existing machines for the wipe and remove-then-re-add scenarios (the ADR 0007 path).
- Q: How does the wipe-and-rejoin scenario treat the node identity? — A: Operator procedure only (ADR 0007): keep the node stopped, wipe it, `remove-voters` the old id on the leader, restart (without `--bootstrap-group` if n1), read the new id from its own metrics, `add-learner`, `promote-learners`, then check convergence. The refusal check (restart a wiped node without removing it first) is not part of this issue. The user proposed a server-side tombstone design (node-id-named data directory plus a sentinel file) in place of deleting data; it is tracked separately as `tombstone-lost-node-data`, and a Jepsen scenario for it follows once it lands.
- Q: Where does the per-node flag state live, given static flags in `db.clj`? — A: A per-node atom in the test (node to current flags: bootstrap yes or no, peer list), updated by the membership nemesis before every restart. The user wants group startup revisited on the server side (a `--setup-group` command that writes a local config, then a flag-free launch); tracked separately as `setup-group-local-config`.
- Q: Does the test call `/init` directly? — A: Setup keeps using `--bootstrap-group` (peer agreement applies). The test also calls `/init` on an already-initialized node and asserts `initialized: false` with nothing submitted, to cover repeated or retried init.
- Q: How are split brain and learner quorum observed? — A: A background poller records every reachable node's `/cluster/{group}/metrics` into the history, and the checker asserts (a) no two nodes report Leader in the same term, (b) learners added but not yet promoted never appear in a voter set, (c) after each acknowledged change the metrics converge to the voter set the test last committed. Plus a write probe for learners: partition so that only a minority of voters can reach the leader and the learner, and assert writes on that side are not acknowledged. The probe runs only in windows where the test controls the partition itself, not under the random nemesis.
- Q: How does the membership client treat route responses and indeterminate ops? — A: Same three outcomes as writes. `:ok` on 200, `:fail` on definite refusals (400, 409, 502), `:info` otherwise (timeout, 504, no answer). The client follows 307, retries 503 and 500, and asks a remaining member for `current_leader` after a leader removes itself. For an `:info` op the checker accepts either the old or the new membership until a later metrics poll shows which took effect; a mismatch is reported only when the poll matches neither.
- Q: Who owns the wipe-and-rejoin scenario, this issue or `jepsen-checkpoint-catch-up`? — A: This issue owns the wipe, remove and rejoin scenario and checks convergence only; it does not force the checkpoint path or set up log compaction. `jepsen-checkpoint-catch-up` later adds compaction settings and asserts that the rejoin used a checkpoint, reusing this scenario.
- Q: Should the membership nemesis run by default or be opt-in? — A: Opt-in locally, on by default in the CI workflow. The user merged a five-node cluster into main (PR #88); build on it.
