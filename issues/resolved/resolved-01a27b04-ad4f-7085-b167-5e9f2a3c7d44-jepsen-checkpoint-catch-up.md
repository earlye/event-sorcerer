# Add checkpoint catch-up to the Jepsen test

## Context

The first Jepsen version (issue `54b3bf0f98a7`, merged in PR #79) is done,
so this is unblocked.

Make a member fall behind, or wipe its data, and have it catch up from a
streamed checkpoint while client writes continue. (CONTEXT.md uses the
term "checkpoint". It replaced the earlier term "snapshot".)

Why it matters: checkpoints stream as MIME documents (ADR 0011), and
catch-up is the path a lagging or replaced node takes to rejoin. Bugs here
tend to show up as silent divergence: a node that looks healthy but is
missing or duplicating entries around the checkpoint boundary.

## Plan (decisions are in the Grill Log below)

1. **Compaction trigger.** Add `--checkpoint-every-entries` and
   `--checkpoint-keep-entries` flags to the `api` binary
   (`api/src/cli.rs`, passed in `api/src/main.rs` in place of
   `Default::default()`). `jepsen/src/event_sorcerer/jepsen/db.clj` passes
   small values (for example 50 and 0). At 20 writes/s the default policy
   (5000/1000) does not compact in a run shorter than about four minutes, so without this a follower
   catches up from the log.
2. **Wipe-and-rejoin.** A reusable function in `db.clj`. A wiped node gets
   a new member id, and peers answer 421 until membership changes, so the
   sequence is: keep the node stopped, `remove-voters` on the leader with
   the old id, wipe `/opt/es/data`, start the node (n1 without
   `--bootstrap-group`, or it refuses to serve the running group), read
   the new id from `/cluster/{group}/metrics`, `add-learner`,
   `promote-learners`. Never call `init` on a wiped member (ADR 0007).
   `jepsen-membership-changes` reuses it.
3. **Lagging follower.** A custom phased generator: pause one follower,
   write past `every + keep` entries so the log compacts beyond it, resume.
4. **Mid-transfer interruption.** After resume, poll the follower's
   `/cluster/{group}/metrics` and `staged_checkpoint` (from
   `/cluster/{group}/eviction-cleanup`) until a transfer is in progress,
   then kill the leader or partition the follower from it, then heal. If no
   transfer is seen within a timeout, kill at a fixed delay after resume.
   No server-side failpoint.
5. **Checkpoint-installed precondition.** After the final heal the checker
   reads `/cluster/{group}/metrics` from every node. The run counts only if
   the target node has a non-null `snapshot` index and a `purged` index
   past the point where it fell behind, and the leader's purged index at the
   time of the resume is past the same index. Otherwise the result is
   `:unknown`.
6. **TTL option.** The client hardcodes `es-ttl` to `"null"`
   (in `client.clj`). Add an option that gives some writes a short TTL. The
   checker allows expired ids to be absent, but consistently on every
   member.
7. **Mid-run reads.** Read from the catching-up node during the transfer.
   Check only for duplicate ids and ids that no client attempted.

Scenarios covered: pause or partition a follower until the log is compacted
past it, then heal; wipe a node so that it must install a checkpoint; kill
the leader or sender mid-transfer, then retry; keep writing, including TTL
expiry, during the transfer.

Claims checked: applied state equals that of the other members, including
entries committed during the transfer; no acknowledged write is lost or
applied twice across the checkpoint boundary; an interrupted transfer does
not leave a half-installed state that is served to readers.

## Out of scope

- Consumer positions and acks (ADR 0019 and ADR 0025): tracked as
  `jepsen-checkpoint-acks-preserved`. It needs a new ack operation and
  checker.
- Large payloads during transfer: `jepsen-large-payloads`.
- Jepsen coverage of `events.evict_immediately` purges:
  `jepsen-evict-immediately`.
- Full read linearizability during faults:
  `jepsen-read-linearizability-during-faults`.

## Relevant files

- `jepsen/src/event_sorcerer/jepsen/core.clj`, `db.clj`, `client.clj`,
  `checker.clj`, `config.clj`
- `api/src/main.rs`, `api/src/cli.rs`
- `event-sorcerer-sdk/src/node.rs` (`CheckpointPolicy`)
- `event-sorcerer-sdk/src/storage/checkpoint.rs`, `event-sorcerer-sdk/src/network.rs`
- `dev-cluster/tmprocs.yml` (documented wipe-and-rejoin recovery)
- `docs/adr/0011-checkpoints-stream-as-mime-documents.md`

## Related

`jepsen-membership-changes`, `jepsen-large-payloads`.

## Grill Log

### 2026-12-17

- Q: How should the test force a compaction? — A: Add `--checkpoint-every-entries` and `--checkpoint-keep-entries` flags to the `api` binary (wired in `api/src/main.rs`) and have `db.clj` pass small values. Rejected: triggering compaction through `events.evict_immediately` purges, because that tests purge behaviour rather than checkpointing. Jepsen coverage of `events.evict_immediately` is tracked as `jepsen-evict-immediately`.
- Q: Should wipe-and-rejoin be in this issue? — A: Yes. Build the wipe, `remove-voters`, restart (n1 without `--bootstrap-group`), `add-learner`, `promote-learners` sequence as a reusable function in `db.clj`. `jepsen-membership-changes` reuses it. Rejected: deferring wipe to the membership issue, because wipe is the path a replaced node takes.
- Q: How does the test prove that a checkpoint was installed? — A: Precondition in the checker. After the final heal it reads `/cluster/{group}/metrics` from every node. The run counts only if the target node has a non-null `snapshot` index and a `purged` index past the point where it fell behind, and the leader's purged index at the time of the resume is past the same index. Otherwise the checker returns `:unknown`, not valid. Rejected: log-only, because a passing run could then cover nothing.
- Q: How does the nemesis interrupt a transfer? — A: Custom phased generator, no server changes. Pause a follower, write past `every + keep` entries, resume, poll the follower's `/cluster/{group}/metrics` and `staged_checkpoint` until a transfer is in progress, then kill the leader or partition the follower from it, then heal. If no transfer is seen within a timeout, kill at a fixed delay after resume. Rejected: a server-side failpoint, because it adds test-only code to the product. It can be added later if polling proves flaky.
- Q: Which claims does this change check? — A: Claims 1 to 3 (state equality across the boundary, no half-installed state served, TTL expiry during transfer). Mid-run reads from the catching-up node check only for duplicate ids and ids that no client attempted; full read linearizability stays with `jepsen-read-linearizability-during-faults`. Consumer positions and acks (claim 4) go to `jepsen-checkpoint-acks-preserved`, and large payloads to `jepsen-large-payloads`.
