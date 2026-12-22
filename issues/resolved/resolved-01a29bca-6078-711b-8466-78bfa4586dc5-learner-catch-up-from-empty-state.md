# Confirm a learner in a remote DC catches up from empty state

## Context

Raised during the grill on
`issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`.

The working belief is that a learner started in a remote datacenter,
with no state, catches up to a long-lived group with no work beyond
`EventSorcererNode::add_learner` and waiting. That would make a remote
disaster-recovery (DR) replica an existing capability. Nobody has
confirmed it end to end.

What the code says today:

- `add_learner` (`event-sorcerer-sdk/src/node.rs`, around line 1037)
  records the learner, then waits for Raft requests to reach it. Its doc
  comment says this "does not mean that the learner has caught up".
- Replication pushes to voters and learners, each on its own task
  (`node.rs`, around line 636).

Unconfirmed:

- A learner with empty storage catches up to a group whose log has been
  compacted. That requires snapshot or checkpoint install, not only log
  replay.
- Catch-up works across a real network link between datacenters.
- The caught-up learner's state matches the leader's.

## Next steps

- Check whether `jepsen/`, `dev-cluster/` or the SDK tests already cover
  a fresh learner joining a group that has compacted.
- If not, add a test that builds a long-lived group, compacts it, adds an
  empty learner, and waits until the learner's applied state equals the
  leader's.

## Blocking

- DR as a topic in
  `issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
  is out of scope until this is confirmed, then revisited.

## Resolution

`an_empty_learner_catches_up_with_a_group_whose_log_was_purged` in
`api/tests/cluster.rs` covers the first and third unconfirmed points. Three
voters purge the log entries that hold the group's state, an empty learner is
added with `add_learner`, and the learner's checkpoint stream is compared with
the leader's.

The test found one bug, which is fixed. A follower refused a checkpoint that
held the tombstone of an event whose topic has `tombstoneTtl: null`, because
such a tombstone has no `es-meta-delete-after`. The leader then could not bring
that follower up to date at all. The receive side of
`event-sorcerer-sdk/src/storage/checkpoint.rs` now accepts that tombstone.

Still unconfirmed:

- Catch-up over a real network link between datacenters. The test runs on
  localhost.
- Catch-up of a large state. The test's state is small, so it does not show
  that a large checkpoint arrives within the time that `add_learner` waits.

Disaster recovery should treat both points as open.
