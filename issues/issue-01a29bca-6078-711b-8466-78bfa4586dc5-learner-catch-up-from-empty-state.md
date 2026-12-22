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
