# Durable apprentice: multi-voter and disaster-recovery topology

## Context

The local group may or may not be single-voter. One application runs a
remote replica for disaster recovery. Single-voter is the default, not an
invariant. Deferred for now.

Open question: is the DR replica a voter in the local group, or only a
`remote=` target?

`EventSorcererNode::add_learner` exists in
`event-sorcerer-sdk/src/node.rs`.

## Blocked by

- `issues/resolved/resolved-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
- `issues/resolved/resolved-01a29bca-6078-711b-8466-78bfa4586dc5-learner-catch-up-from-empty-state.md`
  (resolved, but catch-up over a real network link and of a large state are
  still unconfirmed)

## Relevant files

- `event-sorcerer-sdk/src/node.rs`
- `vision.md#raft-of-one-is-a-local-log`
