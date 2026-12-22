# Durable apprentice: multi-voter and disaster-recovery topology

## Context

Split from `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
during its 2026-12-21 grill.

The local group may or may not be single-voter. One application runs a
remote replica for disaster recovery. Single-voter is the default, not an
invariant. Deferred for now.

Open question: is the DR replica a voter in the local group, or only a
`remote=` target?

`EventSorcererNode::add_learner` exists in
`event-sorcerer-sdk/src/node.rs`.

## Blocked by

- `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
- `issues/issue-01a29bca-6078-711b-8466-78bfa4586dc5-learner-catch-up-from-empty-state.md`

## Relevant files

- `event-sorcerer-sdk/src/node.rs`
- `vision.md#raft-of-one-is-a-local-log`
