# Per-projection-type `consensus: bypass` opt-out

## Context

`docs/adr/0010-topics-and-projection-types-are-one-concept.md`
decision 1 says that every projection write goes through RAFT
consensus by default, and that a projection type can opt out with
`consensus: required | bypass`. Bypassed writes skip consensus and are
ordered only by the `es-source-index` conditional upsert.

The grill of `issue-019f6761-...-projections-api.md` (2026-12-03) left
this opt-out out of that issue's scope. The setting is per-type
configuration, and per-type configuration lives in the topic registry
(`issue-01a214ba-...-4f90a17e2679-topic-registry-and-ttl-recalculation.md`),
which did not exist yet. Until this issue lands, every projection
write goes through consensus.

Things to work through:

- Where the setting lives in the registry entry, and whether
  `topic.changed` may flip it on an existing type.
- How a bypassed write reaches `{type}_projections` on every member
  without the log, and what a member that was down sees afterwards.
  ADR 0010 calls bypassed writes the one exception to "all projection
  state is apply-visible".
- How bypassed rows interact with checkpoints and with `/ws/v1`
  subscriptions to the type (the live feed comes from `apply()`, which
  a bypassed write never reaches).
- What a `multipart/mixed` bundle that mixes a bypass type with
  consensus parts does.

The per-write variant is a separate question, tracked in
`issue-01a22ad3-...-per-write-consensus-bypass-opt-out.md`.

## Relevant files

- `docs/adr/0010-topics-and-projection-types-are-one-concept.md` —
  decision 1.
- `issues/issue-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`
  — the projection write path and ordering guard.
- `issues/issue-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
  — where per-type configuration lives.

## Next steps

Needs a grill. Blocked on the topic registry and the projections-api
write path.
