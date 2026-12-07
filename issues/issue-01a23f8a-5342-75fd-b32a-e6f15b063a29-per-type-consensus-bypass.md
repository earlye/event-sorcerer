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
(`issues/resolved/resolved-01a214ba-...-4f90a17e2679-topic-registry-and-ttl-recalculation.md`).
Until this issue lands, every projection write goes through
consensus.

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
- `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`
  — the projection write path and ordering guard.
- `issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
  — where per-type configuration lives.

## Next steps

Needs a grill.

## Grill Log

### 2026-12-05

- Q: How does a bypassed write reach the other members? (There is no channel between members outside RAFT today.) — A: Leader-only. A follower refuses a bypass write with 503, as it does a consensus write. The leader writes through the ordering guard, then pushes the row to each follower over a new peer route outside the log, best-effort. A follower that misses a push recovers the row at its next checkpoint install. A leader change can lose rows that were not yet pushed. Recorded in `docs/adr/0019-bypassed-projection-writes-go-through-the-leader.md`.
- Q: Where does the setting live, and may `topic.changed` flip it? — A: `consensus: "required" | "bypass"` in `TopicCreatedBody` and `RegistryRow`, optional, defaulting to `required` and omitted from the stored row when `required`. Allowed only with `asProjection: true` (Rejected on an event topic); never on `es_topics`. The idempotent re-create comparison includes it. Immutable: `TopicChangedBody` gets no `consensus` field, like `asProjection`; a bypass-to-required flip would leave followers missing rows while claiming apply-visibility. To change mode, create a new type. Mixed-version clusters are not a concern yet.
- Q: How does a bypassed row get its `delete_after`, and how does it expire? — A: On arrival the leader runs the same `stamps()` step as for a consensus write (`event-sorcerer-sdk/src/node.rs:470@62cbb62`) and computes `delete_after` (or the tombstone `delete_after`) from that `es-ingested-at`. The push carries the finished row (`id`, `source_index`, `headers`, `body`, `delete_after`, `deleted_by`); followers store it through the guard without recomputing. Expiry stays log-driven: the leader proposes `projection-entry.ttl_chunk` for bypass types too, and each member tombstones and announces the expired rows that it holds. The chunk is per type (`event-sorcerer-sdk/src/storage/demux.rs:659@62cbb62`), so a follower missing bypassed rows affects only that type's batches.
