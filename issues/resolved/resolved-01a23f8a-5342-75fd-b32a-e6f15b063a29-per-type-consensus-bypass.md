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

## Decisions (grilled 2026-12-05 to 2026-12-07)

The questions above are settled. The grill log below has the
reasoning; `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`
records the transport choice, and CONTEXT.md defines **Bypassed write**.

1. **Registry.** `consensus: "required" | "bypass"` is an optional
   field of `TopicCreatedBody` and `RegistryRow`. It defaults to
   `required` and is left out of the stored row when `required`. It is
   allowed only with `asProjection: true`, and never on `es_topics`.
   The idempotent re-create comparison includes it. It is immutable:
   `TopicChangedBody` gets no `consensus` field.
2. **Transport.** A bypassed write goes to the leader; a follower
   answers 503 as it does for a consensus write. The leader stamps it
   with the same `stamps()` step, computes `delete_after`, adds the
   header `es-consensus: bypass`, and stores the row through the
   ordering guard. It then pushes the stored row (or tombstone) to
   each follower over a new peer route, outside the log, on a
   best-effort basis. Followers store the pushed row through the guard
   without recomputing anything.
3. **Recovery.** A follower that misses a push gets the row back at
   its next checkpoint install. A leader change can lose rows that
   were not yet pushed.
4. **Expiry.** TTL expiry of bypass types stays log-driven
   (`projection-entry.ttl_chunk`), so a TTL tombstone of a bypassed row
   does not carry `es-consensus: bypass`.
5. **Feed.** The leader announces a bypassed write on the
   `projection_writes` feed after its local commit; a follower
   announces after it stores a pushed row. A push that loses the guard
   is not announced. `ProjectionWrite::Deleted` gains a flag so that a
   bypassed delete's `/ws/v1` frame carries `es-consensus: bypass`, and
   a bypassed tombstone stores the header in its `headers` column.
   `/ws/v1` needs no other protocol change.
6. **Bundles.** A bundle that mixes a bypass-type projection part with
   any other part is refused with 400, even when `es-atomic: false`. A
   bundle of only bypass parts is stamped once, applied in one local
   transaction on the leader (following `es-atomic`), and pushed to
   each follower as one message that the follower also applies in one
   transaction. Whether a part is bypass is decided from the leader's
   applied registry at arrival, so a write to a type that a
   `topic.created` in the same bundle declares goes through the log,
   and `apply()` accepts it.

Out of scope: the per-write opt-out (`issue-01a22ad3-...`), enabling
MVCC, and the server/client disagreement about equal indexes.

## Grill Log

### 2026-12-05

- Q: How does a bypassed write reach the other members? (There is no channel between members outside RAFT today.) — A: Leader-only. A follower refuses a bypass write with 503, as it does a consensus write. The leader writes through the ordering guard, then pushes the row to each follower over a new peer route outside the log, best-effort. A follower that misses a push recovers the row at its next checkpoint install. A leader change can lose rows that were not yet pushed. Recorded in `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`.
- Q: Where does the setting live, and may `topic.changed` flip it? — A: `consensus: "required" | "bypass"` in `TopicCreatedBody` and `RegistryRow`, optional, defaulting to `required` and omitted from the stored row when `required`. Allowed only with `asProjection: true` (Rejected on an event topic); never on `es_topics`. The idempotent re-create comparison includes it. Immutable: `TopicChangedBody` gets no `consensus` field, like `asProjection`; a bypass-to-required flip would leave followers missing rows while claiming apply-visibility. To change mode, create a new type. Mixed-version clusters are not a concern yet.
- Q: How does a bypassed row get its `delete_after`, and how does it expire? — A: On arrival the leader runs the same `stamps()` step as for a consensus write (`event-sorcerer-sdk/src/node.rs:790@840631dfed67`) and computes `delete_after` (or the tombstone `delete_after`) from that `es-ingested-at`. The push carries the finished row (`id`, `source_index`, `headers`, `body`, `delete_after`, `deleted_by`); followers store it through the guard without recomputing. Expiry stays log-driven: the leader proposes `projection-entry.ttl_chunk` for bypass types too, and each member tombstones and announces the expired rows that it holds. The chunk is per type (`event-sorcerer-sdk/src/storage/demux.rs:890@840631dfed67`), so a follower missing bypassed rows affects only that type's batches.
- Q: What do `/ws/v1` subscribers see for bypassed writes? — A: Bypassed writes are announced on the same `projection_writes` feed: by the leader after its local write commits, and by each follower after it stores a pushed row (a push that loses the guard is not announced). Checkpoint install (`Replaced`) and `Lagged` already cover gaps, so `/ws/v1` needs no protocol change. A bypassed write carries the header `es-consensus: bypass` (absent means it went through consensus), set per write rather than per type: the leader adds it to the stored row headers of a bypassed upsert, so it travels to the feed, `current-rows`, `GET`, pushes and checkpoints; `ProjectionWrite::Deleted` gains a flag so a bypassed delete's `/ws/v1` frame carries it, and the tombstone stores it in its `headers` too. A TTL tombstone of a bypass row went through the log, so it does not carry the header. The existing server/client disagreement about equal indexes (`api/src/routes/ws.rs`) is left alone.

### 2026-12-07

- Q: What happens to a `multipart/mixed` bundle that mixes a bypass type with consensus parts? — A: It is refused with 400, naming the bypass parts, even when `es-atomic: false`. A bundle of only bypass parts is stamped once, applied in one local transaction on the leader (following `es-atomic`), and pushed to each follower as one message. The leader decides bypass from its applied registry at arrival; a write to a type declared by a `topic.created` in the same bundle goes through the log, and `apply()` accepts it. Splitting non-atomic mixed bundles is left to the per-write issue.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
