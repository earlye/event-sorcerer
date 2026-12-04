# Projection writes accept headers that have no effect

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

Two headers on projection writes are accepted, have no effect, and are
stored and returned on reads:

- `es-ttl` on a projection write (`projection-entry.upserted` or
  `.deleted`). Row lifetime comes from the type, not the write.
- `es-deleted-by` on `projection-entry.upserted`. Only a delete sets
  it, on the tombstone.

A reader sees these values and could take them to mean something.

## Decision needed

For each header, choose one:

1. Reject the write at Gate 1.
2. Accept it, but drop the header from the stored row.

## Relevant files

- `event-sorcerer-sdk/src/bundle/validate.rs` — Gate 1 validation.
- `api/src/routes/topics.rs` — projection reads that return the stored
  headers.
