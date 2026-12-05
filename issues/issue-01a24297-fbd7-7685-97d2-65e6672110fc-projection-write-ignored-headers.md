# Projection writes accept headers that have no effect

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04); its Next steps section records the `es-ttl` gap.

Two headers on projection writes are accepted, have no effect, and are
stored and returned on reads:

- `es-ttl` on a projection write (`projection-entry.upserted` or
  `.deleted`). Row lifetime comes from the type, not the write.
- `es-deleted-by` on `projection-entry.upserted`. Only a delete sets
  it, on the tombstone.

A reader sees these values and could take them to mean something.

## Decision

Reject both at Gate 1, in `gate_one_only_checks`
(`event-sorcerer-sdk/src/bundle/validate.rs`), next to the existing
event-type checks for `es-source-index` and `es-deleted-by`:

- `es-ttl` on `projection-entry.upserted` or `.deleted` → reject.
- `es-deleted-by` on `projection-entry.upserted` → reject.

Rejected alternative: accept the write and drop the header. That
silently discards a value that the writer set, so the writer could
believe that a TTL took effect.

The check goes in `gate_one_only_checks`, not `structural_checks`,
because Gate 2 re-runs `structural_checks` on replay. Rows already
stored with these headers keep replaying; only new writes are refused.

No writer in the repo sends either header on a projection write. The
test `a_projection_delete_needs_a_uuid_deleted_by_and_an_upsert_may_not_carry_one`
in `validate.rs` asserted that an upsert ignores `es-deleted-by`; it
was flipped to expect a rejection.

## Relevant files

- `event-sorcerer-sdk/src/bundle/validate.rs` — Gate 1 validation
  (`gate_one_only_checks`).
- `api/src/routes/topics.rs` — projection reads that return the stored
  headers.

## Grill Log

### 2026-12-04

- Q: Reject at Gate 1, or accept and drop, for `es-ttl` on projection
  writes and `es-deleted-by` on upserts? — A: Reject both at Gate 1.
