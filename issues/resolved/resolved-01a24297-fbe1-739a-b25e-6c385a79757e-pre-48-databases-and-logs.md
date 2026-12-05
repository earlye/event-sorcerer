# Databases and logs written before PR #48

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

Two gaps affect only groups that existed before PR #48. Nothing is
deployed yet, so both are harmless today. They are tracked together
because one decision may settle both: whether data written by
pre-release code is supported at all.

### Databases: no open-time check for `deleted_by`

PR #48 added a `deleted_by` column to `{type}_projections`.
`turso_db::open` cannot probe for it, because those tables do not
always exist at open time. A database created before #48 fails on its
first projection read, rather than at open.

### Logs: replay can apply differently

`apply()` now rejects projection writes to ordinary topics, and
ordinary events sent to projection types. Earlier code stored both. A
log written by pre-#48 code could therefore apply differently when
replayed.

## Decision needed

1. Declare that pre-release databases and logs are not supported, and
   record that (for example in an ADR or vision.md). Then close this.
2. Or support them: migrate or check `{type}_projections` tables when
   they are first opened, and version `apply()` behaviour by log
   position or format.

## Relevant files

- `event-sorcerer-sdk/src/storage/turso_db.rs` — `open`.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — `apply()`.

## Resolution

Closed without code. The platform has not reached MVP, and no data of
consequence exists, so databases and logs written before PR #48 are not
supported. Anything written by pre-release code is discarded rather
than migrated. No ADR or vision.md entry was added; schema
evolution/versioning stays deferred as vision.md already says.

## Grill Log

### 2026-12-04

- Q: Should databases and logs written by pre-#48 (pre-release) code be
  supported, by migrating `{type}_projections` tables and versioning
  `apply()`, or declared unsupported? — A: Unsupported. The platform
  has not reached MVP and there is no data of consequence. Move the
  issue straight to resolved, with no code or doc change.
