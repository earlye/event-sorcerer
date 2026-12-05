# TTL expiry of projection rows is not announced to subscribers

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

TTL eviction (`projection-entry.ttl_chunk`) removes expired projection
rows and expired tombstones (per-type `tombstoneTtlMillis`; unset means
tombstones are kept forever). It sends no `projection-entry.deleted` on
the live feed, so `/ws/v1` subscribers keep the expired rows in their
copy.

A resend now starts with a `current-rows` document that marks where the
current rows begin, and the client replaces its copy with them (mark and
sweep, see `api/src/routes/ws.rs`). So a subscriber that falls behind
and is sent the current rows again drops the rows that eviction has
deleted then.
Subscribers that never fall behind still keep them, and still need this
issue's fix.

## Open questions

- Which `es-source-index` should an expiry carry? Writes are ordered
  by the `es-source-index` guard, so the value decides whether a client
  applies the delete.
- Should expiry of a tombstone be announced at all, or only expiry of a
  live row?

## Related

- `issue-01a24297-fbd0-7311-87ec-aacd590ece83-projection-resend-replace-marker.md` — added `current-rows`, so a resend replaces the
  client's rows and clears a lagging subscriber's expired rows.
  Subscribers that never lag still need this issue.

## Relevant files

- `api/src/routes/ws.rs` — the live feed and its module docs.
- `docs/adr/0005-log-driven-ttl-eviction.md` — eviction derives from the
  log, never from `now()`.
