# TTL expiry of projection rows is not announced to subscribers

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

TTL eviction (`projection-entry.ttl_chunk`) removes expired projection
rows and expired tombstones (per-type `tombstoneTtlMillis`; unset means
tombstones are kept forever). It sends no `projection-entry.deleted` on
the live feed, so `/ws/v1` subscribers keep the expired rows in their
copy.

## Root cause

The TTL chunk handler in `event-sorcerer-sdk/src/storage/demux.rs` (then
named `run_chunk`) evicted projection rows with a raw SQL `DELETE` through
`event_store::chunk`, and was never
handed the entry's `writes`, so nothing reached the projection feed. The
`ProjectionWrite` docs in `projection.rs` and the `ws.rs` module docs said
so.

## Decision

Expiry of a projection row becomes an ordinary delete:

1. When a **live** `projection-entry` passes its `ttlMillis`, the
   projection chunk turns it into a tombstone instead of deleting it. The
   tombstone keeps the row's own stored `source_index` and gets
   `deleted_by = ES_TTL_TIME_CHECK`, a well-known constant UUID that means
   "deleted by the TTL time check". Its `delete_after` comes from the
   type's `tombstoneTtlMillis` (counted from the chunk's cutoff), or never.
2. The tombstone is announced as an ordinary `projection-entry.deleted`
   with `es-source-index` = the row's index and `es-deleted-by` =
   `ES_TTL_TIME_CHECK`.
3. When a **tombstone** passes its `tombstoneTtlMillis`, the chunk deletes
   it, and that is not announced: clients never hold tombstones.

Why the row's own index and not the chunk's log index: `es-source-index` is
the position of the projector's source event, which may live in another
group's log, so the chunk's log index is in a different number space. The
row's own index falls under the client's "equal index is applied" rule.
Keeping a tombstone also keeps the guard working after expiry, so a late
upsert with a lower (or equal) index is still refused.

Cost: a type with `ttlMillis` and no `tombstoneTtlMillis` now keeps a
tombstone per expired row forever, as explicit deletes already do. The
owner bounds it by setting `tombstoneTtlMillis`.

Record the decision in an ADR that amends ADR 0005 and ADR 0010.

Out of scope: giving events the same two-step TTL. Tracked in
`issue-01a244a6-bf86-7deb-864b-df62187ca749-event-ttl-tombstones.md`.

## Related

- `resolved-01a24297-fbd0-7311-87ec-aacd590ece83-projection-resend-replace-marker.md`
  — a resend starts with `current-rows` and replaces the client's rows,
  so a lagging subscriber's expired rows are cleared on resend.
  Subscribers that never lag needed this issue.

## Relevant files

- `api/src/routes/ws.rs` — the live feed and its module docs.
- `docs/adr/0005-log-driven-ttl-eviction.md` — eviction derives from the
  log, never from `now()`.

## Grill Log

### 2026-12-04

- Q: Which `es-source-index` should an expiry carry? — A: Reframed by the
  user: TTL should tombstone a live row, and the tombstone TTL deletes it.
  The tombstone keeps the row's own `source_index`.
- Q: What `es-deleted-by` does an expiry carry, given it is normally the
  UUID of the deleting event? — A: A well-known constant UUID, named
  `ES_TTL_TIME_CHECK` in code (`ES_TTL` is taken by the `es-ttl` header).
- Q: Announce the expiry how? — A: As an ordinary
  `projection-entry.deleted`.
- Q: Announce tombstone expiry? — A: No; clients never hold tombstones.
- Q: Apply the same model to events? — A: Yes, but in a separate issue.
- Q: ADR? — A: Yes, amending ADR 0005 and 0010.
