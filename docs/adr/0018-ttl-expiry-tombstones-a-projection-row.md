# TTL expiry tombstones a projection row, and is announced as a delete

When a live projection row passes its type's `ttlMillis`, the
projection TTL chunk (`projection-entry.ttl_chunk`) turns it into a
tombstone instead of deleting it. The tombstone keeps the row's own
`source_index` and has `deleted_by = ES_TTL_TIME_CHECK`, a fixed UUID
that means "deleted by the TTL time check". Each such tombstone is
announced on the projection feed as an ordinary
`projection-entry.deleted`. When a tombstone passes its type's
`tombstoneTtlMillis`, the chunk deletes it, and that is not announced.

This amends `docs/adr/0005-log-driven-ttl-eviction.md`, whose chunk
deletes every expired row, and
`docs/adr/0010-topics-and-projection-types-are-one-concept.md`, whose
subscription (decision 3) promised the live apply tail but did not
hear of expiry.

Settled while grilling
`issues/resolved/resolved-01a24297-fbd4-7353-9560-6b80d57d7b28-projection-ttl-expiry-not-announced.md`
(2026-12-04).

## Context

The projection TTL chunk deleted expired rows, live rows and
tombstones alike, with one bounded `DELETE`. It ran inside `apply()`
but was never handed the entry's projection writes, so nothing reached
the feed that serves `/ws/v1` subscriptions. A subscriber kept every
expired row in its copy until it was sent the current rows again
(after `current-rows`, the rows that follow replace its copy). A
subscriber that never falls behind is never sent them again, so it kept
those rows until it started a new subscription.

Announcing the deletion needs an `es-source-index` and an
`es-deleted-by`, and neither has an obvious value for an expiry:
`es-deleted-by` is normally the id of the source event that triggered a
delete, and nothing triggered this one.

## Decision

1. **A live row that expires becomes a tombstone.** The chunk keeps
   the row's stored `source_index`, clears its headers and body as an
   explicit delete's tombstone does, and sets `deleted_by` to
   `ES_TTL_TIME_CHECK` (`event-sorcerer-sdk/src/bundle/mod.rs`,
   `00000000-0000-7000-8000-000000000000`). The tombstone's
   `delete_after` is the chunk's cutoff plus the type's
   `tombstoneTtlMillis`, or never when the type has none (revised by
   ADR 0021: every type has one). This matches
   a delete's tombstone, which counts from the delete's ingestion stamp.
2. **The tombstone is announced as an ordinary delete.** The chunk
   appends a `ProjectionWrite::Deleted` to the entry's writes, so it
   takes the existing path: it is announced once the entry commits, and
   an atomic rollback drops it. A subscriber receives
   `projection-entry.deleted` with `es-source-index` set to the row's
   index and `es-deleted-by` set to `ES_TTL_TIME_CHECK`.
3. **An expired tombstone is deleted and not announced.** Clients never
   hold tombstones, so there is nothing for them to remove.
4. **One order and one bound for both.** The chunk takes at most
   `max_events` rows whose `delete_after` is below the cutoff, ordered
   by `(delete_after, id)`, live rows and tombstones together, so that
   every member changes the same rows at the same log index. It picks
   its rows before it changes any, so it never deletes a tombstone that
   it made. Because `tombstoneTtlMillis` is never negative, a new
   tombstone is not yet due at that cutoff either.
5. **Only the TTL time check produces `ES_TTL_TIME_CHECK`.** Gate 1
   rejects a client's `projection-entry.deleted` whose `es-deleted-by`
   parses to it. The value has the version 7 layout with a zero
   timestamp, which no UUIDv7 generator produces. Gate 1 does not
   refuse it as an `es-id`, so a client could still name an event with
   it, but a delete that names that event is then refused.

Why the row's own index and not the chunk's log index: `es-source-index`
is the position of the projector's source event, which may live in
another group's log, so the chunk's log index is a number from a
different space. The row's own index falls under the client's rule
that a write of equal index is applied, so the client removes the row.
Keeping a tombstone also keeps the ordering guard working after expiry:
a late upsert with a lower or equal index is still refused, and a
higher one writes the row again.

Events were out of scope here.
`docs/adr/0021-ttl-expiry-tombstones-an-event.md` gives
`events.ttl_chunk` the same two steps. It also revises this decision:
`tombstoneTtlMillis` is now required on every topic, so there is no
"unset means the tombstone is kept forever", and a type whose
`tombstoneTtlMillis` is `0` keeps no tombstones at all: its chunk
deletes an expired row outright and still announces it.

## Considered Options

- **Delete the row and announce it with the chunk's log index** —
  rejected. The chunk's log index is a position in this group's log,
  while a row's `es-source-index` is a position in its projector's
  source, possibly another group's log. Comparing the two means
  nothing, so a client could refuse the delete or apply it over a newer
  row.
- **Delete the row and announce it with the row's own index** —
  rejected. The client would remove the row, but the server would hold
  nothing for the guard to compare against. A late upsert with a lower
  index, which the guard would have refused while the row was live,
  then writes the row again, and the expired entity comes back.
- **Tombstone the row and announce it** — chosen. It reuses the
  explicit delete's tombstone and announcement, so clients and the
  guard need no new cases.

## Consequences

- **Storage grows for types with `ttlMillis` and no
  `tombstoneTtlMillis`.** Each expired row now leaves a tombstone that
  is kept forever, as explicit deletes already do. The type's owner
  bounds it by setting `tombstoneTtlMillis`. (ADR 0021 makes
  `tombstoneTtlMillis` required, so this case no longer exists.)
- **An expired row takes two chunks to leave the table**: one to
  tombstone it, and one after its tombstone TTL to delete it.
- **`event_store::chunk` is now used only for the event store.** The
  projection chunk runs `crate::storage::projection::expire`, which
  picks its rows with the same predicate and order. (ADR 0021 gives
  `event_store::chunk` the same two steps.)
- **A subscriber that misses the delete because the feed overflowed**
  is sent the current rows again, as for any missed delete, and drops
  the row then, because the row is not among them
  (`issues/resolved/resolved-01a24297-fbd0-7311-87ec-aacd590ece83-projection-resend-replace-marker.md`).
