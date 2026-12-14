# TTL expiry tombstones an event, and every topic states both TTLs

When an event passes its TTL, the events TTL chunk (`events.ttl_chunk`)
turns it into a **tombstone** instead of deleting it. A second TTL, the
topic's `tombstoneTtl`, later deletes the tombstone. Projection
rows already work this way (`docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`).
To make the second TTL always defined, `ttl` and
`tombstoneTtl` become required on every topic, events and
projections alike.

This revises two earlier decisions:

- `docs/adr/0005-log-driven-ttl-eviction.md` said that the dedup window
  matches the event's retention. It is now the retention plus the
  topic's tombstone TTL.
- `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md` said that a
  projection type without a `tombstoneTtl` keeps its tombstones
  forever. Every topic now has one, and never is written as an explicit
  `null` (ADR 0026).

Settled while grilling
`issues/issue-01a244a6-bf86-7deb-864b-df62187ca749-event-ttl-tombstones.md`
(2026-12-07).

## Context

`events.ttl_chunk` deleted expired events outright: it shredded each
event's bytes in its bundle with `0x55`, deleted its `es_events` row,
and the link edges went with the row by cascade. Gate 2 refuses an
event whose `es-id` is already in `es_events`, so once the row was
gone, a resubmitted event with the same id was stored again. The dedup
window therefore ended the moment the payload expired.

A topic's `ttl` and a projection type's `tombstoneTtl` were
optional, and an absent value meant "never". An event can expire
through its own `es-ttl` or through the group's governing TTL even when
its topic has no `ttl`, so an optional tombstone TTL would leave
such an event's tombstone without a defined lifetime.

## Decision

1. **Step 1 turns an expired event into a tombstone.** A tombstone is
   an `es_events` row whose new `deleted_by` column is
   `ES_TTL_TIME_CHECK`. It keeps `id`, `log_index`, `part`, `topic`,
   `event_kind`, `ingested_at` and its range in the bundle
   (`part_start`, `body_start`, `part_end`). Its `delete_after` becomes
   the chunk's cutoff plus the topic's `tombstoneTtl`. The chunk
   shreds the event's bytes with `0x55`, as before, clears its
   `headers` to an empty list, and deletes its link edges in both
   directions, so a chain purge stops reaching past it as it did when
   the row was deleted.
2. **Step 2 deletes a tombstone whose `delete_after` has passed**, and
   then any bundle row that nothing points into.
3. **One order and one bound for both.** One chunk picks at most
   `max_events` rows whose `delete_after` is below the cutoff, live
   events and tombstones together, in `(delete_after, id)` order, before
   it changes any of them. It never deletes a tombstone that it made.
4. **`tombstoneTtl = PT0S` means no tombstone.** Step 1 deletes the
   event outright, which is the behaviour from before this decision. A
   projection type with `PT0S` keeps no tombstones either: its TTL chunk
   deletes an expired row outright, and a `projection-entry.deleted`
   that wins the ordering guard removes the row instead of replacing
   it. Both are still announced as deletes. Such a type's ordering
   guard no longer refuses a stale upsert after a delete or an expiry;
   that is the topic author's choice.
5. **Readers skip tombstones; dedup and checkpoints see them.**
   `read_all`, `read_one`, `read_by_id`, `read_range`, `read_after`,
   `count_after`, and the chain purge's count of live chain members all
   filter on `deleted_by IS NULL`, and no new link edge is recorded
   toward a tombstone. Gate 2's dedup check and checkpoints see them. A
   checkpoint document for a tombstone carries its id, topic and kind
   as `es-meta-event-*` headers, because its bytes are shredded and
   cannot be parsed back. A bundle row is kept while any event row,
   live or a tombstone, points into it (ADR 0016 is unchanged).
6. **Both TTLs are required on every topic.** `topic.created` without
   `ttl` or `tombstoneTtl` is refused, and `topic.changed`
   cannot leave out `ttl`. `tombstoneTtl` is no longer
   refused on a topic that is not a projection type. Each value is an
   ISO 8601 duration, or `null` for never (ADR 0026, which replaced the
   earlier rule that a very large integer in milliseconds, up to
   `i64::MAX`, was in effect never). Every TTL is capped at one
   thousand years, so a sum of a time and a TTL cannot overflow.
7. **`es-ttl` and the governing TTL affect only step 1.** The effective
   TTL is still the smallest of `es-ttl`, the topic's `ttl` and
   the governing TTL. Step 2 always uses the topic's
   `tombstoneTtl`.
8. **A topic without a registry row keeps no tombstones.** That covers
   the group-topic, the evict topic and the acks topic, which are never
   declared, and every topic in a group without a registry. A topic
   that a publish auto-creates gets `ttl = null` and
   `tombstoneTtl = PT0S`, which is what such a topic had before:
   the topic itself never expires an event, and an event that `es-ttl`
   or the governing TTL expires leaves no tombstone.

The registry's own row, `es.topics`, needs both fields in its
`topic.created` like any other topic, but its rows never expire, so the
values are not used.

## Considered Options

- **Delete expired events outright, as before** — rejected. The dedup
  window then ends with the payload, so a client that retries a
  submission after the payload expired stores it twice.
- **Keep a separate table of expired ids for dedup** — rejected. A
  tombstone row in `es_events` needs no second table, no second index
  and no second checkpoint section, and it reuses the chunk's existing
  order and bound.
- **Keep `tombstoneTtl` optional with "unset means forever"** —
  rejected. Forever is easy to reach by accident and grows storage
  without bound. A required value makes the author choose, and `null`
  expresses "forever".

## Consequences

- **Storage grows by one small row per expired event** for as long as
  its topic's `tombstoneTtl`. The bundle row that the tombstone
  points into is also kept, with the event's bytes shredded.
- **An expired event takes two chunks to leave `es_events`**, unless
  its topic's `tombstoneTtl` is `PT0S`.
- **An event's `delete_after` is set whenever its topic has a registry
  row**, because `ttl` is always set. A topic with `ttl: null`
  still gives `NULL`, as the column did before.
- **Subscribers are not told that an event expired.** The tombstone
  stays at the event's log index, which a live subscriber has already
  passed. An ephemeral broadcast is tracked in
  `issues/issue-01a2537c-74ec-7378-a1e6-02e95feab59a-broadcast-event-expiry-ephemerally.md`.
- **The schema changed in place.** There were no production databases
  when this was decided (2026-12), so there is no migration; a
  database with the old `es_events` layout is refused when it is
  opened.
