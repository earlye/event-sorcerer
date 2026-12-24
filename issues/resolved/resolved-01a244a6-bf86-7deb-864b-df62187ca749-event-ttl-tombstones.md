# Give events the two-step TTL that projection rows have

## Context

Split out of `issue-01a24297-fbd4-7353-9560-6b80d57d7b28-projection-ttl-expiry-not-announced.md`
(grill of 2026-12-04). There the user decided that a projection row's TTL
turns the row into a tombstone (`deleted_by = ES_TTL_TIME_CHECK`), and a
second TTL deletes the tombstone (ADR 0018). The user wants the same model
for events: the first TTL tombstones an event, and the second deletes it.

Today `events.ttl_chunk` deletes expired events outright (ADR 0005). It
shreds the event's bytes in its bundle with `0x55`, deletes the `es_events`
row, and the link edges go with the row by cascade. Events have no
tombstones, and every event reader assumes that a row it finds is live.

## Why events need a tombstone

Dedup. Gate 2 in `apply()` refuses an event whose `id` is already in
`es_events`. A tombstone keeps the `id`, so a resubmitted event is still
refused after the payload has expired, until the second TTL deletes the
tombstone. The dedup window becomes retention plus the tombstone TTL; ADR
0005 currently says that the window matches retention.

Telling subscribers that an event expired is wanted too, but it is a
separate issue: `resolved-01a2537c-74ec-7378-a1e6-02e95feab59a-broadcast-event-expiry-ephemerally.md`.
The tombstone cannot notify anyone itself, because it stays at the event's
original log index, which a live subscriber has already passed.

## Decisions

### What a tombstone keeps

- **Kept:** `id`, `log_index`, `part`, `topic`, `event_kind`, `ingested_at`,
  and a new `deleted_by` column set to `ES_TTL_TIME_CHECK`. `delete_after`
  is reset to the chunk's cutoff plus the topic's `tombstoneTtlMillis`.
- **Dropped at step 1:**
  - The event's bytes are shredded with `0x55`, as today. ADR 0016 does not
    change: a bundle row is deleted once no event row, live or tombstoned,
    points into it, and its retention for unstored parts has passed or is
    unset.
  - `headers` are cleared. This also meets the crypto-shred issue's rule
    that nothing plaintext survives
    (`issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`).
  - The link edges are deleted, so chain purge behaves as it does today: an
    expired root stops reaching its descendants at step 1.
- **Readers:** `read_all`, `read_one`, `read_by_id`, `read_range`,
  `read_after`, and the check that a chain-purge root exists all skip
  tombstones (`deleted_by IS NULL`). Only dedup in `apply()` and checkpoints
  see them.

### The TTL chunk

Like `projection-entry.ttl_chunk`, one `events.ttl_chunk` picks expired
live events and expired tombstones together, in one order and under one
bound, before changing anything. A chunk therefore never deletes a
tombstone that it just made. Step 2 deletes the tombstone row, and then any
bundle that nothing points into.

### The second TTL: `tombstoneTtlMillis`, required on every topic

- `tombstoneTtlMillis` in the topic registry becomes **required** on every
  topic, events and projections alike. The refusal of the field on topics
  that are not projections is removed. `topic.created` without it is
  refused, and `topic.changed` cannot remove it.
- It must be required on every event topic, not only on topics with a
  `ttlMillis`, because an event can also expire through its own `es-ttl`
  header or the group's governing TTL.
- The value is a non-negative integer. **`0` means immediate delete:** step
  1 deletes the row outright and leaves no tombstone, which is today's
  behavior for events.
- There is no "never" value. A topic that wants tombstones that are, in
  effect, permanent sets a very large value (up to `i64::MAX`), so
  `cutoff + tombstoneTtlMillis` must saturate rather than overflow.
- On projection topics this replaces "unset means the tombstone is kept
  forever". A projection topic with `0` loses its tombstones at once, so its
  ordering guard no longer refuses a stale upsert after expiry. That is the
  topic author's choice.
- `es-ttl` and the governing TTL affect only step 1. Step 2 is per topic.

### `ttlMillis` is required too

- `ttlMillis` becomes required on every topic, by the same rule:
  `topic.created` without it is refused, and `topic.changed` cannot remove
  it. The registry no longer has a "never evicted" value for a topic.
- It is a non-negative integer. A topic that wants events that are, in
  effect, permanent sets a very large value (up to `i64::MAX`), so
  `ingested_at + ttl` must saturate rather than overflow. With `0`, events
  expire at the next TTL chunk.
- The effective TTL is still the smallest of `es-ttl`, the topic's
  `ttlMillis`, and the group's governing TTL. Only the topic's value can no
  longer be missing.

### Documentation

- A new ADR records event tombstones and the required `ttlMillis` and
  `tombstoneTtlMillis`,
  and says that it revises ADR 0005's statement that the dedup window
  matches retention, and ADR 0018's "unset means forever".
- CONTEXT.md's **Tombstone** entry, defined only for projection rows today,
  gains the event case. The **Topic registry** entry says that
  `ttlMillis` and `tombstoneTtlMillis` are required.

There are no production databases, so no migration or backfill is needed.

## Relevant files

- `event-sorcerer-sdk/src/ttl.rs`: proposes `events.ttl_chunk`
- `event-sorcerer-sdk/src/storage/demux.rs`: `run_events_chunk`, Gate 2,
  and the registry's `tombstoneTtlMillis` checks
- `event-sorcerer-sdk/src/storage/event_store.rs`: the `es_events` schema,
  `chunk`, and the read paths
- `event-sorcerer-sdk/src/storage/projection.rs`: `expire`, the precedent
  for step 1 and step 2
- `event-sorcerer-sdk/src/storage/registry.rs`: `tombstoneTtlMillis`
- `event-sorcerer-sdk/src/storage/checkpoint.rs`
- `docs/adr/0005-log-driven-ttl-eviction.md`,
  `docs/adr/0016-*.md`, `docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`

## Grill Log

### 2026-12-07

- Q: What is an event tombstone for, given that events have no ordering guard? — A: Two things: dedup (a tombstone keeps the event's `id`, so Gate 2 keeps refusing a resubmitted event until the second TTL) and telling subscribers that the event expired.
- Q: How does a subscriber find out that an event expired, given that the tombstone sits at a log index that a live subscriber has already passed? — A: Out of scope here. The user wants an ephemeral broadcast to interested subscribers that is never recorded (a stored announcement would itself need a TTL). Tracked as `resolved-01a2537c-74ec-7378-a1e6-02e95feab59a-broadcast-event-expiry-ephemerally.md`. This issue covers the tombstone and dedup.
- Q: What does an event tombstone keep? — A: It keeps `id`, `log_index`, `part`, `topic`, `event_kind`, `ingested_at`, and a new `deleted_by = ES_TTL_TIME_CHECK`, with `delete_after` reset to the cutoff plus the second TTL. Step 1 shreds the bytes with `0x55` as today, clears `headers`, and deletes the link edges, so chain purge behaves as it does today. Every read path filters with `deleted_by IS NULL`; only dedup in `apply()` and checkpoints see tombstones. A bundle row is deleted once no live or tombstoned event points into it.
- Q: Where does the second TTL live, and what does leaving it unset mean? — A: In the per-topic `tombstoneTtlMillis`, which becomes required on every topic, events and projections alike, so it is never unset. `0` means immediate delete (no tombstone). There is no "never" value: a very large value such as `i64::MAX` gives tombstones (or TTLs) that are, in effect, permanent.
- Q: Should `ttlMillis` stay optional? — A: No. It becomes required on every topic too, with a very large value for events that are, in effect, permanent.
