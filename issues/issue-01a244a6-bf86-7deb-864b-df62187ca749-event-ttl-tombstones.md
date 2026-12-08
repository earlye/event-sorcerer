# Give events the two-step TTL that projection rows have

## Context

Split out of `issue-01a24297-fbd4-7353-9560-6b80d57d7b28-projection-ttl-expiry-not-announced.md`
(grill of 2026-12-04). There the user decided that a projection row's TTL
turns the row into a tombstone (`deleted_by = ES_TTL_TIME_CHECK`), and a
second TTL deletes the tombstone. The user wants the same model for
events: the first TTL tombstones an event, the second deletes it.

Today `events.ttl_chunk` deletes expired events outright, and events have
no tombstones.

## Open questions

- What does an event tombstone keep, and who reads it (checkpoints,
  subscribers, the chain)?
- How does this interact with crypto-shredding
  (`issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`)
  and with ADR 0016 (the store keeps each bundle as logged)?
- Where does the second TTL live (per topic, like `tombstoneTtlMillis`)?

## Relevant files

- `event-sorcerer-sdk/src/ttl.rs`, `event-sorcerer-sdk/src/storage/demux.rs`
- `docs/adr/0005-log-driven-ttl-eviction.md`

## Grill Log

### 2026-12-07

- Q: What is an event tombstone for, given that events have no ordering guard? — A: Two things: dedup (a tombstone keeps the event's `id`, so Gate 2 keeps refusing a resubmitted event until the second TTL) and telling subscribers that the event expired.
- Q: How does a subscriber find out that an event expired, given that the tombstone sits at a log index that a live subscriber has already passed? — A: Out of scope here. The user wants an ephemeral broadcast to interested subscribers that is never recorded (a stored announcement would itself need a TTL). Tracked as `issue-01a2537c-74ec-7378-a1e6-02e95feab59a-broadcast-event-expiry-ephemerally.md`. This issue covers the tombstone and dedup.
- Q: What does an event tombstone keep? — A: It keeps `id`, `log_index`, `part`, `topic`, `event_kind`, `ingested_at`, and a new `deleted_by = ES_TTL_TIME_CHECK`, with `delete_after` reset to the cutoff plus the second TTL. Step 1 shreds the bytes with `0x55` as today, clears `headers`, and deletes the link edges, so chain purge behaves as it does today. Every read path filters with `deleted_by IS NULL`; only dedup in `apply()` and checkpoints see tombstones. A bundle row is deleted once no live or tombstoned event points into it.
