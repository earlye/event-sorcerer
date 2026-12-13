# Clean up abandoned consumer rows

## Context

Spun out of durable consumers
(`issues/resolved/resolved-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`,
grill of 2026-12-07). Every `events` subscription names a consumer by a
client-generated UUID, and a consumer that acks gets a row in the
reserved projection `es.consumers`. `es.consumers` is undeclared and
has no TTL, so its rows are never removed. A client that generates a
fresh UUID on every run and acks leaves one row per run.

## Questions to settle

- Should `es.consumers` rows expire, for example after a TTL measured
  from the last ack (ADR 0018 tombstones a row when its TTL passes)?
  How is the TTL set for an undeclared type?
- Or should a consumer be deleted explicitly, by an event that names
  it?
- What does a consumer whose row expired resume from: the start of the
  log, as a new consumer does?

## Grill notes

- 2026-12-07 (durable-consumers grill): `es.consumers` is readable like
  any projection, so an operator can find stale rows to choose for
  deletion by hand as well as by TTL. Authz will later restrict reads
  to operators with the right role.
