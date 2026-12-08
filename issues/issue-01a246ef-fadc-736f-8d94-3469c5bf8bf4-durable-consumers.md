# Durable consumers

## Context

Spun out of the client SDK work
(`issues/resolved/resolved-019f6761-b0c8-7cb0-a094-2c4d42777657-client-sdk-crate.md`,
Grill Log 2026-12-05). There, acks and nacks moved to the reserved
per-group topic `es.acks`
(`docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`). An ack
today is a record that some subscriber handled an event. The server
gives it no meaning: nothing redelivers on a nack, nothing tracks a
consumer's progress, and an ack does not say which consumer sent it.
Consumer identity was explicitly left out of scope there; this issue
holds it.

## Plan (settled by the 2026-12-07 grill)

A **consumer** (CONTEXT.md) is a reader of one group whose position
the server remembers across connections.

1. **Identity.** A consumer is named by a UUID that the client
   generates (v7 recommended, any version accepted), unique within its
   group. The topics it reads are not part of its identity.
2. **Acks name their consumer.** New header `es-consumer: <uuid>` on
   `ack` and `nack`. Gate 1 requires it, and an `es-links` entry
   `acks`, on both kinds; checks that it parses as a UUID; and rejects
   it on every other kind and on the outer message. `apply()` does not
   re-run Gate 1, so it must tolerate an ack without either (older
   entries): such an ack moves no position.
3. **Position.** Reserved projection `es.consumers`, undeclared like
   `es.acks`, one row per consumer UUID. `apply()` maintains it: on an
   `ack` with `es-consumer`, look up the acked event's group-log
   position and raise the row to it if higher. A nack does not move
   it; an ack of an event not in the log changes nothing. Row body
   `{ "index": <u64>, "part": <u32> }`; `es-source-index` is the ack's
   log index. ADR 0021.
4. **Access.** Readable like any projection (`GET`, `projections`
   subscriptions). Only `apply()` writes it: Gate 1 rejects every part
   on `es.consumers`, and every `topic.created`/`topic.changed` that
   names it.
5. **Subscribe.** New header `es-meta-consumer: <uuid>`, required on
   every `events` subscription, not used on `projections`
   subscriptions. The subscription starts after the consumer's row as
   read on the serving member, as if sent as `since`/`since-part`;
   with no row, at the start of the log. `es-meta-since` (and
   `-since-part`) optionally override where that one subscription
   starts and do not move the stored position. `until` and `length`
   combine normally. Several subscriptions may share a consumer UUID.
   Delivery is at least once.
6. **Every ack goes through `es.acks`.** No bypassed bare-ack path in
   this issue.
7. **Client SDK.** Subscribing takes a consumer UUID and sends
   `es-meta-consumer`; `Subscription::ack`, `::nack` and `notify_to`
   add `es-consumer` automatically.

## Out of scope (follow-up issues)

- `issues/issue-01a253d4-baa0-703e-975e-f9d51afdbc8a-nack-redelivery.md`
  — redelivery, parking, work sharing, idempotent follow-ons on retry.
- `issues/issue-01a253d4-babd-7795-9c9e-ecc001502d5a-bypassed-bare-acks.md`
  — the cheap ack path from `vision.md#per-subscription-ack-durability`.
- `issues/issue-01a253d4-ba82-7261-9cd0-85eb672e305c-consumer-since-moves-position-back.md`
  — whether `since` should move a position back.
- `issues/issue-01a253d4-bad9-76dc-bf15-125faf4f23b0-consumer-row-cleanup.md`
  — expiring or deleting abandoned `es.consumers` rows.

## Relevant files

- `event-sorcerer-wire/src/kinds.rs` — `ACK`, `NACK`, `ACKS_TOPIC`,
  `ACKED_LINK`.
- `event-sorcerer-wire/src/validate.rs` — `gate_one_only_checks`, which
  holds the `es.acks` rules.
- `event-sorcerer-sdk/src/storage/demux.rs` — `undeclared_core_topic`,
  which makes `es.acks` exist without being declared.
- `event-sorcerer-client-sdk/src/connection.rs` — `Subscription::ack`,
  `Subscription::nack`, `Subscription::notify_to`.
- `event-sorcerer-client-sdk/src/event.rs` — `AckOrNack`.
- `vision.md` — "Event handlers: ack, nack, and atomic follow-on
  events", and "Durability tiers, per topic".

## Grill Log

### 2026-12-07

- Q: Is this one issue, or should it be split? — A: Split. This issue
  covers a consumer name chosen by the client, acks that carry it, a
  per-consumer position kept as a projection derived from `es.acks`,
  a subscribe option that resumes from that position, and whether a
  bare ack can skip `es.acks`. Nack redelivery, backoff, parking,
  consumer groups that share work, and idempotent follow-ons on a
  retry move to a follow-up issue. Redelivery needs the server to push
  events on its own (timers, leader-only work, a parking place), which
  is new server-driven behaviour; positions are derived state built on
  mechanisms that already exist.
- Q: What names a consumer, and what is its identity? — A: A UUID that
  the client generates; v7 is recommended but not enforced. It is
  unique within one group. Its position is a group-log position
  (index plus part). The topics a consumer reads are not part of its
  identity: reading topic A and later topic B resumes B from A's
  position, and a client that wants separate positions uses separate
  consumers. `Consumer` added to CONTEXT.md.
- Q: How does an ack name its consumer? — A: An optional header,
  `es-consumer: <uuid>`, on `ack` and `nack` events. Not a link (a
  link names an event, and a consumer is not one) and not the body
  (system facts travel as `es-*` headers, readable without parsing a
  body). An ack without it stays anonymous, as today. Gate 1 checks
  that it parses as a UUID of any version and that it appears only on
  `ack`/`nack`. The client SDK adds it when a subscription is opened
  for a consumer.
- Q: Where does a consumer's position live, and what is it? — A: In
  the reserved projection `es.consumers`, one row per consumer UUID,
  maintained in `apply()` from acks that carry `es-consumer`. The
  position is the highest acked group-log position and only moves
  forward; a nack does not move it; an ack of an event not in the log
  changes nothing. Recorded as
  `docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`.
- Q: Can a bare ack skip `es.acks` and update the position directly?
  — A: Not in this issue; every ack goes through `es.acks`. The cheap
  path (a bare ack becomes a bypassed write to the consumer's
  `es.consumers` row, chosen at subscribe time) moves to its own
  follow-up issue. The logged path is needed regardless for acks with
  follow-ons, nothing needs the optimisation yet, and the cheap path
  raises its own questions: a projection that apply derives and that
  also takes bypassed writes, and a leader change that can lose rows
  and so resume a consumer behind where it was. It also interacts
  with the per-write consensus bypass opt-out issue.
- Q: How does a subscription resume from a consumer's position? — A:
  A new subscribe header, `es-meta-consumer: <uuid>`, **required** on
  every `events` subscription (not on `projections` subscriptions,
  which have nothing to ack). The server starts the subscription after
  the consumer's `es.consumers` row, read on the serving member, as
  if it had been sent as `since`/`since-part`; with no row, at the
  start of the log. `es-meta-since` is an optional override of where
  that one subscription starts; it does not move the stored position
  (whether it should is tracked in
  `issues/issue-01a253d4-ba82-7261-9cd0-85eb672e305c-consumer-since-moves-position-back.md`).
  Delivery is at least once: a lagging member or unapplied acks can
  redeliver events already acked. Several subscriptions may share one
  consumer UUID; the server does not lock it. Because every
  subscription now has a consumer, this reverses the earlier answer
  that `es-consumer` is optional on acks: `es-consumer` is required on
  `ack`/`nack`, and Gate 1 rejects an ack or nack without it. Abandoned `es.consumers` rows are tracked
  in `issues/issue-01a253d4-bad9-76dc-bf15-125faf4f23b0-consumer-row-cleanup.md`.
- Follow-up issues filed: nack redelivery
  (`issues/issue-01a253d4-baa0-703e-975e-f9d51afdbc8a-nack-redelivery.md`)
  and bypassed bare acks
  (`issues/issue-01a253d4-babd-7795-9c9e-ecc001502d5a-bypassed-bare-acks.md`).
- Q: Who can read and write `es.consumers`? — A: Any client can read
  it like any projection (`GET`, `projections` subscriptions); authz
  will later restrict reads to operators with the right role. Only
  `apply()` writes it: Gate 1 rejects projection writes that name it
  and `topic.created`/`topic.changed` that name it. Row body is
  `{ "index": <u64>, "part": <u32> }`, the values a client would send
  as `since`/`since-part`; `es-source-index` is the ack's log index.
  Being readable is also what lets an operator find rows to delete
  later, by TTL or by hand.
