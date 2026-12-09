# Nack redelivery

## Context

Split out of durable consumers
(`issues/resolved/resolved-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`,
grill of 2026-12-07). That issue gives consumers a name, an
`es-consumer` header on acks, and a position derived from acks
(`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`).
A nack does not move the position, and nothing brings a nacked event
back: resume starts after the highest ack, so a nack followed by a
later ack is skipped on resume.

Redelivery was split out because it needs the server to push events on
its own (timers, work that only the leader does, a place to park
events), which is new server-driven behaviour.

## Questions to settle

- **What a nack redelivers.** To whom (the same consumer, or any
  subscription of it), when (at once, after a delay, with backoff), and
  how many times before the event is parked. Where parked events go.
- **Server-driven or client-driven.** Does the server redeliver, or is
  redelivery left to a client that reads `es.acks`?
- **Work sharing.** Several subscriptions with the same consumer UUID
  are allowed today and do not share work. Decide whether a consumer
  can spread events across its subscriptions. Avoid the term "consumer
  group": "member" already names a RAFT participant.
- **Idempotent follow-ons on a retry.** `vision.md#nack-redelivery-follow-on-idempotency`
  leaves open whether a handler that emitted follow-ons with a nack
  re-emits them on redelivery. A re-published `es-id` is answered
  `Duplicate`, which counts as success, so reusing the follow-on's
  `es-id` may be enough; this has not been worked through.

## Relevant files

- `event-sorcerer-client-sdk/src/connection.rs` — `Subscription::nack`,
  `notify_to`.
- `event-sorcerer-sdk/src/storage/demux.rs` — duplicate handling.
- `vision.md` — "Event handlers: ack, nack, and atomic follow-on
  events".
