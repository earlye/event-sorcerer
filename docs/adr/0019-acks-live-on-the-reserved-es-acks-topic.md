# Acks live on the reserved topic `es.acks`

An ack or nack is an event of system kind `ack` or `nack`, on the
group's reserved topic `es.acks`, with an `es-links` entry `acks` that
names the acked event. Follow-on events travel in the same bundle, on
their own topics. Gate 1 enforces the topic in both directions, and
without conditions, as it already rejects kinds under
`es.subscription.`: a part of kind `ack` or `nack` must be on
`es.acks`, and `es.acks` accepts only those two kinds. Like `es.evict`,
`es.acks` exists in every group without being declared, so it never
gets a registry row or a topic TTL, and no `topic.created` or
`topic.changed` may name it.

Settled while reviewing the client SDK
(`issues/resolved/resolved-019f6761-b0c8-7cb0-a094-2c4d42777657-client-sdk-crate.md`,
2026-12-05).

## Context

The first version of `event-sorcerer-client-sdk` published an ack as a
user event of kind `ack` on the acked event's topic. Every subscriber
to that topic then received the ack, and a handler that acked every
event it received acked its own acks forever. The crate's own example
did this.

## Decision

- Acks and nacks go to `es.acks`, never to the acked event's topic. A
  subscriber to the acked event's topic does not receive them. A
  subscriber to `es.acks`, or to the whole group, does.
- `ack` and `nack` are system kinds in `event-sorcerer-wire`'s closed
  list, so a client cannot build them as user kinds.
- The client SDK refuses to ack or nack an ack or a nack
  (`PublishError::AckOfAck`). In `notify_to`, the callback's verdict on
  an ack or nack publishes only its follow-ons. So a whole-group
  subscriber that acks everything does not loop.
- An ack records which event it acks, not which consumer sent it.
  Naming the consumer is part of durable consumers
  (`issues/issue-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`).
  Later (2026-12-07), that work made every ack and nack carry the
  header `es-consumer`, which Gate 1 requires; see
  `docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`.

## Rejected alternatives

- **Leave ack and nack out of the client SDK until durable consumers
  exist.** The server gives acks no meaning yet. But `es.acks` does
  not rule out durability later, and it removes the loop now.
- **Filter acks out on the client side.** Every client, in every
  language, would have to get the filter right, and a topic subscriber
  would still pay to receive every ack on its topic.

## Consequences

- The Gate 1 rule cannot be loosened later without letting acks back
  onto ordinary topics, where existing subscribers would start
  receiving them. Treat it as permanent.
- The rule is a Gate 1 check, so `apply()` does not re-run it. A log
  entry written before the rule, with an `ack` on an ordinary topic,
  still replays as it did.
- Whole-group subscribers now receive every ack in the group. They
  must skip or tolerate them; the client SDK's refusal to ack an ack
  keeps them from looping.
