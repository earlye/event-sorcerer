# Bare acks as bypassed writes

## Context

Split out of durable consumers
(`issues/resolved/resolved-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`,
grill of 2026-12-07). There, every ack goes through `es.acks` and
`apply()` derives the consumer's position from it
(`docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`).
`vision.md#per-subscription-ack-durability` asks for a cheaper path for
a consumer that tolerates redelivery: a bare ack (no follow-ons) that
updates the position without being logged.

The candidate design: a consumer chooses the path at subscribe time,
and a bare ack on the cheap path becomes a **bypassed write**
(`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`)
to that consumer's `es.consumers` row. The highest-position rule lets
both kinds of write update the same row.

## Questions to settle

- `es.consumers` would be a projection that `apply()` derives and that
  also takes bypassed writes. No type does both today.
- A leader change can lose bypassed rows that were not yet pushed, so a
  consumer could resume behind where it was. Is that acceptable for the
  consumers who choose this path (at-least-once delivery already
  allows it)?
- How this interacts with
  `issues/issue-01a22ad3-ac53-7697-8146-1227643f6a08-per-write-consensus-bypass-opt-out.md`.
- The subscribe header that chooses the path, and whether the SDK picks
  the path per ack (bare ack → cheap, ack with follow-ons → logged).
