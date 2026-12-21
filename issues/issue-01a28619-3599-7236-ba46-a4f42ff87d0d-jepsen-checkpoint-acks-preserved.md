# Jepsen check that checkpoints preserve consumer positions and acks

## Context

Spun out of `jepsen-checkpoint-catch-up` (`5e9f2a3c7d44`). Acks live on the
reserved `es-acks` topic (ADR 0019) and consumer positions are derived from
acks in apply (ADR 0025). A node that catches up from a checkpoint must end
with the same consumer positions as the other members, and acks written
during the transfer must not be lost or applied twice.

The Jepsen harness has no ack workload: the client does `:write`, `:read`, `:peek` and `:metrics`, and none of them reads consumer positions or acks.
The checker has no position check.
This needs a new ack
operation in `client.clj` and a checker that compares consumer positions
across members after a checkpoint catch-up.

Builds on the wipe-and-rejoin and lagging-follower scenarios from
`jepsen-checkpoint-catch-up`.

## Relevant files

- `jepsen/src/event_sorcerer/jepsen/client.clj`, `checker.clj`
- `docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`
- `docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`
