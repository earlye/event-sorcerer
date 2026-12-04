# Metrics emission and the health projector live in `event-sorcerer-sdk-metrics`

`event-sorcerer-sdk` provides only the ability to emit metrics: hooks or traits, or the ability
to wrap a layer with a reporter. The emitter itself, the code that samples values and writes
metrics events to `es-topic: metrics` in each group, lives in a new crate,
`event-sorcerer-sdk-metrics`. An embedder turns metrics on by depending on that crate and
starting it; nothing starts it automatically (grill of `metrics-as-events-convention`,
2026-12-03).

The "current health" projector lives in the same crate, beside the emitter, as a second opt-in
piece. It stays External tier. Our `api` only starts both pieces for each group it hosts and
serves the projection through its ordinary routes.

A first version may need no new hook in the SDK. `node.raft` is public (openraft's metrics watch
channel), and so are `node.metrics()` and `node.submit_bundle()`. A hook trait is needed only for
values that the public API cannot see, such as storage write rates.

The reasons:

1. **Embedders that don't want metrics pay nothing at run time.** An embedder that does not
   depend on the crate runs no sampling task, writes no metrics events and runs no health
   projector. Its only cost is knowing the interface, at compile time.
2. **An alternative `api` keeps metrics and the health projection.** The split between
   `event-sorcerer-sdk` and `api` exists so that someone can provide an alternative `api`. If
   the emitter or the health projector lived in `api`, a replacement would lose them or have to
   rewrite them. The admin UI's projection view and admin-scoped authz depend on the health
   projection.

## Considered Options

- **The emitter in `api`.** Rejected for reason 2.
- **The health projector composed in `api`** (the 2026-07-17 grill's placement). Rejected for
  reason 2.
- **The emitter started automatically inside `event-sorcerer-sdk`, with an opt-out** (the
  2026-07-17 grill had the SDK spawn it from `new()`/`bootstrap()`). Rejected for reason 1:
  every embedder would carry the code, and embedders that don't want metrics would have to know
  to turn it off.
- **A cargo feature flag in `event-sorcerer-sdk`.** This also costs nothing at run time when the
  flag is off. It was not chosen; the user chose a separate crate.

## Consequences

- **Nobody creates the metrics topic explicitly.** A topic is created by its first write, and
  each group has its own store, so the emitter's first write creates the topic in each group.
  An operator who wants the topic in the topic registry puts its `topic.created` in their own
  bootstrap bundle (`0006-group-bootstrap-is-an-operator-supplied-bundle.md`).
- **Follower-to-leader forwarding is a trait that `event-sorcerer-sdk-metrics` defines and
  `api` implements.** Only the leader can write through raft, so a follower's per-node sample
  has to reach the leader. The dependency points from `api` to the metrics crate, never the
  other way.
