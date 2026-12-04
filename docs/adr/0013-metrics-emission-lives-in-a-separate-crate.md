# Metrics emission lives in a separate `event-sorcerer-sdk-metrics` crate

`event-sorcerer-sdk` provides only the ability to emit metrics: hooks or traits, or the ability
to wrap a layer with a reporter. The emitter itself, the code that samples values and writes
metrics events to `es-topic: metrics` in each group, lives in a new crate,
`event-sorcerer-sdk-metrics`. An embedder turns metrics on by depending on that crate and
starting it; nothing starts it automatically (grill of `metrics-as-events-convention`,
2026-12-03).

A first version may need no new hook in the SDK. `node.raft` is public (openraft's metrics watch
channel), and so are `node.metrics()` and `node.submit_bundle()`. A hook trait is needed only for
values that the public API cannot see, such as storage write rates.

The reasons:

1. **Embedders that don't want metrics pay nothing at run time.** An embedder that does not
   depend on the crate runs no sampling task and writes no metrics events. Its only cost is
   knowing the interface, at compile time.
2. **An alternative `api` keeps metrics.** The split between `event-sorcerer-sdk` and `api`
   exists so that someone can provide an alternative `api`. If the emitter lived in `api`, a
   replacement would lose metrics or have to rewrite them.

## Considered Options

- **The emitter in `api`.** Rejected for reason 2.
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
- **Where the health projector lives is still open.** This decision covers only emission.
