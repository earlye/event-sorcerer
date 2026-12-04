# Metrics emission and the health projector live in `event-sorcerer-sdk-metrics`

`event-sorcerer-sdk` does not emit metrics; its public API exposes what an emitter needs to
read. The emitter itself, the code that samples values and writes
metrics events to `es-topic: metrics` in each group, lives in a new crate,
`event-sorcerer-sdk-metrics`. An embedder turns metrics on by depending on that crate and
starting it; nothing starts it automatically.

The "current health" projector lives in the same crate, beside the emitter, as a second opt-in
piece. It stays External tier. Our `api` only starts both pieces for each group it hosts and
serves the projection through its ordinary routes.

The first version needs no new hook in the SDK: `node.raft` (openraft's metrics watch channel),
`node.submit_bundle()` and `node.read_after()` are public. A hook trait is
added only for values that the public API cannot see, such as storage write rates.

The reasons:

1. **Embedders that don't want metrics pay nothing at run time.** An embedder that does not
   depend on the crate runs no sampling task, writes no metrics events and runs no health
   projector. It compiles none of the crate's code.
2. **An alternative `api` keeps metrics and the health projection.** The split between
   `event-sorcerer-sdk` and `api` exists so that someone can provide an alternative `api`. If
   the emitter or the health projector lived in `api`, a replacement would lose them or have to
   rewrite them. The admin UI's projection view and admin-scoped authz depend on the health
   projection.

## Considered Options

- **The emitter in `api`.** Rejected for reason 2.
- **The health projector composed in `api`** (the earlier placement in `vision.md`). Rejected for
  reason 2.
- **The emitter started automatically inside `event-sorcerer-sdk`, with an opt-out** (an earlier
  plan had the SDK spawn it from `new()`/`bootstrap()`). Rejected for reason 1:
  every embedder would carry the code, and embedders that don't want metrics would have to know
  to turn it off.
- **A cargo feature flag in `event-sorcerer-sdk`.** This also costs nothing at run time when the
  flag is off. The separate crate was chosen.

## Consequences

- **Nobody creates the metrics topic explicitly.** A topic is created by its first write, and
  each group has its own store, so the emitter's first write creates the topic in each group.
  An operator who wants the topic in the topic registry puts its `topic.created` in their own
  bootstrap bundle (`0006-group-bootstrap-is-an-operator-supplied-bundle.md`).
- **Follower-to-leader forwarding is a trait that `event-sorcerer-sdk-metrics` defines and
  `api` implements.** Only the leader can write through raft, so a follower's per-node sample
  has to reach the leader. The dependency points from `api` to the metrics crate, never the
  other way.
- **Samples expire after 14 days by default.** Each node adds one log entry per interval, and
  `api` turns metrics on by default, so without a limit the `metrics` topic would grow, and add
  replication traffic, forever in a group with no governing TTL. The emitter therefore stamps
  an `es-ttl` on every sample: 14 days unless configured otherwise (`EmitterConfig::sample_ttl`,
  and `--metrics-ttl-secs` in `api`, where 0 stamps none). A group whose governing TTL is
  shorter still evicts sooner, since the stored retention is the shorter of the two. In a
  group with a topic registry, a per-topic TTL on `metrics` also applies, and the stored
  retention is the shortest of the three.
- **Health records keep the group's policy.** They carry no `es-ttl`. A health record is
  written only when a node's health changes, so a short TTL could delete the only record of a
  node that stays healthy.
- **A rebuild folds whatever samples remain.** Each time a node becomes leader, its health
  projector re-reads the whole `health` topic and the `metrics` topic that remains. Its verdicts
  depend only on each node's latest sample and on samples from the last few intervals, so
  samples older than 14 days do not change them. A node with no sample left is simply not
  re-judged, and its last health record stands.

## Follow-ups

- Now that `topic.changed { ttlMillis }` exists
  (`0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`), decide whether a
  14-day per-topic TTL on `metrics` should replace the `es-ttl` that the emitter stamps on every
  sample. A per-topic TTL needs the group's registry, which only the group's first application
  entry can declare, so the per-sample header would still be needed in groups without one.
- In a new group, a sample from the emitter can commit before the bootstrap bundle does. The
  sample then becomes the group's first application entry, and the bundle's declaration of the
  registry is Rejected for the group's whole life (ADR 0013, Consequences). Decide whether the
  emitter and the health projector should wait until the group's `bootstrapped` fact exists.
