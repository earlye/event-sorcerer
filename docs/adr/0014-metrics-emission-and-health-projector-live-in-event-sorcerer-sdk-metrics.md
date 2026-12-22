# Metrics emission and the health projector live in `event-sorcerer-sdk-metrics`

`event-sorcerer-sdk` does not emit metrics; its public API exposes what an emitter needs to
read. The emitter itself, the code that samples values and writes
metrics events to `es-topic: metrics` in each group, lives in a new crate,
`event-sorcerer-sdk-metrics`. An embedder turns metrics on by depending on that crate and
starting it; nothing starts it automatically.

The "current health" projector lives in the same crate, beside the emitter, as a second opt-in
piece. It stays External tier. Our `api` only starts both pieces for each group it hosts and
serves the projection through its ordinary routes.

Amended by `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`:
the crate's topics are now in its own namespace, `metrics`. The samples
topic is `metrics.samples` and the health projection type is
`metrics.health`. The rest of this ADR still says `metrics` and
`health`, and `es_topics` for the registry, which is now `es.topics`.

The first version needs no new hook in the SDK: `node.raft` (openraft's metrics watch channel),
`node.submit_bundle()` and `node.read_after()` are public. A hook trait is
added only for values that the public API cannot see, such as storage write rates.

The emitter and the health projector write nothing until their node has applied the group's
`bootstrapped` fact. `apply()` records that fact with the group's first application entry, and
only that entry may declare the topic registry
(`0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`). Metrics start as
soon as a node has a leader, which is before an operator's bootstrap bundle commits, so without
the wait a sample could become the first entry, and the bundle's declaration of the registry
would be Rejected for the group's whole life. Each piece checks the group configuration once at
start and again whenever `last_applied` changes on the metrics watch channel, and stops checking
once it has seen the fact, since the fact is never removed. The fact is replicated through the
log, so a follower that has applied it can forward a sample to a leader that has applied it too.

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
  and `--metrics-ttl` in `api`, where `null` stamps `es-ttl: null`, no request). A group whose
  governing TTL is shorter still evicts sooner, since the stored retention is the shorter of
  the two. In a
  group with a topic registry, a per-topic TTL on `metrics` also applies, and the stored
  retention is the shortest of the three.
- **Health is a projection, and its rows do not expire.** The health projector keeps one row
  per node in the `health` projection type, keyed by node id. Each time it becomes active it
  declares `health` with `topic.created { asProjection: true }` and `ttl` and
  `tombstoneTtl` both `null`, if the registry has no row for it yet. So its rows
  and tombstones are never evicted, unless `health` was already declared with other
  TTLs. A row is written only when a node's health changes, so a TTL could delete the only
  row of a node that stays healthy. A node that leaves the membership gets a tombstone
  instead of a row. Projection types need the topic registry, so a group whose bootstrap
  bundle did not declare `es_topics` has no health projection; the projector logs a warning
  and writes nothing there.
- **A rebuild folds whatever samples remain.** Each time a projector becomes active, it
  re-reads the `metrics` topic that remains and compares the result with the rows of
  the `health` projection. Its verdicts depend only on each node's latest sample and on samples
  from the last few intervals, so samples older than 14 days do not change them. A node with no
  sample left is judged from a fresh leader view if the membership still names it, and its row
  stands if no fresh leader view is held. If the held leader view leaves the node out, its row
  is tombstoned. Each write's `es-source-index` is the
  projector's `last_applied` index, not a sample's. Each write is itself a later log entry, so
  the index grows across writes, rebuilds and leader changes, and the ordering guard does not
  drop a newer verdict. A projector that has not yet applied another member's last write may
  have its first writes refused. It then reads the rows again and rewrites them once it
  catches up.
- **Where the health projector runs is chosen per node.** (Amended 2026-12-07; it previously
  ran only while its node led, with no way to change that.) `api`'s `--health-projector` flag
  takes `when-leader` (the default: `while_leader()`, so by default only the leader runs it),
  `on` (`always()`, whatever the node's role) or `off` (not on this node). Every running
  projector writes through the same `HttpForwarder` as the samples, so a follower's row writes
  are forwarded to the leader. Running it on a follower, or on several nodes at once, is safe
  because the rows that a projector writes depend only on the log up to the index that it
  stamps on them, so the ordering guard in `upsert_row` keeps the verdict of the projector that
  has applied the most. The same guard makes a `when-leader` write that races a loss of
  leadership harmless. The module doc of `event_sorcerer_sdk_metrics::health` ("Why several
  members can run it") gives the argument and its two short-lived gaps. A standalone
  executable that runs the projector through the client SDK is tracked separately.

- **The projector delivers to sinks, and a local timer marks silent nodes down.** The projector
  hands its verdicts to `HealthSink`s. A sink receives only the nodes whose health changed,
  as `apply(changes, at)`, where each change holds the node, its old health and its new health.
  The projector keeps one baseline per sink, the verdicts that the sink last accepted. A failed
  delivery leaves the baseline unchanged. The projector retries on its next delivery attempt
  (any raft metrics change, or the timer), and a retry sends the current verdicts' difference
  from the baseline, which need not be the change that failed. Sinks
  in `event-sorcerer-sdk-metrics`: `ProjectionSink` (the `health` projection described above,
  which reads the stored rows as its own state), `BroadcastSink` (fans out to child sinks, with
  one baseline per child, so that one failing child does not stop the others) and `ConsoleSink`
  (stdout, stderr or a file). Datadog, Slack and PagerDuty sinks are not built.

  A sample's `ingested_at` cannot make a node time out when no sample arrives, which can happen
  to a projector that projects elsewhere and outlives the leader of the group it reads. So the
  fold also records, on a monotonic clock, when it folded each node's sample (the clock is
  injectable), and a timer re-judges at intervals of one third of `stale_after`. A node that the
  projector has not heard from within `stale_after` is `Down`. Local receipt time avoids clock
  skew between nodes. The existing rule stays: a sample older than `stale_after`, measured against the newest
  `ingested_at`, is still stale, so one node's fast clock cannot make the others stale.

  The cost is that the verdicts are no longer a pure function of the log. A rebuild after a failed
  catch-up keeps the receipt times of the samples that the old fold held. A rebuild after the
  projector becomes active again drops the fold and those times, and treats every sample as
  received now. Replaying the same log later can give different verdicts. The SDK's projection write guard drops a write whose `source_index` does not exceed
  the stored row's, and a timer re-judge runs at an unchanged `last_applied`. So a sink
  declares whether it orders by `last_applied` (`orders_by_last_applied`), and the timer drives
  only sinks that return false. `ProjectionSink` returns true, so the timer never writes it.
  The `metrics.health` projection is written when a sample arrives, or when a later raft apply
  makes the projector compare the fold with the rows again after a write (the recheck). A
  stored verdict now also depends on local receipt time, not only on the log.

  Rejected: a synthetic index above `last_applied` (a later real entry could carry a lower
  index and lose), bypassing the `source_index` guard, and sending every sink the full verdict
  set so that each sink de-duplicates.
- **A group that nothing has written to reports no metrics, by design.** A group initialized
  without a bootstrap bundle has no `bootstrapped` fact until its first write, so until then it
  has no samples and no health rows. Metrics are for monitoring and troubleshooting groups
  that are running, not for debugging a new one. A group that cannot get past bootstrap shows
  its errors in the log quickly anyway.

## Follow-ups

- Now that `topic.changed { ttl }` exists
  (`0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`), decide whether a
  14-day per-topic TTL on `metrics` should replace the `es-ttl` that the emitter stamps on every
  sample. A per-topic TTL needs the group's registry, which only the group's first application
  entry can declare, so the per-sample header would still be needed in groups without one.
