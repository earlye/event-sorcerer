# Metrics-as-events convention

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's Observability
section resolves `e982`: metrics are per-RAFT-group timeseries events
— `{ topic: "metrics", raft-group-id, members-up, members-down, lag,
... }` — with each group publishing into its *own* metrics topic
rather than a single shared one (avoiding a fleet-wide bottleneck /
single point of failure). The admin UI's "group topology with member
health/metrics graphs" view depends on this convention actually being
implemented and emitted by `event-sorcerer-sdk`.

Today, the only "metrics" that exist are `api/src/routes/admin.rs`'s
`GET /cluster/metrics`, which returns raw `openraft::RaftMetrics`
directly — not events published into a per-group metrics topic, and
not consumable the way the vision describes (`event-sorcerer-sdk`
emits, any `client-sdk` consumer displays).

Depends on the groups/topics data model and events API (sibling
blocker issues) existing first, since a metrics topic is a per-group
topic like any other.

This is one of several sibling blocker issues spun out from the
admin-UI grill (groups/topics, events API, causal-tracing parent map,
projections API, `client-sdk` crate, metrics-as-events convention,
minimal admin-scoped authz) — these may get consolidated as that grill
continues.

## Relevant files

- `vision.md` (Observability section) — the metrics-as-events model,
  per-group topic rationale, and the "poor man's Datadog" central-viewer
  pattern.
- `vision.md` (Consistency and replication section) — the "group
  bootstrap is an atomic event bundle" pattern this issue's metrics-
  topic creation is one instance of.
- `api/src/routes/admin.rs` — current `GET /cluster/metrics` (raw
  `openraft::RaftMetrics`, not the target model).
- `event-sorcerer-sdk/src/node.rs` — current `submit()`/`metrics()`
  methods the emission mechanism builds on.
- `issues/issue-019f6760-...-multi-group-instantiation-routing.md` —
  owns group bootstrap generally; this issue's `topic.created` for
  metrics is just one event in that bundle, not a separate mechanism.

## Next steps

Design work is done (see Grill Log) — remaining work is
implementation, not further grilling. Central-viewer aggregation is
explicitly out of scope for this issue (may become its own issue
later, when actually needed).

## Grill Log

### 2026-07-17

- Q: How does `event-sorcerer-sdk` actually emit a metrics event,
  given it does no wire serialization? — A: Entirely internal — a
  background task (owned by `event-sorcerer-sdk`, spawned from
  `EventSorcererNode::new()`/`bootstrap()`) constructs the metrics
  event and calls the same internal `submit()`-equivalent path
  (`raft.client_write()`) directly, no HTTP/`api` involvement at all.
- Q: Does the metrics topic need a deterministic/reserved id so every
  replica can compute it independently? — A: No — walked back this
  premise entirely. `topic.created` (for metrics, same as any topic)
  goes through ordinary RAFT consensus: whichever replica's bootstrap
  logic submits it picks the id once, and every other replica just
  learns it from the replicated entry, the same as any other event —
  no independent computation needed, so no need to fake `uuidv7`
  entropy or invent a custom UUID version either. A genuinely random
  `uuidv7` is fine. Idempotent re-creation (don't mint a second metrics
  topic on restart) is handled by checking topic-name uniqueness
  before submitting, which also gives discoverability for free (a
  client looks up "the topic named `metrics`" the same ordinary way it
  looks up any topic by name).
- Q: (subtask, houses the general pattern discovered here) Group
  bootstrap as an atomic event bundle — A: `group.created {id:
  group-id, name, rbac}` followed by `topic.created` for the metrics
  topic (and any other standard topics), submitted together via the
  `atomic` bundle policy right after RAFT's own `initialize()` forms
  the group. `group.created` is the same `{entity}.created` pattern as
  topics/projection-types — its own id is the group's own id, its own
  Atomic-tier metadata projection holds name/RBAC. This general pattern
  is owned by `multi-group-instantiation-routing` conceptually (not
  reopening that issue's own closed design work), recorded in
  `vision.md`'s Consistency and replication section; this issue's
  metrics-topic creation is just one event within that bundle.
- Q: Emission cadence/trigger? — A: Metric-specific, not one uniform
  mechanism — discrete state transitions (e.g. a hypothetical
  circuit-breaker opening/closing) emit reactively, at the moment the
  transition happens; continuously-varying values (memory, CPU,
  events/sec) are sampled on a periodic timer. Standard observability
  practice, not something novel to invent. No special demux/storage
  handling needed either way — both just land in the same
  auto-created metrics topic via different internal trigger points.
- Q: Is the "current health" projection in scope, and what tier? — A:
  In scope. **External tier, composed in `api` (not
  `event-sorcerer-sdk`), using the SDK's direct in-process callback API
  rather than looping back over HTTP to itself** — considered and
  rejected Durable-Relayed specifically because it would require
  building the leader-invokes-native-projector mechanism that doesn't
  exist anywhere yet, for a consistency guarantee this use case doesn't
  need: metrics events are already durable, so "current health" is
  trivially recomputable from history even if a projector's own local
  state is lost, and no operator response to a health signal happens
  on a timescale where microseconds-vs-milliseconds could matter.
  Composing in `api` rather than `event-sorcerer-sdk` keeps the core
  metrics-agnostic — an embedder that doesn't want metrics collection
  at all (avoiding its own measurement overhead) never pays for it —
  and `api`'s implementation becomes the reference example for how any
  other `event-sorcerer-sdk` consumer hooks in an external-but-embedded
  native projector generally. Recorded in `vision.md`'s Observability
  and In-process projectors sections.
- Q: Is the "poor man's Datadog" central-viewer pattern in scope? — A:
  No, explicitly out of scope for this issue — may become its own
  issue later, when actually needed.

This closes out `metrics-as-events-convention`'s design work.

### 2026-12-03

- Q: Who creates the metrics topic now that ADR 0006 has the operator
  supply the bootstrap bundle and makes no topic mandatory? — A:
  Nobody explicitly. A topic is created by its first write
  (`CONTEXT.md`, Topic; the topic-registry issue says "Publishing to
  an unknown topic creates it, unless a plugin objects" and that the
  registry is "an optional index, not a source of truth"). The emitter
  writes to `es-topic: metrics` in each group, and each group has its
  own store, so the topic is per group automatically. No
  name-uniqueness check is needed. An operator who wants the topic in
  the registry puts its `topic.created` in their own bootstrap bundle.
  This removes the dependency on the topic registry and on group
  bootstrap, and it supersedes the 2026-07-17 entries about
  `topic.created` and the group bootstrap bundle. (Answered from the
  code and docs, not asked.)
- Q: Where does the metrics emitter live, and who turns it on?
  (`vision.md`'s Observability section said both that metrics
  generation belongs in `event-sorcerer-sdk` and that embedders that
  don't want metrics never pay for it.) — A: Both hold.
  `event-sorcerer-sdk` provides only the ability to emit (hooks/traits,
  or the ability to wrap a layer with a reporter); the implementation
  lives in a new crate, `event-sorcerer-sdk-metrics`. An embedder that
  does not depend on that crate pays only by knowing the interface, at
  compile time. The implementation must not live in `api`, because the
  split between the SDK and `api` exists so that someone can provide
  an alternative `api`. For a first version the SDK may need no new
  hook: `node.raft` is public (openraft's metrics watch channel), along
  with `node.metrics()` and `node.submit_bundle()`. A hook trait is
  needed only for values that the public API cannot see (for example,
  storage write rates). This supersedes the 2026-07-17 entry saying
  that the SDK spawns the task from `new()`/`bootstrap()`. Recorded in
  `docs/adr/0013-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`.
- Q: Where does the "current health" projector live? (`vision.md`'s
  Observability section and the 2026-07-17 entry put it in `api`.) —
  A: In `event-sorcerer-sdk-metrics`, beside the emitter, as a second
  opt-in piece. It does not belong in `api` for the same reason as
  the emitter: the SDK/`api` split exists so that someone can provide
  an alternative `api`, and an alternative `api` must still get the
  health projection (which admin-ui-generic-projection-view and
  minimal-admin-scoped-authz depend on). Our `api` only starts both
  pieces for each group it hosts and serves the projection through
  its ordinary routes. It stays External tier. This supersedes the
  2026-07-17 entry's "composed in `api`" placement; the user noted
  that their thinking has moved on since that grill. Recorded in
  `docs/adr/0013-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`.
- Q: Which nodes emit metrics events, given that only the leader can
  write through raft? — A: Every node reports its own metrics.
  `event-sorcerer-sdk-metrics` defines a metrics-forwarder trait; each
  node's emitter hands its samples to it. On the leader the forwarder
  can write locally; on a follower it sends the sample to the leader.
  `api` provides the reference implementation over HTTP, which is new
  code (for example, posting to the leader's `/events`). The metrics
  crate never depends on `api`. Each sample is tagged with the
  reporting node's id. Group-level values that only the leader knows
  (per-member replication lag) come from the leader's own report. (The
  user first agreed to a leader-only first version and then revised it
  in the same session: since the forwarder makes followers able to
  report, all nodes report from the start.) (Checked in the code: `submit_bundle()` writes through openraft's `client_write()`,
  which refuses on a follower with `ForwardToLeader`, so followers
  cannot write. `api` does not forward writes to the leader today:
  `/events` answers a follower's refusal with 503 and names the
  leader, and admin membership changes answer 307 to the leader. So
  the reference forwarder is new code, not a reuse of an existing
  forwarding path.)
- Q: How does the health projector run and learn about new metrics
  events? — A: It is an ordinary projector: it subscribes to the
  `metrics` topic's events and emits health projection entries.
  Reading from the topic means that it sees every node's samples, not
  only its own node's. (Which node or nodes run it, and the
  subscription mechanism given that the SDK has no subscription API
  yet, are settled in the next entry.)
