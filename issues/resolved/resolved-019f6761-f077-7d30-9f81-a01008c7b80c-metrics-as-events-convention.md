# Metrics-as-events convention

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's Observability
section resolves `e982`: metrics are per-RAFT-group timeseries events
(`{ topic: "metrics", raft-group-id, members-up, members-down, lag,
... }`), and each group publishes into its *own* metrics topic rather
than into one shared topic, which would be a fleet-wide bottleneck and
a single point of failure. The admin UI's "group topology with member
health/metrics graphs" view, admin-ui-generic-projection-view and
minimal-admin-scoped-authz depend on these events and on a "current
health" projection built from them.

Today the only metrics are `api/src/routes/admin.rs`'s
`GET /cluster/{group}/metrics`, which returns raw `openraft::RaftMetrics`.
That route stays.

The design, as re-grilled on 2026-12-03. The 2026-07-17 entries about
`topic.created`, the group bootstrap bundle, SDK-spawned emission and
an `api`-composed projector are superseded.

- **No dependency on the topic registry or on group bootstrap.** A
  topic is created by its first write (`CONTEXT.md`, Topic). The
  emitter writes to `es-topic: metrics` in each group, and each group
  has its own store, so the topic is per group automatically. Nobody
  emits `topic.created` for it. An operator who wants it in the
  registry puts that event in their own bootstrap bundle
  (`docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`).
- **A new crate, `event-sorcerer-sdk-metrics`**, holds three pieces
  (`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`):
  - the **emitter**, opt-in and run on every node. It samples its
    node on a timer, and also right away on discrete transitions
    (a role, leader or membership change).
  - the **metrics-forwarder trait**, which delivers a node's sample
    to its group's leader, since only the leader can write through
    raft. Delivery is best-effort: a failure is logged and dropped.
  - the **health projector**, an External-tier projector that reads
    the `metrics` topic and writes "current health" entries through
    the forwarder. The embedder decides where it runs.
- **`event-sorcerer-sdk` gains no new hook for the first version.**
  The public `node.raft` metrics watch channel, `node.metrics()`,
  `node.submit_bundle()` and `node.read_after()` are enough. A hook is
  added only for values that the public API cannot see (for example,
  storage write rates).
- **`api` supplies the reference HTTP forwarder** (submit locally on
  the leader; otherwise post to the leader's `/events/v1/{group}`) and
  wires things up. For each hosted group it starts the emitter and the
  health projector, with the projector active only while that node
  leads. The emitter uses the HTTP forwarder; the projector uses the
  crate's local-only forwarder, so that a write from a node that has
  just lost leadership fails instead of reaching the new leader. The
  health projection is read through `api`'s ordinary routes.
- **The SDK has no subscription API yet**, so the health projector
  uses the same workaround as `api/src/routes/ws.rs`: wait for
  `last_applied` to change on `node.raft.metrics()`, then call
  `read_after`. A proper in-process subscription API is the follow-up
  `issues/issue-01a23f7f-7f60-73aa-a5d1-bcc4417e953d-sdk-subscription-api-for-in-process-projectors.md`.
- The "poor man's Datadog" central viewer is out of scope.

## Relevant files

- `vision.md` (Observability section) — the metrics-as-events model,
  the per-group topic rationale, and the central-viewer pattern (out
  of scope here).
- `vision.md` (In-process projectors section) — the External tier
  that the health projector runs in.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`
  — where the emitter and the projector live, and why.
- `docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md` —
  why nothing creates the metrics topic explicitly.
- `CONTEXT.md` (Topic, Projection, Group).
- `event-sorcerer-sdk/src/node.rs` — `raft`, `metrics()`,
  `submit_bundle()` and `read_after()`: the public API that the new
  crate uses.
- `api/src/routes/ws.rs` — `Connection::watch` and the subscription's
  `read_after` paging: the watch-`last_applied`-then-read pattern.
- `api/src/routes/events.rs` — `submission_error`, the 503 that names
  the leader on a follower. `POST /events/v1/{group}` is what the HTTP
  forwarder posts to.
- `api/src/routes/admin.rs` — `GET /cluster/{group}/metrics` (kept)
  and `leader_url`.
- `api/src/main.rs`, `api/src/cli.rs` — where each hosted group's
  node is started and where flags are parsed.
- `issues/issue-01a23f7f-7f60-73aa-a5d1-bcc4417e953d-sdk-subscription-api-for-in-process-projectors.md` — the follow-up for a real subscription API.

## Next steps

Design work is done (see Grill Log). Implemented in
`event-sorcerer-sdk-metrics` and `api/src/metrics.rs`:

1. Add the `event-sorcerer-sdk-metrics` crate: the metrics event
   shape, the emitter, the `MetricsForwarder` trait with a local
   implementation, and the health projector.
2. In `api`: the HTTP forwarder, the `--metrics-interval-secs` flag, and starting the
   emitter and the leader-only health projector for each hosted group.
3. Unit tests for the event shape, transition detection and health
   folding.

Central-viewer aggregation stays out of scope. It may become its own
issue when it is needed.

Follow-ups, after the topic registry merged
(`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`).
Both are also listed under "Follow-ups" in ADR 0014:

- Decide whether a 14-day per-topic TTL on `metrics`
  (`topic.changed { name: "metrics", ttlMillis }`) should replace the
  per-sample `es-ttl`. A per-topic TTL needs the group's registry, so
  the header would still be needed in groups without one.
- Decide whether the emitter and the health projector should wait for
  the group's `bootstrapped` fact, so that a sample cannot become a new
  group's first application entry and cause the bootstrap bundle's
  declaration of the registry to be Rejected.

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
  `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`.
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
  `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`.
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
  report, all nodes report from the start.) Checked in the code:
  `submit_bundle()` writes through openraft's `client_write()`, which
  refuses on a follower with `ForwardToLeader`, so followers cannot
  write. `api` does not forward writes to the leader today:
  `/events` answers a follower's refusal with 503 and names the
  leader, and admin membership changes answer 307 to the leader. So
  the reference forwarder is new code, not a reuse of an existing
  forwarding path.
- Q: How does the health projector run and learn about new metrics
  events? — A: It is an ordinary projector: it subscribes to the
  `metrics` topic's events and emits health projection entries.
  Reading from the topic means that it sees every node's samples, not
  only its own node's. (Which node or nodes run it, and the
  subscription mechanism given that the SDK has no subscription API
  yet, are settled in the next entry.)
- Q: Which node runs the health projector, and how does it subscribe?
  — A: Not a design decision for the metrics crate. The projector
  just turns observed metrics events into state as of that moment, so
  it can run on a separate node or embedded in the leader
  instance; where to run it depends on the consistency needs of the
  `event-sorcerer-sdk` user. `event-sorcerer-sdk-metrics` provides it
  as a component that the embedder places. Our `api`'s default
  (proposed by the agent and approved by the user): embed it on every
  node, active only while that node is the leader, writing through the
  forwarder. Until the SDK has a subscription API, it finds new events
  the way `api/src/routes/ws.rs` does (wait for `last_applied` to
  change on `node.raft.metrics()`, then `read_after`); a subscription
  API for in-process projectors is a follow-up issue
  (`issues/issue-01a23f7f-7f60-73aa-a5d1-bcc4417e953d-sdk-subscription-api-for-in-process-projectors.md`).

### 2026-12-04

- Q: How long are metrics samples kept? — A: 14 days by default,
  through an `es-ttl` that the emitter stamps on every
  `metrics.sampled` event (`EmitterConfig::sample_ttl`; in `api`,
  `--metrics-ttl-secs` / `EVENT_SORCERER_METRICS_TTL_SECS`, default
  1209600, where 0 stamps none). Reason: metrics are on by default
  (`--metrics-interval-secs` defaults to 10), so in a group with no
  governing TTL the `metrics` topic, and the replication traffic for
  it, would otherwise grow forever. The user asked for "at least
  per-topic TTL by default"; per-topic TTL (`topic.changed { ttl }`)
  does not exist yet, so the per-sample header stands in until the
  topic registry lands. Health records (`health.updated`) keep no
  per-event TTL and stay under the group's policy, because each is
  written only on a change and a short TTL could delete a healthy
  node's only record. A projector rebuild folds whatever samples
  remain; its verdicts use only each node's latest sample and the
  last few intervals, so expired samples do not change them.
- Q: Metrics start as soon as a node has a leader, so a
  `metrics.sampled` sample can commit before the operator's bootstrap
  bundle. The sample then becomes the group's first application entry,
  and the bundle's `topic.created { es_topics }` is Rejected, so the
  group never gets a topic registry (ADR 0013). How should that race
  be closed? The options were: (1) every node waits until it has
  applied the group's `bootstrapped` fact; (2) every node waits for
  `bootstrapped`, except the node that initializes the group: if `api`
  is submitting a bundle, that node starts metrics after the bundle
  commits, and if not, it starts at once (its first sample becomes the
  first entry, which is harmless since no registry was wanted); every
  other node, and any node after a restart, waits for `bootstrapped`;
  the cost is a small "ready to emit" signal from `api` to the metrics
  crate; (3) every node waits for `bootstrapped` or for a grace period
  of a few sampling intervals, whichever comes first, which is simpler
  than 2, but a slow bundle submission could still lose the race. —
  A: Option 1. Metrics are for
  monitoring and troubleshooting long-running groups, not for
  debugging a fresh group, and a group that cannot get past
  bootstrapping shows errors in the log quickly anyway. Accepted
  consequence: a group initialized with no bundle reports no metrics
  until something writes to it. Recorded in ADR 0014.
