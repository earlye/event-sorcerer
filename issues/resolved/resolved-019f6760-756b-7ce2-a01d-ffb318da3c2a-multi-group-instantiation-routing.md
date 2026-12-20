# Multi-group instantiation & routing

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's "Consistency
and replication" section (`vision.md#group-scoped-topics`) describes `{group}`-scoped
topics: an instance declares `rafts=` (groups it's a voting member of)
and can be a voting member of several otherwise-unrelated groups at
once (ordinary multi-raft). Originally titled "Groups/topics data
model," but grilling separated the "topics" half out entirely (see
Grill Log) — this issue is now scoped to just **group instantiation
and routing**, the API-layer composition problem.

The 2026-09-18/21 grill moved group bootstrap into this issue's scope
once the event-bundle mechanism landed and made a real bundle submit
possible. Group configuration became replicated state as a result:
`group.configured {key, value}` events on the group-topic, read back
from a group-configuration projection, with the governing TTL ceiling
as the first consumer.

## Relevant files

- `vision.md#group-scoped-topics` (Consistency and replication) — the group/`rafts=`/
  `remote=` model; `vision.md#group-bootstrap-metadata-projections` — group bootstrap.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode` wraps exactly
  one `openraft::Raft` instance (one log, one state machine, one
  `storage_root`) — no group/topic concept; `node.rs bootstrap()`
  swallows the local-only `InitializeError::NotAllowed`.
- `event-sorcerer-sdk/src/routes.rs` — `raft_router`'s own doc comment
  already anticipates this: *"a caller `.nest()`s wherever it likes...
  one call per group"* (also see `resolved-019f628c-...-sdk-mountable-raft-router.md`).
  The SDK's router is prefix-agnostic; `DEFAULT_RAFT_PREFIX` is
  `api`'s own choice, at `api/src/routes/mod.rs DEFAULT_RAFT_PREFIX :49@840631dfed67`.
- `event-sorcerer-sdk/src/ttl.rs TTL_TOPIC` — `TTL_TOPIC`, the fixed string
  `"es.ttl"` this issue retires in favour of the group-topic.
- `api/src/routes/admin.rs` — current cluster-wide (non-group-scoped)
  admin operations, to become per-group; `admin.rs metrics()` is the
  metrics handler, which already serves the whole `RaftMetrics`
  including the node id.
- `api/src/lib.rs spawn_bootstrap()` — `spawn_bootstrap`, which polls every peer's
  `/cluster/metrics` for liveness and discards the body.
- `issues/issue-019f6761-...-metrics-as-events-convention.md` — where
  the bootstrap-bundle pattern was first recorded, discovered while
  grilling that sibling issue; it belongs conceptually to this issue's
  scope (group instantiation).

## Next steps

Implementation shape settled across the 2026-07-15, 2026-07-22 and
2026-09-18/21 grills.

<a name="do-retire-instance-flag-first"></a>
**Sequencing.** Do
`issues/resolved/resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
first. It replaces operator-declared peer ids with generated,
storage-persisted instance ids, which deletes the peer-id half of the
`--group` grammar below. Implementing this issue first means writing
`PeerSpec`'s `id@url` parsing and `Cli::validate()`'s duplicate-id and
id-collides-with-instance checks, then removing them.

### Config

- `--rafts` is removed outright. `--group`/`EVENT_SORCERER_GROUPS` is
  required, n >= 1, one `Vec<GroupSpec>` clap field with
  `value_delimiter = ';'` between groups. One entry:
  `<group-id>:<peer-id>@<url>,<peer-id>@<url>`; a bare `<group-id>`
  with no colon is single-member mode. The peer-id half goes away with
  the sequencing issue above.
- A peer URL is that peer's raft *base* mount, and `api` appends
  `/{group-id}` at parse time, so `A@http://a:9001/raft` in group `G1`
  becomes the membership entry `http://a:9001/raft/G1`. The convention
  fixes only the suffix, so per-peer prefix freedom survives
  (`api/tests/cluster.rs three_node_convergence_and_leader_failover() :263-267@840631dfed67` runs three nodes at `/raft`,
  `/internal/raft/v1` and `/x`) and `network.rs` is untouched. A peer
  that does not follow the convention is still addable at runtime via
  `add-learner`, which takes a verbatim `base_url`.
- The group id is a uuid: it is permanent, appears in URLs, appears
  inside `group.created`, and *is the group-topic's name*, so it lands
  in the `topic` column of every control-plane event.
- `--instance` stays one shared uuid across every group this node
  joins, until the sequencing issue retires it.
- `--storage-root` becomes a base dir; each group gets
  `{base}/group-{id}/`. `EventSorcererNode::new` already takes a
  caller-supplied `storage_root`, so this is zero new mechanism.

  > **Updated 2026-09-25 (single-turso-db-per-group grill):** per-group
  > `storage` is now `{ io, name }` — a live `turso_core::IO` plus an
  > opaque, IO-interpreted db name — not a directory
  > (`issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  > Q12). The reference server's `PlatformIO` default is
  > `{base}/{group-id}/group.db` under a `--storage-root` base; the SDK
  > names nothing and makes no directories.
- `--http-addr` stays one shared value — one HTTP server, every
  group's routes mounted on it.
- `--bootstrap-leader` becomes
  `--bootstrap-group <group-id>[=<bundle-path>]`, repeatable and
  comma-separated, `EVENT_SORCERER_BOOTSTRAP_GROUP`. One flag rather
  than the July plan's `--bootstrap-leader-for` plus a separate bundle
  flag: two flags can contradict each other (a bundle for a group this
  node does not create, or a creation with no bundle), which would be
  a cross-field validation rule to write and document, and the node
  that creates a group is only its *first* leader — RAFT leadership
  moves at the next election, so "leader" was the misleading part.
- `--governing-ttl-millis` is removed. The ceiling comes only from
  replicated group config; unset still means unlimited.
- `--max-bundle-bytes`, `--max-bundle-parts`, `--ttl-interval-secs`
  and `--ttl-chunk-events` stay instance-wide, applied identically to
  every group this node runs. None of them can diverge replicas:
  `SubmissionLimits` is Gate 1 only by design, TTL interval is local
  pacing, and chunk size rides in the replicated body. Keeping the
  byte limit instance-wide also keeps `routes/mod.rs router()`'s
  invariant trivially true — a follower must never refuse an entry its
  leader already accepted — whereas a per-group byte limit would need
  per-group route layering.
- Add clap's `env` feature (not currently enabled) and an
  `EVENT_SORCERER_<NAME>` fallback for every flag.

### Routes

- `/cluster/{group}/init`, `/cluster/{group}/add-learner`,
  `/cluster/{group}/change-membership`, `/cluster/{group}/metrics` —
  `{group}` right after `/cluster`, no version segment (today's admin
  routes have no `/v1` and this issue does not introduce versioning).
- Each group's `raft_router` mounts at an auto-derived
  `/raft/{group-id}` — no per-group prefix field in the `--group`
  grammar.
- `/cluster/{group}/init` accepts an optional
  `multipart/x-es-bundle` body: the group's bootstrap bundle.
- `client.rs`'s toy harness becomes `/client/{group}/write` and
  `/client/{group}/read`. With N nodes there is no single node for an
  unscoped route to bind to, so this is forced rather than chosen; it
  stays the toy harness, and `events-api` replaces it with the real
  `POST /events/v1/{group}`.

### Group creation

- Creation is gated on two conditions, both required: every declared
  peer reachable, **and** none of them reporting the group as already
  initialized. The second is new and closes a live split-brain hole —
  `spawn_bootstrap` already fetches each peer's `/cluster/metrics`
  and discards the body (`lib.rs spawn_bootstrap()`), while the handler already
  serves the whole `RaftMetrics` including `current_leader`,
  `membership_config` and `state` (`admin.rs metrics()`). The
  all-peers-reachable rule is today's behaviour and is kept rather
  than relaxed to a quorum: it is stricter, and it already protects a
  partitioned node from creating a fork.
- On a successful `initialize()`, and only then, submit the
  operator-supplied bootstrap bundle via `submit_bundle`. `api`
  constructs no payloads and needs no body encoding: it decodes an
  already-encoded MIME document with the existing codec and submits
  it.
- One content check: a part with `es-event-kind: group.created` must
  have `es-id` equal to the group being created. This catches a
  bootstrap file copied between deployments without its id edited,
  which would otherwise write a permanently wrong claim into a fresh
  log that no later gate detects. `es-id` is the sole carrier of the
  group id — no body `id` field, so the check needs no codec.
- Gating the submit on a successful `initialize()` makes re-bootstrap
  idempotent for free: openraft refuses to initialize an
  already-initialized group, so a restart never re-submits.
  `vision.md#group-bootstrap-metadata-projections`'s "check topic-name uniqueness before
  submitting" stops being load-bearing. The
  `--bootstrap-group` flag therefore stays in a deployment's config
  permanently and is a no-op after the first success.
- A group created with no bundle is legal — it simply has no recorded
  name or config.
- Empty local state while a peer reports the group initialized:
  refuse that group, loudly, and serve nothing for it, leaving the
  node's other groups running. Starting and catching up by
  replication works mechanically but reintroduces the RAFT lost-disk
  unsafety — a wiped node's persisted `vote` resets to
  `(term=0, node=0)` and can vote twice in one term. The remedy needs
  no new code: `change-membership` to drop the old id, then
  `add-learner` with a fresh identity.
- A single-member group has nobody to ask and is its own majority, so
  it has no protection against this. That is a known limit of
  single-member mode, not an oversight.
- Per-group bootstrap tasks are independent — one group unable to
  reach its peers must not affect the others. Already true:
  `spawn_bootstrap` is a `tokio::spawn`'d task, and it waits
  indefinitely with an escalating log rather than exiting.

### Group configuration

- Build the minimal **group-configuration projection**: apply
  `group.configured {key, value}` into a per-group key/value table. A
  `map<string,string>` is sufficient for now; the projection's fuller
  shape is a separate issue.
- The leader reads the governing TTL ceiling from that projection at
  stamp time instead of from a `with_governing_ttl` builder value. The
  stamp stays and Gate 2 is untouched — only the ceiling's *source*
  moves. This is the first thing in the codebase to read configuration
  out of replicated state; every knob today is a constructor argument.
  A stale read is harmless: whatever the leader stamps is
  authoritative for that entry.
- A group's human-readable name is
  `group.configured {key: "name", value: ...}` — metadata, not an
  identifier, and not part of the `--group` grammar.

### SDK changes

The July grill's "No `event-sorcerer-sdk` changes required" no longer
holds. Three fall out:

- `chunk_bundle` gains a group id so TTL/eviction events publish into
  the group-topic, retiring the fixed string `TTL_TOPIC = "es.ttl"`
  (`ttl.rs TTL_TOPIC`).
- The governing TTL ceiling is read from replicated config at stamp
  time rather than from `EventSorcererNode::with_governing_ttl`.
- **The node constructor takes the group explicitly** (2026-10-02,
  decided, not built): roughly
  `EventSorcererNode::new(group_id, node_id, own_url, peer_urls, storage)`.
  Creating a node tells it to join a group as `node_id`; today it is
  never told *which* group, or that group's peer URLs. Where the group
  comes from is a deployment-environment concern the SDK must not know
  about. It may be operator-configured (a `--group` entry, above), or a
  single-member, federated replication target whose `group_id` the
  host generates (a video game, a remote clinic). So `api` owns knowing
  which group it asks the SDK to join: the group's id and its peer
  URLs. Today's single-group code has no group id: after
  `single-turso-db-per-group`, `node.rs` takes `(id, own base_url,
  Storage)`, and the hosts name the file `{root}/group.db` until this
  issue lands.

### Out of scope

- `POST /events/v1/{group}`, the WebSocket path and the multipart
  response belong to
  `issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md`.
- Retaining TTL chunk events as stored eviction records, and the
  config key governing how long those records live, is ADR 0005 / TTL
  territory.
- A pluggable body-encoding codec trait (JSON first, protobuf via
  plugin, XML supported) is orthogonal — a part already carries its
  own `Content-Type` untouched, so the encoding is self-describing on
  the wire and the trait is only about who parses a body.
- Storage-derived instance identity and URL-only peer declaration:
  `resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`.
- `main.rs main()` builds the advertised URL as
  `http://{http_addr}{prefix}` with a hardcoded scheme and no
  advertise-address override, so binding `0.0.0.0` advertises an
  undialable URL into replicated membership. Pre-existing bug, not
  filed yet, inherited unchanged by this issue.

## Grill Log

### 2026-07-15

- Q: Does this require full multi-raft (one instance running N groups
  concurrently) as new SDK work, or can it be phased? — A: No SDK
  rework needed at all. `raft_router`'s existing design ("one call per
  group," caller decides mount prefix) already anticipates exactly
  this composition. `api` parses a `group-id -> Vec<node-url>` config,
  instantiates one `EventSorcererNode` + `raft_router` per group, and
  dispatches by `{group}` path segment — pure composition at the `api`
  layer, no changes to `EventSorcererNode` itself.
- Q: Does each group get its own storage, and is that already true
  today? — A: Yes — `EventSorcererNode::new` already takes a
  caller-supplied `storage_root: &Path`, so one `storage_root` per
  group (e.g. `{base}/group-{id}/`) already gives per-group storage
  isolation with zero new mechanism.

  > **Updated 2026-09-25 (single-turso-db-per-group grill):** per-group
  > `storage` is now `{ io, name }` — a live `turso_core::IO` plus an
  > opaque, IO-interpreted db name — not a directory
  > (`issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  > Q12). The reference server's `PlatformIO` default is
  > `{base}/{group-id}/group.db` under a `--storage-root` base; the SDK
  > names nothing and makes no directories.
- Q: Should this issue's scope include "topics"? — A: No. Topic
  tagging of events belongs to `events-api`; per-topic/per-projection
  storage layout and compaction became its own large design thread,
  spun out as `resolved-019f67cd-...-per-group-storage-layout.md`; topic
  metadata (name, RBAC) is a projection type, covered there and in
  `projections-api`. This issue was renamed from "Groups/topics data
  model" to "Multi-group instantiation & routing" to reflect that —
  only the group-instantiation half remains here.

### 2026-07-22

- Q: CLI/config shape for declaring multiple groups? — A: Repeated
  `--group` flag, plus an `EVENT_SORCERER_GROUPS` env var, both backed
  by one `Vec<GroupSpec>` clap field with `value_delimiter = ';'`
  between groups (`;` chosen since `,` is already used inside a group
  entry for the peer list). One entry:
  `<group-id>:<peer-id>@<url>,<peer-id>@<url>` — reuses the existing
  `--rafts`/`PeerSpec` grammar (`,` between peers, `@` between id and
  url) rather than inventing a new format or a config file.
- Q: Should all flags gain env var equivalents? — A: Yes — add clap's
  `env` feature and an `EVENT_SORCERER_<NAME>` fallback per flag.
  `bootstrap_leader` becomes a separate `--bootstrap-leader-for`/
  `EVENT_SORCERER_BOOTSTRAP_LEADER_FOR` list-of-group-ids flag rather
  than a marker embedded in each `--group` entry, keeping the `--group`
  grammar uniform.
- Q: Does `--instance` stay one shared uuid across every group this
  node joins, or vary per group? — A: Stays a single shared value —
  matches vision.md's `instance={uuidv7}` appearing once outside any
  group-specific config, and openraft's own model of a NodeId
  identifying a physical node, not a per-group role.
- Q: Given `events-api`/`projections-api` aren't implemented yet,
  what's this issue's route scope? — A: `admin.rs` + `raft_router`
  only — mount N of each, one per configured group. `client.rs`'s toy
  harness is left single-group (or removed); real per-group
  events/projections routes are those other issues' scope.
- Q: Where does the `{group}` path segment go, and does `/cluster`
  gain a version segment? — A: `/cluster/{group}/init` etc. — segment
  right after `/cluster`, no version segment added (today's admin
  routes have no `/v1`; don't introduce versioning as a drive-by
  change this issue doesn't need).
- Q: How is each group's `raft_router` mount prefix chosen? — A:
  Auto-derived `/raft/{group-id}` (`DEFAULT_RAFT_PREFIX + "/" +
  group-id`) for every group — no per-group prefix field in the
  `--group` grammar.
- Q: Is `{group}` just an opaque deploy-time id, or tied to the
  `group.created` event-bundle bootstrap vision.md describes? — A:
  Investigated tying it to a real `group.created`+`topic.created`
  atomic bundle now, but no event/bundle mechanism exists anywhere in
  the codebase yet (`EventSorcererNode::submit` is raw-bytes-only, no
  `Event` type, no `atomic` bundle policy) — that's `events-api`'s and
  `per-group-storage-layout`'s territory. Spun out as its own issue,
  `resolved-019f8c19-...-event-bundle-mechanism.md`, and this issue is now
  marked as blocked by it rather than absorbing that work itself. See
  "Blocked by" above.

### 2026-09-18

- Q: The former blocker resolved 2026-09-17, but only half of what
  this issue's "Blocked by" asked for arrived: the `atomic` policy
  exists (the `es-atomic` header, default `true`, honoured by Gate 2's
  savepoint rollback in `storage/demux.rs apply_bundle()`), while there is still
  no `Event` type — `submit_bundle` takes `Bundle { headers, parts }`
  with raw-byte parts. Does this issue own the group-bootstrap bundle
  submit anyway, or defer it again? — A: Own it. After `initialize()`
  succeeds for a group, the node that drove that group's bootstrap
  submits one atomic bundle (`group.created`, plus `topic.created` per
  always-present topic) via `submit_bundle`, building the parts by
  hand — no `Event` type or SDK addition needed. The bootstrap path
  (`api/src/lib.rs spawn_bootstrap() :293@840631dfed67`, which also hardcodes
  `/cluster/metrics` at `lib.rs spawn_bootstrap()`) is already being rewritten
  per-group by this issue; deferring would mean shipping a group whose
  existence is recorded nowhere in its own log and reopening this same
  path later. `events-api` owns the inbound `POST /events/v1/{group}`
  route, a different code path.
- Q: What encodes the `group.created` / `topic.created` bodies? — A:
  Body encoding is orthogonal to this issue and belongs behind a
  codec trait — JSON first (universal, easy), protobuf via plugin
  (compact, fast), XML supported for those who want it. The wire
  format already carries this per part: a part keeps its own
  `Content-Type` untouched (`bundle/mod.rs encode() :477@840631dfed67`), so the encoding is
  self-describing on the wire and the trait is only about who parses
  a body. This issue emits JSON and does not build the trait.
- Q: Which topics must every group always have? — A: Not this issue's
  question to settle — topics are effectively auto-created (Gate 2 at
  `storage/demux.rs store_event() :487@840631dfed67` reads `es-topic` and writes it as a column
  with no registry existence check), so a group needs no prepopulated
  topic list. Group config is the one that must always exist.
- Q: Does a group get a human-readable name distinct from its opaque
  id? — A: Yes, as nice-to-have metadata carried on the group's own
  config, not as an identifier and not as `--group` grammar.
- Q: Is "group config" a separate always-exists `group-config` topic,
  or vision.md's group-topic? — A: The group-topic. It is privileged
  precisely because its name is *derivable* (the group's own id), so
  it needs no `topic.created` to be addressable; a topic named by the
  fixed string `group-config` would need one to be discoverable, which
  is the chicken-and-egg `vision.md#group-topic-closes-bootstrap-loop` closed, and would add a
  second always-exists exception where `vision.md#only-two-streams-trivially-exist` allows only the
  group-topic and the global per-group event stream. Group
  configuration is instead a `group.configured {key, value}` event
  published into the group-topic (e.g.
  `{key: "group-name", value: "new-name"}`), read back from a
  `group-configuration {key, value}` projection holding the group's
  current config — a `map<string,string>` is sufficient for now. That
  projection's exact shape is a separate issue, not this one's.
  Recorded in `CONTEXT.md` as **Topic** (two senses: stream vs
  registry metadata) and **Group-topic**.
- Q: What parts does the bootstrap bundle carry — vision.md's
  `group.created {id, name, rbac}`, or something narrower now that
  `name` is a `group.configured` key? — A: Neither. The bootstrap
  bundle is a literal multi-part bundle whose *contents are
  operator-supplied*, not constructed by `api`: e.g.
  `[group.created {id}, group.configured {key: "name", value: <name>},
  group.plugins-loaded {[rbac, ...]}, ...]`. It is passed as a
  parameter to the group-creation API, and that parameter can come
  from application config for the node that drives bootstrap
  automatically. Consequences: `api` builds no payloads and needs no
  body encoding (it decodes an already-encoded
  `multipart/x-es-bundle` document with the existing codec and
  submits it), so the codec-trait question from Q1 stays entirely out
  of this issue; and the set of event kinds in the bundle —
  `group.configured`, plugin declarations, RBAC — needs no support
  from this issue at all, since unknown kinds just flow through.
  `vision.md#group-bootstrap-metadata-projections`'s `{id, name, rbac}` payload shape is therefore
  superseded: that content is now per-deployment config, not a shape
  the server knows.
- Q: Which call carries the bootstrap bundle, and does `api` inspect
  it? — A: Only the call that *creates* the group. Group creation
  happens once per group ever (`/cluster/{group}/init` →
  openraft `initialize()`); joining happens N times
  (`add-learner`/`change-membership`) and carries no bundle — a
  joining node receives the bootstrap entries by ordinary log
  replication, and must never re-announce `group.created`. So the new
  parameter goes on the init handler alone. The auto-bootstrap path
  (the node listed in `--bootstrap-leader-for` for that group) reads
  the same `multipart/x-es-bundle` document from a file supplied by
  application config; a MIME envelope is a document, so a file path is
  the right shape here even though the July grill rejected a config
  file for the `--group`/peer grammar. Submitting is gated on a
  successful `initialize()`, which makes re-bootstrap idempotency
  automatic — openraft refuses to initialize an already-initialized
  group, so a restart never re-submits and `vision.md#group-bootstrap-metadata-projections`'s
  "check topic-name uniqueness before submitting" stops being
  load-bearing. A group created with no bundle is legal: it simply has
  no recorded name or config. `api` does make one check — a part with
  `es-event-kind: group.created` must have `es-id` equal to the group
  being created — which catches a bootstrap file copied between
  deployments without its id edited, an error that would otherwise
  write a permanently wrong claim into a fresh log and that no later
  gate detects.
- Q: Does `group.created` carry `id` in its body as well as `es-id`?
  — A: No — `es-id` alone. `vision.md#es-id-is-created-entity-id` already defines
  `es-id` on an `{entity}.created` event as the created entity's own
  id, so a body `id` field duplicates it and lets a bundle disagree
  with itself. It also matters for the check above: `api` reads
  headers because headers are codec-independent strings, while the
  body is opaque bytes whose encoding `api` deliberately does not
  know. With the id authoritative in the header only, the check is a
  string compare and needs no codec.
- Q: Five instance-wide knobs landed after the July grill
  (`--max-bundle-bytes`, `--max-bundle-parts`,
  `--governing-ttl-millis`, `--ttl-interval-secs`,
  `--ttl-chunk-events`). With N nodes in one process, are they
  instance-wide, per-group CLI syntax, or replicated config? — A:
  Instance-wide for four of the five; no per-group CLI syntax for any.
  A trace confirmed none of them can diverge replicas today:
  `SubmissionLimits` is Gate 1 only by design (`validate.rs SubmissionLimits`
  — "a limit consulted at apply time could make replicas disagree
  about whether an already-committed entry is acceptable"), apply time
  re-runs structural checks only (`demux.rs apply_bundle()`); TTL interval is
  local pacing; chunk size rides in the replicated body and is clamped
  at apply (`ttl.rs TtlChunkBody::decode() :126@840631dfed67`). Keeping the byte limit instance-wide also
  keeps `routes/mod.rs router()`'s invariant trivially true — a follower
  must never refuse an entry its leader already accepted, so the RAFT
  peer nest stays `DefaultBodyLimit::disable()`d, whereas a per-group
  byte limit would need per-group route layering.
- Q: Does governing TTL move onto replicated group config now, or
  later? — A: Now, in this issue. Today it is a per-node builder value
  stamped into the entry at ingest (`node.rs submit_bundle()`) and read back
  from the entry at apply (`demux.rs apply_bundle()`), so replicas never
  diverge — but the ceiling in force is whichever node was leader,
  which `node.rs with_governing_ttl()` already calls out as disappearing "once
  group configuration is itself replicated state". That state now
  exists in the design, so this issue builds the minimal
  **group-configuration projection**: apply `group.configured
  {key, value}` into a per-group key/value table and have the leader
  read the ceiling from it at stamp time. The stamp stays and Gate 2
  is untouched; only the ceiling's *source* moves. This is the first
  thing in the codebase to read configuration out of replicated state
  — every knob today is a constructor argument (`main.rs main()`). The
  leader's read may be stale, which is harmless: whatever it stamps is
  authoritative for that entry.
- Q: What happens to `--governing-ttl-millis` once the ceiling lives
  in config? — A: Dropped, no fallback. The ceiling comes only from
  replicated group config; unset still means unlimited. A TTL ceiling
  is a property of the group that every member should agree on, so a
  per-node flag was always the wrong shape. No new route is needed to
  set it: an operator puts it in the bootstrap bundle at creation, or
  submits a `group.configured` event through the ordinary write path
  afterwards. `cli.rs Cli::governing_ttl_millis`'s note that "every member of a group
  should be given the same value" goes away with the flag.
- Q: `TTL_TOPIC` is the fixed string `"es.ttl"` (`ttl.rs TTL_TOPIC`), the
  pattern `CONTEXT.md` warns against. Leave it, or thread a group id
  into `chunk_bundle`? — A: Thread it — TTL/eviction events publish
  into the group-topic, where control-plane events already live. The
  premise that made leaving it safe was that a chunk event is
  discarded before storage (`demux.rs apply_part()` short-circuits before
  `store_event`), but an eviction record is an audit trail of what was
  deleted and should be retained, and its own retention is itself
  configurable. Once retained, `"es.ttl"` becomes a stored value in
  the `topic` column of every group's event store, and the costs are
  asymmetric: threading the group id now is a small signature change
  wasted only if chunks are never retained, while retaining later
  under a fixed-string label means migrating stored rows. Retaining
  the chunk events, and the config key governing how long they live,
  is ADR 0005/TTL territory and belongs in its own issue — this issue
  only fixes the label so that decision stays cheap.
- Note: the Next steps line "No `event-sorcerer-sdk` changes required"
  is no longer true. Two SDK changes now fall out of the above:
  `chunk_bundle` gains a group id so chunks publish into the
  group-topic, and the governing TTL ceiling is read from replicated
  config at stamp time rather than from a `with_governing_ttl`
  builder value.
- Q: What replaces `--rafts`, and is a group id a uuid? — A: `--rafts`
  is removed outright, not kept as an alias for a default group;
  `--group` is required, n >= 1, and a bare `--group <group-id>` with
  no colon and no peer list is single-member mode. The group id stays
  a uuid, matching `--instance` and peer ids: it is permanent, appears
  in URLs, appears inside `group.created`, and *is the group-topic's
  name*, so it lands in the `topic` column of every control-plane
  event. A readable id would be welded into event history the first
  time a deployment is renamed; the human-readable name is
  `group.configured {key: "name"}` instead, which can change.
- Q: A peer's `base_url` must dial that peer's *group-specific* raft
  routes — how is it written in a `--group` entry? — A: The peer URL
  stays the peer's raft *base* mount and `api` appends `/{group-id}`
  at parse time, so
  `--group G1:A@http://a:9001/raft,B@http://b:9001/internal/raft/v1`
  yields membership entries `http://a:9001/raft/G1` and
  `http://b:9001/internal/raft/v1/G1`. The convention fixes only the
  suffix, so per-peer prefix freedom survives —
  `api/tests/cluster.rs three_node_convergence_and_leader_failover() :263-267@840631dfed67` runs three nodes at `/raft`,
  `/internal/raft/v1` and `/x` deliberately — and `network.rs` is
  untouched. Writing each peer URL out in full was the alternative and
  was rejected for repeating the group uuid once per peer. The escape
  hatch for a peer that does not follow the convention already exists:
  `add-learner` takes a verbatim `base_url` from the request body
  (`admin.rs add_learner()`), so the CLI convention is a bootstrap
  convenience, not a constraint on membership.
- Note (corrects an assumption in the 2026-07-22 entry): a peer's
  `base_url` is that peer's RAFT *mount point*, not the instance root.
  `network.rs send_rpc()` string-appends a bare `append`/`vote`/`snapshot`
  onto it, while the bootstrap poll at `lib.rs spawn_bootstrap()` uses
  `Url::set_path("/cluster/metrics")`, which replaces the path and
  reuses only scheme/host/port. Both call sites are consistent, but
  the one field does double duty as "raft RPC prefix" and "authority
  for admin calls" — worth knowing when per-group admin routes
  (`/cluster/{group}/metrics`) start being polled.
- Q: Should the flag be `--create-group` or keep "bootstrap"
  vocabulary? — A: `--bootstrap-group <group-id>[=<bundle-path>]`.
  "Bootstrap" is already the repo's word for this act — `vision.md#group-bootstrap-metadata-projections`
  says "Group bootstrap is an atomic event bundle", the function is
  `spawn_bootstrap`, and the thing the flag takes is literally the
  bootstrap bundle — while "leader" was the misleading part.
- Q: Given a wiped disk returns the same `--instance` uuid from config,
  does this issue fix identity too? — A: No. Tracked as
  `resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
  with the recommendation that instance id become generated,
  storage-persisted node-local state, and that peers then be declared
  by URL alone with their ids discovered from
  `/cluster/{group}/metrics`. That issue should be done *first*, since
  it deletes the peer-id half of the `--group` grammar this issue
  settles.
- Note: several line citations in this file were wrong on first write
  and were corrected in a follow-up pass. The underlying problem is
  tracked as
  `issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`
  — line numbers in prose rot the moment anyone edits the file they
  point into, and this grill shifted `vision.md` itself while citing
  it.

### 2026-10-02

- Decision (user, recorded during `single-turso-db-per-group`'s
  implementation; tracked here, not built): the SDK node constructor
  takes the group to join explicitly, roughly
  `new(group_id, node_id, own_url, peer_urls, storage)`. Creating a node
  tells it to join a group as `node_id`; today it is never told which
  group, or that group's peer URLs. The group may be operator-configured
  (the operator gives a `group_id`) or a single-member, federated
  replication target whose `group_id` the host generates (a video game,
  a remote clinic). The SDK must not know which: that is a
  deployment-environment concern, so `event-sorcerer-api` is
  responsible for knowing which group it asks the SDK to join, its id
  and its peer URLs. Today's single-group code has no group id;
  `node.rs` takes `(id, own base_url, Storage)` and the hosts name the
  file `{root}/group.db` until this issue lands. See SDK changes.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
