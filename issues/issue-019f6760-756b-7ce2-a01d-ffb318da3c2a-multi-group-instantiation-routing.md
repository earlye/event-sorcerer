# Multi-group instantiation & routing

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's "Consistency
and replication" section describes `{group}`-scoped topics: an
instance declares `rafts=` (groups it's a voting member of) and can be
a voting member of several otherwise-unrelated groups at once
(ordinary multi-raft). Originally titled "Groups/topics data model,"
but grilling separated the "topics" half out entirely (see Grill Log)
— this issue is now scoped to just **group instantiation and
routing**, the API-layer composition problem.

## Relevant files

- `vision.md` (Consistency and replication section, ~line 451-480) —
  the group/`rafts=`/`remote=` model.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode` wraps exactly
  one `openraft::Raft` instance (one log, one state machine, one
  `storage_root`) — no group/topic concept, but nothing here needs to
  change for this issue's scope.
- `event-sorcerer-sdk/src/routes.rs` — `raft_router`'s own doc comment
  already anticipates this: *"a caller `.nest()`s wherever it likes...
  one call per group"* (also see `resolved-019f628c-...-sdk-mountable-raft-router.md`).
- `api/src/routes/admin.rs` — current cluster-wide (non-group-scoped)
  admin operations, to become per-group.
- `vision.md` (Consistency and replication section — "Group bootstrap
  is an atomic event bundle") and
  `issues/issue-019f6761-...-metrics-as-events-convention.md` — the
  `group.created`+`topic.created` bootstrap-bundle pattern, discovered
  while grilling that sibling issue; belongs conceptually to this
  issue's scope (group instantiation) even though it's recorded there.

## Blocked by

- `resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
  — group-bootstrap (see 2026-07-22 Grill Log entry) wants to submit a
  real `group.created`+`topic.created` atomic bundle once a group's
  RAFT cluster initializes; that requires a real Event type and the
  `atomic` bundle policy, neither of which exist yet. This issue is
  blocked on that mechanism landing before its bootstrap step can be
  implemented for real (see Grill Log for the placeholder-vs-defer
  options considered).

## Next steps

Implementation shape settled via the 2026-07-22 grill (see Grill Log
below):

- CLI/env config: `--group`/`EVENT_SORCERER_GROUPS`, both backed by
  one `Vec<GroupSpec>` clap field with `value_delimiter = ';'` between
  groups. One group entry: `<group-id>:<peer-id>@<url>,<peer-id>@<url>`
  — colon splits group-id from its peer list, comma separates peers,
  `@` separates peer id from URL (unchanged from today's `--rafts`/
  `PeerSpec` grammar). Add clap's `env` feature (not currently enabled)
  and an `EVENT_SORCERER_<NAME>` env fallback for every flag.
- `--instance` stays a single shared uuid — this node's RAFT NodeId in
  every group it joins, matching vision.md's `instance={uuidv7}`
  appearing once outside any group-specific config.
- `--storage-root` becomes a base dir; each group gets
  `{base}/group-{id}/` (already decided in the prior grill session —
  `EventSorcererNode::new` already takes a caller-supplied
  `storage_root`, zero new mechanism).
- `--http-addr` stays one shared value — one HTTP server, all groups'
  routes mounted on it.
- `bootstrap_leader` (today a single instance-wide bool) becomes
  `--bootstrap-leader-for`/`EVENT_SORCERER_BOOTSTRAP_LEADER_FOR`: a
  list of group-ids this node drives bootstrap for, kept as a separate
  flag rather than embedding a marker inside each `--group` entry, so
  the `--group` grammar stays uniform.
- Scope: this issue covers `admin.rs` + `raft_router` becoming
  per-group (mounting N of each, one per configured group) — routes
  become `/cluster/{group}/init`, `/cluster/{group}/add-learner`,
  `/cluster/{group}/change-membership`, `/cluster/{group}/metrics`.
  `client.rs`'s toy `/client/write`/`/client/read` harness is left
  single-group (or removed) — real per-group data-plane routes are
  `events-api`'s and `projections-api`'s scope, not rebuilt here.
- Each group's `raft_router` mounts at an auto-derived
  `/raft/{group-id}` (i.e. `DEFAULT_RAFT_PREFIX + "/" + group-id`) —
  no per-group prefix field in the `--group` grammar; peers already
  address each other by full `base_url` per `PeerSpec`, so a fixed
  convention on this node's own mount doesn't constrain a peer's own
  choice.
- `{group}` in the URL/config is the operator-chosen deploy-time id
  (an opaque uuid, like `--instance`/`--rafts` peer ids today) — see
  Grill Log and "Blocked by" above for why tying it to a real
  `group.created` event bundle is deferred to
  `resolved-019f8c19-...-event-bundle-mechanism.md` rather than done here.
- No `event-sorcerer-sdk` changes required (unchanged from the prior
  grill session).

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
- Q: Should this issue's scope include "topics"? — A: No. Topic
  tagging of events belongs to `events-api`; per-topic/per-projection
  storage layout and compaction became its own large design thread,
  spun out as `issue-019f67cd-...-per-group-storage-layout.md`; topic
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
