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

## Next steps

Not yet scoped in implementation detail, but the shape is settled (see
Grill Log): API-layer config parsing (`group-id -> Vec<node-url>`),
one `EventSorcererNode` instantiated per group, one `raft_router`
mounted per group at its own prefix, admin/events/projections routes
dispatched by `{group}` path segment. No `event-sorcerer-sdk` changes
required.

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
