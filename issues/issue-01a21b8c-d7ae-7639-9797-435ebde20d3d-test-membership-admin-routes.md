# Test `/cluster/add-learner` and `/cluster/change-membership`

## Context

Surfaced while grilling
`issues/issue-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
on 2026-11-26.

Since `--instance` was retired, a node whose storage is wiped comes
back with a freshly minted identity. Its peers still list the old id as
a member and never contact the new one, so it stays uninitialized until
an operator changes the membership (ADR 0007 forbids recovering it in
place:
`docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery`).
The prescribed recovery is an operator running
`/cluster/change-membership` to drop the dead id, then
`/cluster/add-learner` for the new one, then `change-membership` again
to promote it.

Neither route has a test anywhere (`api/src/routes/admin.rs`; no
coverage in `api/tests/cluster.rs`). The recovery path that
`retire-instance-flag` makes routine is therefore untested end to end.

`change-membership` also takes an absolute member set
(`BTreeSet<Uuid>`), not a remove-delta, so an operator has to read the
current set from `/cluster/metrics` and post it back minus the dead id.
A test of the full recovery will show whether that is workable or
whether the route wants a delta form.

## Scope

- Cluster test: three-member cluster; wipe one member's storage and
  restart it with a new id; recover it with `change-membership` →
  `add-learner` → `change-membership`; assert that it catches up and
  serves reads.
- Unit/route tests for each handler's error paths (unknown id, a
  learner whose base URL is unreachable, a member set that excludes the
  leader).
- Decide whether `change-membership` should gain a remove-delta form.
  If the answer is yes, track that separately.

## Relevant files

- `api/src/routes/admin.rs` — `add_learner`, `change_membership`,
  `metrics` handlers.
- `api/tests/cluster.rs` — `spawn_node`, `spawn_node_as` (respawns on
  existing storage), `kill`.
