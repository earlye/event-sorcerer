# Test `/cluster/add-learner` and `/cluster/change-membership`

## Context

Found while planning
`issues/resolved/resolved-01a0c184-a00c-7062-93db-8def39fee6aa-retire-instance-flag.md`
on 2026-11-26.

Since `--instance` was retired, a node whose storage is wiped comes
back with a freshly minted identity. ADR 0007 forbids recovering it in
place under the old one
(`docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery`).
The prescribed recovery is an operator running
`/cluster/change-membership` to drop the dead id, then
`/cluster/add-learner` for the new one, then `change-membership` again
to promote it.

The node does not reopen its storage under the old id, but nothing
stops its peers from treating it as the old member. They still list the
old id at the node's URL, and openraft 0.9's Vote and AppendEntries
requests do not name their recipient
(`openraft@0.9.24:src/raft/message/vote.rs:13-16`,
`openraft@0.9.24:src/raft/message/append_entries.rs:14-27`). A wiped node that restarts at the
same URL therefore answers requests meant for the old id, with a fresh
vote, which is the lost-disk hazard that ADR 0007 rejects. Until that
is closed (for example, by checking a target id on RAFT requests), the
recovery must remove the old id **before** the wiped node restarts.
The recovery test should show this hazard.

Neither route has a test anywhere (`api/src/routes/admin.rs`; no
coverage in `api/tests/cluster.rs`). The recovery path that
`retire-instance-flag` makes routine is therefore untested end to end.

`change-membership` also takes an absolute member set
(`BTreeSet<Uuid>`), not a remove-delta, so an operator has to read the
current set from `/cluster/metrics` and post it back minus the dead id.
A test of the full recovery will show whether that is workable or
whether the route wants a delta form.

## Scope

- Cluster test: three-member cluster; stop one member and wipe its
  storage; remove its old id with `change-membership`; restart it with
  a new id; recover it with `add-learner` → `change-membership`; assert
  that it catches up and serves reads.
- Cluster test that shows the hazard above: a wiped member restarted
  at the same URL before its old id is removed answers votes for that
  id.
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
