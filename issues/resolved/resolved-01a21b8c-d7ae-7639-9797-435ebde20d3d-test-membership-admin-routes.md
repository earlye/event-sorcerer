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

A wiped node that restarted at the same URL used to answer RAFT
requests that peers still addressed to its old id, with a fresh vote.
PR #30 closed that: every RAFT request now names its target member id,
and a node refuses requests for any other id with 421
(`a_wiped_member_at_the_same_url_refuses_requests_for_its_old_id` in
`api/tests/cluster.rs`). Removing the old id before the restart is
still the recommended order, but it is no longer required for safety.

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

## Outcome

Tests added in `api/tests/cluster.rs`:

- `a_wiped_member_is_recovered_under_a_new_id_through_the_admin_routes`
  runs the whole ADR 0007 recovery over HTTP and checks that the new
  member serves every event and counts toward the quorum.
- `change_membership_refuses_an_id_that_is_not_a_learner_and_an_empty_set`
- `membership_routes_at_a_follower_fail_and_name_the_leader`
- `add_learner_accepts_a_learner_that_cannot_be_reached`
- `change_membership_can_remove_the_leader_itself`

**Delta form: yes, tracked separately** in
`issues/resolved/resolved-01a220de-1fb1-736e-ac4d-84d1932bb61a-change-membership-delta-form.md`.
The absolute set works for a script; the test reads it in a few lines.
It is unsafe by hand: a set that leaves out a live voter by mistake
removes it, and a change between the read and the post is silently
undone. openraft already accepts `RemoveVoters` and `AddVoterIds`, so
a delta form is cheap.

What the error paths do today, recorded by the tests and not changed:

- Every refusal from openraft is a 500, including client errors: an id
  that is not a learner, an empty set, and a request sent to a
  follower. Only a `base_url` on `add-learner` that is not http(s), or
  that carries a query or fragment, gets a 400 from the handler.
  axum's `Json` extractor refuses a body that it cannot parse (400) or
  deserialize (422) before the handler body runs. `init` already maps
  its client errors (an invalid `base_url`, and a member set that
  leaves out this node) to 400. Tracked in
  `issues/resolved/resolved-01a220e2-b3a6-7ce7-8b22-c7eab1d871a1-admin-client-errors-as-500.md`.
- `add-learner` answers 200 at once for a URL where nothing listens,
  and for a URL whose node has a different id. It records the learner
  either way, and `change-membership` will then promote it to a voter
  that never answers. The handler asks openraft to block until the
  learner is up to date, but openraft counts a learner as up to date
  within `replication_lag_threshold` entries (5000 by default), so on
  a short log the call returns whether or not anything has been
  replicated.
  Tracked in
  `issue-01a220e2-b397-7f38-a94e-5d92d289aeb0-add-learner-accepts-unchecked-learner.md`.
- `change-membership` accepts a set without the leader. The leader
  steps down and is removed from the membership entirely: it reports
  `ServerState::Learner`, but it is not a learner member. The rest
  elect a new leader.

Test harness fix: `TestNode::kill` aborted the server task, but
`axum::serve` runs each accepted connection in its own task, so peers'
pooled connections kept reaching the killed node's router. A node
restarted on the same port never received replication. `kill` now also
starts a graceful shutdown, which closes idle connections at once and
the rest as soon as their current request finishes.
