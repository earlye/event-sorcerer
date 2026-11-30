# Let `/cluster/change-membership` take ids to add or remove

## Context

Split out of
`issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.
The recovery test
`a_wiped_member_is_recovered_under_a_new_id_through_the_admin_routes`
in `api/tests/cluster.rs` shows the current form in use.

`/cluster/change-membership` takes the complete new voter set
(`BTreeSet<Uuid>`). The recovery that ADR 0007 prescribes for a wiped
member
(`docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery`)
changes the membership twice, and each time the operator must:

1. Find the leader. A follower refuses the route with a 500 whose text
   names the leader.
2. Read `/cluster/metrics` from the leader and dig the current voters
   out of `membership_config.membership.configs`. That field is a list
   of sets: one set when the membership is uniform, and two while a
   change is in its joint phase.
3. Post back that set minus the dead id (step one of the recovery) or
   plus the new id (step three).

The test does this in a few lines of `serde_json`, so it is workable
for a script. It is error-prone by hand, for two reasons:

- **Leaving an id out removes that member.** The route accepts any set whose ids are
  current voters or learners. A set that leaves out a live voter by
  mistake removes that voter, and a set that leaves out the leader is
  also accepted (`change_membership_can_remove_the_leader_itself`).
  The operator meant "remove X" and nothing checks that the rest of
  the set is unchanged.
- **Read, then write, with no check in between.** If the membership
  changes between the read and the post, the post silently undoes
  that change.

openraft 0.9.24 already accepts the delta forms
(`ChangeMembers::RemoveVoters` and `ChangeMembers::AddVoterIds` in
`openraft@0.9.24:src/change_members.rs`), and
`Raft::change_membership` takes `impl Into<ChangeMembers>`. The work is
in the route's request shape and in `EventSorcererNode::change_membership`,
not in RAFT.

## Scope

- Accept "remove these ids" and "add these learner ids as voters" on
  `/cluster/change-membership`, or on new routes, alongside the
  absolute set. The request shape is open: a tagged body such as
  `{"remove": [...]}` / `{"add": [...]}`, or separate routes.
- Keep the absolute form, or decide to retire it, and say which.
- Update the recovery test to use the delta form, so it no longer
  reads `/cluster/metrics` to build the set.

Open questions:

- Should removing the current leader through the delta form be
  refused, or allowed as it is today?
- Should removing an id that is not a voter be an error or a no-op?

## Relevant files

- `api/src/routes/admin.rs` — `change_membership`.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::change_membership`.
- `api/tests/cluster.rs` —
  `a_wiped_member_is_recovered_under_a_new_id_through_the_admin_routes`.

## Grill Log

### 2026-11-29

- Q: Request shape — tagged body on `change-membership`, or separate
  routes? — A: Separate routes, `POST /cluster/remove-voters` and
  `POST /cluster/promote-learners`, each taking a bare JSON array of
  ids. openraft computes the deltas inside the core against the
  current membership, which removes the read-then-write (TOCTOU) race
  of the absolute form; the user wants that race gone. "Voter" is
  recorded in `CONTEXT.md` as a synonym of Voting member.
- Q: Keep or retire the absolute form (`/cluster/change-membership`)?
  — A: Retire it, in this PR. It has no callers outside the tests, and
  it is the only form with the read-then-write race. Each of its 7 test
  call sites maps onto a delta route. A one-call swap of voters is
  replaced by `promote-learners` then `remove-voters`, which never
  lowers the voter count in between. Rewrite the recovery runbook in
  `dev-cluster/tmprocs.yml` to use the new routes.

### 2026-11-30

- Q: Should `remove-voters` refuse to remove the current leader? — A:
  No, allow it as today. openraft hands over leadership, and refusing
  would leave no way to remove a leader, since there is no route that
  moves leadership. With a delta, the leader's id has to be named on
  purpose, so the accidental removal that the absolute form allowed
  goes away.
