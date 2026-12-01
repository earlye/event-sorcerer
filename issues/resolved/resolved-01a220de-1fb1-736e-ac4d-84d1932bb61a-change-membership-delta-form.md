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

Decided in the grill (see the log below):

- Add `POST /cluster/remove-voters` and `POST /cluster/promote-learners`.
  Each takes a bare JSON array of ids. They pass
  `ChangeMembers::RemoveVoters` and `ChangeMembers::AddVoterIds` to
  `Raft::change_membership` with `retain=false`, as today.
- Retire `POST /cluster/change-membership` and the SDK's absolute-set
  `change_membership` in the same change.
- Both routes are idempotent. An id that is already in the target
  state (not a voter, for `remove-voters`; already a voter, for
  `promote-learners`) is a no-op, so a retry after a lost ack gets a
  200 rather than an error.
- On success, both routes respond with the resulting voter set, taken
  from the membership in openraft's `ClientWriteResponse`. That is how
  an operator sees a typo: after `remove-voters [typo]`, the member
  they meant to remove is still listed.
- An empty array is a 400.
- `promote-learners` with an id that is neither a learner nor a voter
  stays an error (openraft's `LearnerNotFound`). Removing every voter
  stays openraft's `EmptyMembership` error. Removing the leader is
  allowed. openraft errors keep today's 500 mapping; the
  admin-client-errors-as-500 issue owns status codes for those.
  (That issue landed on main before this branch merged. The new routes
  now use its mapping: `LearnerNotFound` and `EmptyMembership` are 400s,
  a follower redirects with a 307, a node that knows no leader answers
  with a 503, and a change still in progress stays a 500.)
- Move every test that posts to `change-membership` onto the delta
  routes. The recovery test must no longer read `/cluster/metrics` to
  build a set. Add tests for the idempotent retry of each route, the
  typo case (the response still lists the intended id), and the empty
  array.
- Rewrite the recovery runbook in `dev-cluster/tmprocs.yml` to use the
  new routes.

## Relevant files

- `api/src/routes/admin.rs` — `change_membership`.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::change_membership`.
- `api/tests/cluster.rs` — every test that posted to
  `change-membership`, including
  `a_wiped_member_is_recovered_under_a_new_id_through_the_admin_routes`
  and `change_membership_can_remove_the_leader_itself` (now
  `remove_voters_can_remove_the_leader_itself`).
- `dev-cluster/tmprocs.yml` — the recovery runbook.
- `CONTEXT.md` — Voting member / voter.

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
  No, allow it as today. openraft steps the leader down after the
  change commits, and the remaining voters elect a new one. Refusing
  would leave no way to remove a leader, since there is no route that
  moves leadership. With a delta, the leader's id has to be named on
  purpose, so the accidental removal that the absolute form allowed
  goes away.
- Q: What happens when an id doesn't fit the route (not a voter, already
  a voter, not a learner, empty array)? — A: First recommendation was a
  400 for all of them. The user pointed out that this breaks
  idempotency: a retry after a lost ack would get a 400 for a change
  that succeeded. For `remove-voters`, a removed voter (with
  `retain=false`) looks the same as a typo'd id, so the route can't
  tell them apart. Settled: both routes are idempotent no-ops for ids
  already in the target state, and they respond with the resulting
  voter set so that a typo is visible. Promoting an id that is neither
  a learner nor a voter stays an error, and an empty array is a 400.
