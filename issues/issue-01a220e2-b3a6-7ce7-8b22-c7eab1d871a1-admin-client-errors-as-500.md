# Admin routes report client errors as 500

## Context

Split out of
`issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.

`respond` in `api/src/routes/mod.rs` maps every failed operation to
500. On `/cluster/add-learner`, `/cluster/remove-voters` and
`/cluster/promote-learners`, that includes refusals caused by the
request, not by the server:

- `promote-learners` with an id that is neither a learner nor a voter;
- `remove-voters` that would remove every voter;
- a request sent to a follower, which cannot change the membership and
  names the leader in its error text.

An empty array on `remove-voters` or `promote-learners` already
returns 400.

A monitor or load balancer reads these as server failures, and a
client cannot tell "fix your request" or "ask the leader" apart from
"the server broke" without parsing the text.

`/cluster/init` already maps its client errors (an invalid `base_url`,
and a member set that leaves out this node) to 400, and
`add-learner` returns 400 for a `base_url` that is not http(s) or
that carries a query or fragment, so the pattern exists.

The tests `voter_routes_refuse_a_stranger_every_voter_and_an_empty_array`
and `membership_routes_at_a_follower_fail_and_name_the_leader` in
`api/tests/cluster.rs` record the current 500s.

## Scope

- Map openraft's client-caused errors on the membership routes to 4xx:
  for example 400 or 422 for an invalid member set, and 307 or 503
  with the leader's address for a request sent to a follower. Avoid
  421: the RAFT router already answers 421 when a request names a
  different member (`event-sorcerer-sdk/src/routes.rs`), and the RAFT
  client maps 421 to `Unreachable`.
- Decide whether `respond` should do this mapping for every route, or
  whether each handler maps its own errors as `init` does.
- Update the two tests above.

## Relevant files

- `api/src/routes/mod.rs` — `respond`.
- `api/src/routes/admin.rs` — `add_learner`, `remove_voters`,
  `promote_learners`, `init`.
- `api/tests/cluster.rs` — the two tests named above.
