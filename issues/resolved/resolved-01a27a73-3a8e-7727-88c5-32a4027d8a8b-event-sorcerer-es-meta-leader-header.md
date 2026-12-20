# Hand-off to event-sorcerer: report the leader's URL in an `es-meta` response header

This issue is for the event-sorcerer repository. It is tracked here, in
hydra's `issues/`, because hydra is the client that needs it. Move or copy it
to event-sorcerer's tracker.

## Context

hydra will reach event-sorcerer through a reverse proxy that it runs itself
(see `issue-01a27623-023b-7229-be44-4451a9609ab9-web-serving-crate-with-event-sorcerer-proxy.md`).
The proxy is configured with every node's URL (`HYDRA_EVENT_SORCERER_URLS`,
three nodes in the cluster recipe) but does not know which node is the leader.

Today a client can only learn the leader by failing:

- A write that reaches a follower gets HTTP 503 with a body of the form
  `not the leader; forward to: ...`. The body is free text, and only publish
  routes do this.
- The admin membership routes under `/cluster/:group/...` answer 307 with a
  `Location` header that points at the leader, and 503 when no leader address
  is known.
- Other routes, such as the `GET /topics/...` reads and `GET /ws/v1`, give no
  indication of who the leader is.

hydra's first version of the proxy works around this: it sends requests to
its current node, and on a 503 or a refused connection it tries the other
nodes. That costs one failed request for each leader change, and it forces
hydra to parse the 503 body.

## Request

Add a response header named `es-meta` to every response that a node sends.
It should tell a directly connected client the URL of the node that is the
leader of the Raft group that the request concerns, so that clients like
hydra can send writes to the leader directly.

The request covers every response: successes, 4xx, 503s, 307s, and the
HTTP 101 response that completes a WebSocket upgrade on `/ws/v1`.

## Open questions for event-sorcerer's maintainers

These were not decided when this was written. The hydra side only needs a
URL it can use, and will adapt to whatever format is chosen.

- Value format. A suggestion is `es-meta: leader=http://127.0.0.1:9001`,
  which leaves room to add more `key=value` pairs later (the name `es-meta`
  suggests more metadata may follow). A bare URL would also work.
- The URL's form. It must be reachable from a client. A node's advertised
  address, as used in the 307 `Location` header today, is the natural source.
- What the header says when no leader is known (an election is in progress).
  A suggestion is to omit the `leader` pair and leave the header present,
  rather than to send an empty URL.
- Groups. A node may host several Raft groups, each with its own leader.
  Routes that name a group (`/events/v1/:group`, `/topics/v1/:group/...`,
  `/cluster/:group/...`) have an obvious answer. Routes with no group, such
  as `GET /ws/v1`, need a rule. They might report the leader of the group the
  connection is bound to, or leave `leader` out.
- Whether a node that is itself the leader should name its own URL (a
  suggestion: yes, so that a client does not have to compare URLs).

## Not in scope

- Changing the 503 body or the 307 behavior. Both stay as they are, for
  existing clients.
- hydra's use of the header. That is a follow-up in hydra once the header
  exists.

## Decisions (from the grill, 2026-12-15; these supersede the Request and Open questions above)

Responses gain group metadata headers. Each is a scalar, like every other
`es-meta-*` header, so there is no `key=value` mini-grammar:

- `es-meta-group: <group uuid>`: the group that the response concerns. Same
  format and meaning as the existing `es-meta-group` that clients send on
  `subscribe` and `publish`.
- `es-meta-leader: <url>`: the origin of the advertised `base_url` of the
  group's leader, i.e. what the 307 `Location` resolves to; the `base_url`
  itself is the raft RPC base and carries `/raft/<group>`. A node that is the
  leader names its own origin. Omitted when no leader, or no address for the
  leader, is known (an election).
- `es-meta-voters: <url>, <url>, ...`: the origin of the advertised `base_url` of
  every **voting member** of the group, the leader included, so that the list is
  still present during an election. A client whose leader died tries the
  others. Learners are left out, because they cannot become leader. During a
  joint-consensus change, list the union of the voters of both configs
  (openraft `voter_ids()`). Voters whose address is not known are skipped.

`es-meta-` stays reserved (CONTEXT.md). Add a note there that the prefix also
covers these response headers. The rejected name `es-meta` (no trailing
hyphen) looks like the reserved prefix and invites confusion. The rejected
`es-meta-cluster: leader=<url>` format would have introduced a `key=value`
grammar inside a header, and `es-meta-group` is already a bare UUID.

Where they go:

- HTTP: every response of a route that names a group (`/events/v1/:group`,
  `/topics/v1/:group/...`, `/cluster/:group/...`, `/raft/{group}/...`),
  including successes, 4xx, 503s and 307s. Use one router-wide middleware
  (added after the `.nest()` loop in `routes::router`) so that responses that
  axum produces itself are covered. Unknown (404) or refused (503) group:
  send `es-meta-group` but not leader or voters, since there is no node to ask.
- `/ws/v1` is not group-specific: the 101 response carries none of these
  headers. On the WebSocket, add `es-meta-group`, `es-meta-leader` and
  `es-meta-voters` to the `published` message and to the `error` message that
  answers a publish. Delivered events do not carry them (high volume; the
  `es-meta-sub` already identifies them).
- Followers-only lists were rejected: they would be empty during an election.

Not in scope: the 503 body and 307 behavior stay as they are; hydra's use of
the headers is a follow-up in hydra.

Needs: a public helper in `event-sorcerer-sdk` that returns the leader's
`Node` (from `forward_to_leader`, node.rs, now private) and the voters'
`Node`s from `metrics()`. Tests in `api/tests/` (an HTTP test on a follower
and on a leader; a WebSocket `published` test). Update `CONTEXT.md`.

## Grill Log

### 2026-12-15

- Q: `/ws/v1`, and does per-message metadata change the format? — A: Yes. `es-meta-group` is already a bare UUID on messages, and every `es-meta-*` header is a scalar, so the metadata is flat headers: `es-meta-group`, `es-meta-leader`, `es-meta-voters` (replacing `es-meta-cluster`). Not on the 101 or on delivered events; on `published` and publish `error` messages.
- Q: Followers? — A: Wanted, so that a client can fail over when the leader dies. The list is every voting member (leader included, so it is non-empty during an election), as `es-meta-voters`; learners excluded.

- Q: Header name and value format? — A: The `es-meta-` prefix is reserved (CONTEXT.md "`es-meta-` headers"), so a bare `es-meta` header is rejected. Use `es-meta-cluster: leader=<url>`, a `key=value` list that can grow. CONTEXT.md gets a note that the prefix also covers these response headers.
- Q: No leader known? — A: Always send `es-meta-cluster`; omit the `leader=` pair (empty value) when no leader or no leader address is known. Presence of the header means "server supports it".
- Q: Group-named routes, URL form, self-naming? — A: Group routes (`/events/v1/:group`, `/topics/v1/:group/...`, `/cluster/:group/...`, `/raft/{group}/...`) report that group's leader. Unknown (404) or refused (503) group: omit `leader`. URL is the member's stored advertised `base_url`, same source as the 307 `Location`. A leader names its own advertised `base_url`.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
