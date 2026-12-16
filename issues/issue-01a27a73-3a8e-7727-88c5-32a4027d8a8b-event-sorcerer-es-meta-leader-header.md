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

## Grill Log

### 2026-12-15

- Q: Header name and value format? — A: The `es-meta-` prefix is reserved (CONTEXT.md "`es-meta-` headers"), so a bare `es-meta` header is rejected. Use `es-meta-cluster: leader=<url>`, a `key=value` list that can grow. CONTEXT.md gets a note that the prefix also covers these response headers.
- Q: No leader known? — A: Always send `es-meta-cluster`; omit the `leader=` pair (empty value) when no leader or no leader address is known. Presence of the header means "server supports it".
- Q: Group-named routes, URL form, self-naming? — A: Group routes (`/events/v1/:group`, `/topics/v1/:group/...`, `/cluster/:group/...`, `/raft/{group}/...`) report that group's leader. Unknown (404) or refused (503) group: omit `leader`. URL is the member's stored advertised `base_url`, same source as the 307 `Location`. A leader names its own advertised `base_url`.
