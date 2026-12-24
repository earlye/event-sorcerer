# Support an `es-read-mode` header to choose read consistency

## Context

Spun out of the grill on issue `7a0f4c5e9f66`
(`jepsen-read-linearizability-during-faults`). Today no read path checks
leadership, term, lease or read-index. Every HTTP topic read answers from the
serving member's own applied state, so a deposed leader that does not know it
was deposed, or a follower that is behind, can return stale data.

Add a request header, `es-read-mode`, that lets a client choose how strong a
read it wants:

- `local`: today's behavior. Answer from the serving member's own applied
  state. May be stale.
- `near-linear-redirect`: the serving member asks the leader for its commit
  position (the leader confirms that it is still leader by contacting a
  quorum). If the member has already applied up to that position, it answers
  immediately from local data. Otherwise it redirects to the leader.
- `linear-redirect`: the member redirects to the leader immediately. The
  leader does the leadership check before it answers.
- `linear-catchup`: the follower asks the leader for its commit position,
  waits until it has applied everything up to that position, and then serves
  from its local data.

Open items:

- Check whether openraft provides a read-index or `ensure_linearizable` call
  that we can use for the leader's leadership check.
- Decide the default when the header is absent (presumably `local`, to keep
  today's behavior).
- Decide how the other read paths (WebSocket subscribe and tail, GraphQL
  query) honor the header, if at all.

A Jepsen read-linearizability check would later target the `linear-*` modes
(see issue `7a0f4c5e9f66`).

## Relevant files

- `api/src/routes/topics.rs:63@17cf0e4` — module doc says all reads are local and a follower can be behind.
- `api/src/routes/topics.rs:101@17cf0e4` — the HTTP read routes that would honor the header.
- `event-sorcerer-sdk/src/node.rs:864@17cf0e4` — SDK local read methods (`read_event`, `read_range`, `read_after`, `links_to`, and so on), each documented as "A local read".
- `event-sorcerer-sdk/src/node.rs:1029@17cf0e4` — `require_leader()`, the only leader check today (guards membership changes, not reads).
- `api/src/routes/events.rs:339@17cf0e4` — existing write redirect/unavailable behavior that the redirect modes could follow.

## Blocked by

None. Related: `7a0f4c5e9f66` (decides which reads promise what).

## Grill Log

### 2026-12-22

- Q: What do the `linear-*` modes promise for bypassed writes? — A: They cover writes through consensus only. All modes behave the same for every topic, and we document that a follower can lack a bypassed row (consistent with ADR 0030 decision 5). Rejected: redirecting to the leader for `bypass`/`optional` types, and rejecting `linear-*` reads of those types. The user also has doubts about supporting bypass at all.
- Q: Which read paths honor `es-read-mode`? — A: All four modes on both HTTP topic reads (including GraphQL queries) and WebSocket subscriptions. A WebSocket redirect is a response document with a `Location:` header, since the socket already carries HTTP-style MIME messages; the client opens a new connection to the leader. Rejected: HTTP only, and HTTP plus `linear-catchup` alone on subscribe.
- Q: What does a read mode promise for a subscription after it starts? — A: The member keeps confirming: when the topic has been silent for some duration, it runs the quorum check again and ends or redirects the subscription if the check fails. The duration may come from an `es-*` header. Rejected: the mode applying only to the initial catch-up.
- Q: How is the idle check on a subscription configured? — A: An optional `es-read-idle-check` header (ISO 8601 duration) on `linear-*` subscriptions: default `PT30S`, minimum `PT1S`, maximum `PT120S`. `local` subscriptions never check. Subscriptions in the same group share a check result. Rejected: off unless requested, and server configuration only.
- Q: What happens when a `linear-*` read cannot be satisfied (no leader known, no quorum, catch-up too slow)? — A: Fail after a bounded wait: HTTP 503, or a WebSocket `error` document with `es-meta-code: unavailable` that ends the subscription; both name the leader in `es-meta-` headers if known. Never fall back to a local answer. The catch-up wait defaults to 5 seconds and a client can set it with a header, so that it can be matched to a long idle check interval.
