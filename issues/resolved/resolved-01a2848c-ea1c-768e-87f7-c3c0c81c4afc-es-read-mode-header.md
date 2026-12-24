# Support an `es-read-mode` header to choose read consistency

## Context

Spun out of the grill on issue `7a0f4c5e9f66`
(`jepsen-read-linearizability-during-faults`). Today no read path checks
leadership, term, lease or read-index. Every read is answered from the
serving member's own applied state, so a deposed leader that does not know it
was deposed, or a follower that is behind, can return stale data. See
`docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`
(decision 6) and
`docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`.

## Design

### Modes

The request header `es-read-mode` takes one of:

- `local`: answer from the serving member's own applied state. May be stale.
  **This is the default when the header is absent.**
- `near-linear-redirect`: the member asks the leader for its read position
  (the leader confirms with a quorum that it is still leader). If the member
  has applied that far, it answers from local data. Otherwise it redirects to
  the leader.
- `linear-redirect`: a follower redirects to the leader at once. The leader
  does the leadership check before it answers.
- `linear-catchup`: the member asks the leader for its read position, waits
  until it has applied that far, then answers from local data.

Every mode but `local` promises linearizability for writes through
consensus only. All modes behave the same for every topic. A follower can lack
a bypassed row in any mode, and the documentation must say so.

### Where the header applies

- HTTP topic reads under `/topics/v1`, including entries, ranges, links and
  GraphQL queries on them.
- WebSocket subscriptions on `/ws/v1`, both event and projection
  subscriptions.

A redirect on HTTP follows the admin membership routes (307 with `Location`).
A redirect on WebSocket is a response document with a `Location:` header; the
client opens a new connection to the leader.

### Subscriptions after they start

A subscription in any mode but `local` repeats the leader check
when its topic has been silent for `es-read-idle-check`. If the check fails,
the member ends the subscription with an error, or redirects it, as its mode
says. Subscriptions in the same group share a check result, so that many idle
topics do not each contact the quorum.

### Durations

Both are ISO 8601 durations. A value outside the range is rejected with an
error.

| Header | Default | Minimum | Maximum |
|---|---|---|---|
| `es-read-idle-check` | `PT30S` | `PT1S` | `PT120S` |
| `es-read-catchup-timeout` | `PT5S` | `PT1S` | `PT120S` |

### Failure

No leader known, no quorum, or catch-up not finished within
`es-read-catchup-timeout`: an HTTP read gets a 503, and a subscription gets an
`error` document with `es-meta-code: unavailable` and ends. Both name the
leader in `es-meta-` headers if one is known. A request in any mode but `local` never falls
back to a local answer.

### Client SDK

`event-sorcerer-client-sdk` can set the read mode and both durations on a
subscription, and follows a `Location:` response by opening a new connection.
Jepsen and the admin UI send no header, so they keep getting `local`.

## Implementation notes

- openraft 0.9.24 `Raft::get_read_log_id` confirms leadership by quorum and
  returns the position to wait for; use it with `wait(Some(timeout))`.
  `ensure_linearizable` has no timeout on its apply wait.
- Both calls work on the leader only, so followers need a new peer route
  beside `/append` and `/vote`.
- A topic read takes the connection lock twice (projection type, then the
  read), so the index wait has to come before both.

## Out of scope

- A Jepsen linearizability check of the modes other than `local` (a later issue, per
  ADR 0030 decision 7).
- Removing `consensus: bypass` support, which the user has doubts about.

## Relevant files

- `api/src/routes/topics.rs:63@17cf0e4` — module doc says all reads are local and a follower can be behind.
- `api/src/routes/topics.rs:101@17cf0e4` — the HTTP read routes that would honor the header.
- `event-sorcerer-sdk/src/node.rs:864@17cf0e4` — SDK local read methods (`read_event`, `read_range`, `read_after`, `links_to`, and so on), each documented as "A local read".
- `event-sorcerer-sdk/src/node.rs:1029@17cf0e4` — `require_leader()`, the only leader check today (guards membership changes, not reads).
- `api/src/routes/events.rs:339@17cf0e4` — existing write redirect/unavailable behavior.

## Blocked by

None. Related: `7a0f4c5e9f66` (decides which reads promise what).

## Grill Log

### 2026-12-22

- Q: What does any mode but `local` promise for bypassed writes? — A: They cover writes through consensus only. All modes behave the same for every topic, and we document that a follower can lack a bypassed row (consistent with ADR 0030 decision 5). Rejected: redirecting to the leader for `bypass`/`optional` types, and rejecting reads of those types in any mode but `local`. The user also has doubts about supporting bypass at all.
- Q: Which read paths honor `es-read-mode`? — A: All four modes on both HTTP topic reads (including GraphQL queries) and WebSocket subscriptions. A WebSocket redirect is a response document with a `Location:` header, since the socket already carries HTTP-style MIME messages; the client opens a new connection to the leader. Rejected: HTTP only, and HTTP plus `linear-catchup` alone on subscribe.
- Q: What does a read mode promise for a subscription after it starts? — A: The member keeps confirming: when the topic has been silent for some duration, it runs the quorum check again and ends or redirects the subscription if the check fails. The duration may come from an `es-*` header. Rejected: the mode applying only to the initial catch-up.

### 2026-12-23

- Q: How is the idle check on a subscription configured? — A: An optional `es-read-idle-check` header (ISO 8601 duration) on subscriptions in any mode but `local`: default `PT30S`, minimum `PT1S`, maximum `PT120S`. `local` subscriptions never check. Subscriptions in the same group share a check result. Rejected: off unless requested, and server configuration only.
- Q: What happens when a read in any mode but `local` cannot be satisfied (no leader known, no quorum, catch-up too slow)? — A: Fail after a bounded wait: HTTP 503, or a WebSocket `error` document with `es-meta-code: unavailable` that ends the subscription; both name the leader in `es-meta-` headers if known. Never fall back to a local answer. The catch-up wait defaults to 5 seconds and a client can set it with a header, so that it can be matched to a long idle check interval.
- Q: How much client work is part of this fix? — A: The server and the Rust client SDK. Also accepted: absent `es-read-mode` means `local`; `es-read-catchup-timeout` defaults to `PT5S` with the same `PT1S`–`PT120S` range as the idle check; out-of-range values are rejected. Rejected: server only.
