# `es-read-mode` covers subscriptions, and a silent one keeps confirming

All four read modes (`local`, `near-linear-redirect`,
`linear-redirect`, `linear-catchup`) apply to HTTP topic reads and to
WebSocket subscriptions. A WebSocket redirect is a response document
with a `Location:` header, which the client follows by opening a new
connection. A subscription in any mode but `local` also repeats the leader check
whenever its topic has been silent for `es-read-idle-check` (default
`PT30S`, `PT1S` to `PT120S`), so that a stream served by a cut-off
member does not stall without anyone noticing.

A subscription in any mode but `local` is also sent `es-meta-op: subscribed` as soon as it
opens. A client that follows a redirect gives up on a member that does not answer in time, and
a subscription may have nothing else to deliver for a long time, such as one whose query matches
little of a long history.

Settled while grilling
`issues/resolved/resolved-01a2848c-ea1c-768e-87f7-c3c0c81c4afc-es-read-mode-header.md`
(2026-12-23).

Every mode but `local` promises linearizability for writes through
consensus only. A follower can lack a bypassed row in any mode (ADR 0030 decision 5).

## Considered Options

- **HTTP reads only.** WebSocket has no redirect for a message on an
  open connection. This was rejected because the documents on the
  socket already have HTTP-style headers, so `Location:` works, at the
  price that clients have to follow it.
- **The mode applies only to the initial catch-up of a subscription.**
  It costs no ongoing quorum traffic, but a subscriber on a
  partitioned leader would see a quiet topic and could not tell that
  apart from a stalled one.
