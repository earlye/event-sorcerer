# Raft timeouts as replicated group configuration

**Deferred until:** 2026-12-15. Not planned before mid-December 2026.

## Context

Split out of
`issue-01a21b92-7476-7287-9f18-a4993c261f53-operator-set-raft-timeouts.md`
during its grill on 2026-11-29.

That issue adds per-node startup flags for `heartbeat_interval`,
`election_timeout_min` and `election_timeout_max`, and documents that every
member should be started with the same values (the same pattern as
`--governing-ttl-millis`). The user wants these settings to be cluster-wide
instead: setting them writes a `group.configured {key, value}` event on the
group-topic, and once it is applied every member adopts the new values. The
flags then become the values that a node uses before it has read the
group-topic.

## Dependencies

- The group-topic and the group-configuration projection, which are designed
  (`CONTEXT.md`, `vision.md`, ADR 0006) but not built. Building them is
  tracked in `issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`.

## What makes this hard (found on 2026-11-29)

- openraft 0.9.24 cannot change these timeouts on a running `Raft`.
  `RuntimeConfigHandle` only switches ticks, heartbeats and elections on or
  off. `Config` is an immutable `Arc` fixed at `Raft::new`, and the tick
  period, the randomized election timeout and the leader lease are copied
  once at construction.
- The only way to adopt new values is `Raft::shutdown()` and then `Raft::new`
  over reopened storage. `EventSorcererNode` holds `raft` as a plain field
  and `new` consumes the `Storage`, so the node would need to keep the
  storage and swap the `Raft` behind interior mutability (`ArcSwap`,
  `RwLock`), updating every `node.raft` use in `node.rs` and `routes.rs`.
- The restart must not run from the apply path: the apply worker belongs to
  the core that `shutdown()` joins.
- If every member restarts as soon as it applies the event, the group is
  left without a leader for a while and may hold several elections. The
  restarts need to be staggered, or followers restarted before the leader.
- `--max-bundle-bytes`'s default follows `heartbeat_interval`. The
  `POST /events/v1/{group}` body limit (`events::body_limit`) is a
  `DefaultBodyLimit` fixed when the router is built, the `/ws/v1` message
  limit is set once in `ws.rs`, and `SubmissionLimits` (Gate 1) is set once
  by `with_limits`, so all three need to become changeable at runtime.
- A value that breaks openraft's ordering check
  (`heartbeat < election_min < election_max`) must be refused when it is
  written (a 400), so that a bad value never reaches the log. A member that
  refuses to apply a committed entry would stall.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — `Config` construction, `raft` field.
- `event-sorcerer-sdk/src/routes.rs` — peer RPC routes that call `node.raft`.
- `api/src/routes/events.rs` — the `POST /events/v1/{group}` body limit
  (`body_limit`).
- `api/src/routes/ws.rs` — the `/ws/v1` message limit, set from the same
  value.
- `api/src/cli.rs` — the startup flags.

## Grill Log

### 2026-12-25

- Q: Should a member adopt a new value when it applies the event, or at its next restart? — A: At its next restart. See ADR 0036.
- Q: One configuration key for the three timeouts, or three? — A: One key, `raft-timeouts`, whose value is `{"heartbeat-interval":"PT0.1S","election-timeout-min":"PT0.3S","election-timeout-max":"PT0.6S"}` (all three required), or `null` to go back to each node's startup flags.
- Q: Should the default bundle size limit follow each group's configured heartbeat? — A: Yes. Each node computes its own default from the heartbeat it is using, the transport takes the largest, and each node's Gate 1 enforces its own. An explicit `--max-bundle-bytes` still applies to every group; replacing that flag with per-group configuration is tracked in `issue-01a2c44f-4671-74a1-8a10-9882c405d89a-per-group-max-bundle-bytes.md`.
- Also agreed: each node logs at startup which timeouts it uses and where they came from, and warns when it applies a `raft-timeouts` value that differs from what it is running.
