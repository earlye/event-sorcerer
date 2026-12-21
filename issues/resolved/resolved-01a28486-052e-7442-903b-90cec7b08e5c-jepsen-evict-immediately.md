# Jepsen testing of events.evict_immediately (chain purge)

## Context

Spun out of `jepsen-checkpoint-catch-up` (`5e9f2a3c7d44`). That issue chose
to force compaction with checkpoint-policy CLI flags instead of purges, so
the purge path (ADR 0008) still has no Jepsen coverage.

A purge is requested by publishing an `events.evict_immediately` event. The
PurgeManager loop runs every `--evict-interval` (default 1 s). It compacts
the log through `clean_up_evicted_copies`, which calls
`raft.trigger().snapshot()` and `.purge_log()`.

Status: implemented, not yet run against a cluster. The scenario, the checker
and their unit tests are written (`--scenario chain-purge`; see
`jepsen/README.md`, "Chain-purge scenario"). The CI workflow only runs
`safety`, so this scenario runs on demand.

Unknown, resolved: whether a Jepsen client may publish that event kind.
`api/src/routes/event_kinds.rs` restricts which kinds can be published, and
`events.evict_chunk` is disallowed only if an allow-list excludes it. The
restriction is the optional allow-list, and its default is `*`, which accepts
every kind, including `events.evict_chunk`: the `api` binary installs no list unless
`--allowed-event-kinds` is narrower, and the Jepsen test passes no such flag.
So a client may publish `events.evict_immediately`, and no server change or
test-only path was needed. `events.evict_chunk` is proposed by the leader's
purge loop; the Jepsen client never publishes it.

## Things to check

- Purged data is gone on every member, including after a member catches up
  from a checkpoint or restarts.
- No acknowledged write that was not purged is lost.
- Residual copies (ADR 0008, "Residual copies") are cleaned up.
- Faults (kill, pause, partition) during a purge leave no divergence.

## Observability

`GET /cluster/:group/eviction-cleanup` reports `purged_through`,
`staged_checkpoint`, `staging_stale` and `cleanup_enabled`.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — `clean_up_evicted_copies`
- `api/src/main.rs` — PurgeManager loop
- `api/src/cli.rs` — `--evict-interval`
- `api/src/routes/event_kinds.rs` — restricts publishable event kinds
- `api/src/routes/admin.rs` — `eviction-cleanup` route
- `docs/adr/0008-chain-purge.md`

## Related

`jepsen-checkpoint-catch-up`, `jepsen-large-payloads`.
