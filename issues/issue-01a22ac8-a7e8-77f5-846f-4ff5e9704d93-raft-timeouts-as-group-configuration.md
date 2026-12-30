# Raft timeouts as replicated group configuration

## Context

Split out of
`issue-01a21b92-7476-7287-9f18-a4993c261f53-operator-set-raft-timeouts.md`
during its grill on 2026-11-29.

That issue added per-process startup flags for `heartbeat_interval`,
`election_timeout_min` and `election_timeout_max`, which every member has to be
started with. The user wants to set these once for a whole group instead, with a
`group.configured {key, value}` event on the group-topic. The group-topic and the
group-configuration projection that this depends on are now built
(`event-sorcerer-sdk/src/group_config.rs`).

## Design

- **Key.** One group configuration key, `raft-timeouts`. Its value is either
  `null` (use each node's startup flags) or a JSON object with all three of
  `heartbeat-interval`, `election-timeout-min` and `election-timeout-max` as
  ISO 8601 durations, for example
  `{"heartbeat-interval":"PT0.1S","election-timeout-min":"PT0.3S","election-timeout-max":"PT0.6S"}`.
- **Validation.** A value that cannot be parsed, or that breaks
  `0 < heartbeat < election_min < election_max` (in whole milliseconds, which is
  what openraft counts), is rejected like any other bad `group.configured` value,
  so it never changes the projection.
- **Adoption at restart (ADR 0036).** A node reads `raft-timeouts` from its own
  group-configuration projection before `Raft::new`. A configured value wins over
  the flags. The running `Raft` is never swapped.
- **Bundle size limit.** When `--max-bundle-bytes` is not given, each group's
  default follows the heartbeat that its node is actually using. The HTTP and
  WebSocket layers take the largest of these, and each node's Gate 1 enforces its
  own. An explicit `--max-bundle-bytes` applies to every group.
- **Logging.** Each node logs at startup which timeouts it uses and whether they
  came from the group configuration or from its flags. A node warns when it
  applies a `raft-timeouts` value that differs from what it is running.

## Out of scope

- Replacing `--max-bundle-bytes` with per-group configuration:
  `issue-01a2c44f-4671-74a1-8a10-9882c405d89a-per-group-max-bundle-bytes.md`.

## Relevant files

- `event-sorcerer-sdk/src/group_config.rs` — keys and `check_value`.
- `event-sorcerer-sdk/src/node.rs` — `Config` construction, `RaftTimeouts`.
- `api/src/main.rs` — node construction and the router's size limit.
- `api/src/cli.rs` — the flags and `max_bundle_bytes`.

## Grill Log

### 2026-12-25

- Q: Should a member adopt a new value when it applies the event, or at its next restart? — A: At its next restart. See ADR 0036.
- Q: One configuration key for the three timeouts, or three? — A: One key, `raft-timeouts`, whose value holds all three timeouts, or `null`.

### 2026-12-29

- Q: Should the default bundle size limit follow each group's configured heartbeat? — A: Yes. Replacing `--max-bundle-bytes` with per-group configuration is tracked separately.
- Also agreed: the startup log line and the restart-needed warning described under Design.
