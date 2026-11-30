# Raft timeouts are hardcoded; operators cannot set them

## Context

Split out of
`resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
during its grill on 2026-11-26.

`EventSorcererNode::new` in `event-sorcerer-sdk/src/node.rs` hardcodes
`heartbeat_interval: 100`, `election_timeout_min: 300` and
`election_timeout_max: 600`. These are twice openraft 0.9.24's defaults
(50 / 150 / 300).

In openraft 0.9.24, `heartbeat_interval` is also the time limit for each
`append_entries` call, and there is no separate setting for it. It
therefore sets the largest entry that can replicate. The
large-entry fix gave `--max-bundle-bytes` a default of 64 MiB: a quarter of
the 256 MiB largest bundle measured to replicate over loopback with the
100 ms heartbeat. An operator on a slower network, or one who wants larger
bundles, has no way to change the timeouts.

## Decided fix

1. **Three new flags in `api/src/cli.rs`**, with the values that were
   hardcoded before as defaults: `--heartbeat-interval-millis` (100),
   `--election-timeout-min-millis` (300) and `--election-timeout-max-millis`
   (600). Each refuses zero through its `value_parser`. Add their defaults to
   `defaults_are_inside_their_own_ranges`.
2. **The values reach the node through `NodeConfig`**, because `Raft::new`
   runs inside `EventSorcererNode::new`. Update the struct literals that
   build `NodeConfig` (`api/src/main.rs`, `api/tests/cluster.rs`,
   `api/tests/events_read.rs`, `event-sorcerer-sdk/src/routes.rs`).
3. **No ordering check of our own.** openraft's `Config::validate()` already
   runs in `EventSorcererNode::new` and refuses `election_min <= heartbeat`
   and `min >= max`. Let its error stop startup.
4. **`--max-bundle-bytes`'s default follows the heartbeat**:
   `64 MiB × heartbeat_interval_millis / 100`, so it is still 64 MiB at the
   default heartbeat. An explicit `--max-bundle-bytes` wins. Update the
   flag's doc comment and the `DEFAULT_MAX_BUNDLE_BYTES` comment to say so.
5. **Document that every member should be started with the same values**,
   as `--governing-ttl-millis` does. The timeouts are per node; the
   effective bundle limit is set by whichever member is leader.

## Out of scope

Making the timeouts cluster-wide, as `group.configured` events on the
group-topic, is split into
`issue-01a22ac8-a7e8-77f5-846f-4ff5e9704d93-raft-timeouts-as-group-configuration.md`.
openraft 0.9.24 cannot change these timeouts on a running `Raft`, and the
group-configuration projection does not exist yet.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — the hardcoded `Config` and `NodeConfig`.
- `api/src/cli.rs` — where operator flags live, including
  `--max-bundle-bytes` and `DEFAULT_MAX_BUNDLE_BYTES`.
- `api/src/main.rs` — passes flags to the node and router.

## Grill Log

### 2026-11-29

- Q: Which settings should be exposed? — A: All three (`heartbeat_interval`,
  `election_timeout_min`, `election_timeout_max`).
- Q: Should we check `heartbeat < election_min < election_max` and warn
  rather than fail? — A: No check of our own. openraft's `Config::validate()`
  already runs at startup; let its error stop startup.
- Q: Should `--max-bundle-bytes`'s default follow `heartbeat_interval`? —
  A: Yes, scaled linearly from 64 MiB at 100 ms; an explicit flag wins.
- Q: Do all members of a group need the same values? — A: They should be
  cluster-wide, set by a `group.configured` event on the group-topic. That
  needs restarting the `Raft` on every member and the group-configuration
  projection, so it is split into its own issue. Here, the flags are per
  node and documented as "use the same values on every member".
