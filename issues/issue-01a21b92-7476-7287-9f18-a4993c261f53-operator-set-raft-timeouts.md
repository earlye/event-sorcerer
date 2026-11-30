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
large-entry fix gives `--max-bundle-bytes` a default measured against
the current value. An operator on a slower network, or one who wants
larger bundles, has no way to change the timeouts.

Open questions:

- Which settings should be exposed: only `heartbeat_interval`, or the
  election timeouts too?
- Should `--max-bundle-bytes`'s default follow `heartbeat_interval` once
  it is configurable?
- Do all members of a group need the same values?

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — the hardcoded `Config`.
- `api/src/cli.rs` — where operator flags live, including
  `--max-bundle-bytes`.

## Grill Log

### 2026-11-29

- Q: Which settings should be exposed? — A: All three (`heartbeat_interval`,
  `election_timeout_min`, `election_timeout_max`), with a check that
  `heartbeat < election_min < election_max`. The user would rather log a
  warning than fail startup when the check fails (still open: openraft's own
  `Config::validate()` refuses the two ordering violations, so a warning alone
  is not enough).
- Q: Should `--max-bundle-bytes`'s default follow `heartbeat_interval`? — A: Yes.
- Q: Do all members of a group need the same values? — A: The settings should
  be cluster-wide: setting them writes an event on a cluster-wide topic, and
  once it is agreed every member adopts the new values (mechanics still open).
