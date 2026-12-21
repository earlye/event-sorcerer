# Revisit how groups are started: a `--setup-group` command and a local config

## Context

Raised by the user while grilling `jepsen-membership-changes` (`3c7d0e1a5b22`),
Question 3.

Today a node is launched with per-group flags: `--group <gid>:<peer raft urls>`,
`--bootstrap-group <gid>=<bundle>`, `--storage-root`, and `--http-addr`. These
flags are static, so they go stale after membership changes:

- A restarted n1 must drop `--bootstrap-group`, or it refuses to serve a group
  that the other members already run.
- Peer lists no longer match the cluster once voters are added or removed.

The Jepsen test works around this with a per-node flags atom that its
membership nemesis updates before every restart.

Proposal from the user: something like `--setup-group`, which writes a local
config. The node is then launched with no group flags. It reads the config,
bootstraps if necessary, finds the leader, and so on.

Open design questions, not yet discussed:

- What the config file holds, and who updates it after membership changes.
- How it relates to ADR 0006 (group bootstrap is an operator-supplied bundle)
  and ADR 0007 (group creation requires peer agreement).
- How it interacts with `tombstone-lost-node-data`.

## Relevant files

- `flags` in `jepsen/src/event_sorcerer/jepsen/db.clj` — the flags the Jepsen
  harness builds for each node.
- `api/src/lib.rs` (`spawn_bootstrap`, around lines 271-370) — the startup path
  that applies `--bootstrap-group` and the peer-agreement rule.
- `docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`
- `docs/adr/0007-group-creation-requires-peer-agreement.md`

## Related

- `jepsen-membership-changes` (`3c7d0e1a5b22`) uses a per-node flags atom as a
  workaround until this lands.
- `tombstone-lost-node-data` (`01a28491-e8a0-7361-9f60-ed5de413c054`).
