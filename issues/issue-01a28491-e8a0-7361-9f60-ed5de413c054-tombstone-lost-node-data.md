# Tombstone a lost node's data directory instead of deleting it

## Context

Proposed by the user during the grill of `jepsen-membership-changes`
(`3c7d0e1a5b22`).

Today (ADR 0007, `docs/adr/0007-group-creation-requires-peer-agreement.md`) an
operator recovers a node with lost or corrupt data by wiping its data
directory. On restart, the server finds empty storage and mints a new node id,
and it refuses to serve a group that the other members already run. The
operator then removes the old id with `remove-voters`, and adds the node back
as a learner under its new id.

Proposed change:

- Name the data directory by node id.
- When an operator takes a node out of service after data loss, write a
  tombstone sentinel file (for example `.es-tombstoned-nodeid`) in that
  directory instead of deleting the directory.
- The server refuses to start on a tombstoned directory.

Why: the operator is probably already dealing with downtime, so the server
should not delete their data. It also should not let them start on data that
is effectively corrupted, which would make things worse.

This would change ADR 0007 and the startup path.

Not yet verified: how the storage path is chosen today, and whether the node
id is already part of it.

## Relevant files

- `api/src/lib.rs:55-65@17cf0e4` — mints and records the node id from storage.
- `docs/adr/0007-group-creation-requires-peer-agreement.md` — the wipe and
  rejoin procedure this would change.
- `dev-cluster/tmprocs.yml:9-47@17cf0e4` — the documented operator procedure.

## Next steps

- Once this lands, add a Jepsen scenario that checks a tombstoned node
  refuses to start. Related issue: `jepsen-membership-changes`
  (`3c7d0e1a5b22`), which uses the existing wipe procedure until then.
