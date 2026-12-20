# Creating a group requires every declared peer to agree it does not exist

A node creates a group only when two conditions both hold: every
declared peer is reachable, **and** none of them reports the group as
already initialized. The second is new. A node that finds itself with
empty local state for a group its peers are already running refuses to
serve that group — loudly, and only that group — rather than
initializing it or starting empty and catching up.

Today only the first condition is checked, and the local half of the
check is weaker than it looks. `bootstrap()` swallows
`InitializeError::NotAllowed` (`node.rs bootstrap() :1007-1010@840631dfed67`), which openraft
defines purely in terms of *this* node's persisted `vote` and
`last_log_id`; it says nothing about the group. `spawn_bootstrap`
polls each peer's `/cluster/metrics` until it returns success and
reads only the HTTP status (`api/src/lib.rs spawn_bootstrap()`, as it read when this ADR was written), discarding a body that
already contains `current_leader`, `membership_config` and `state`.
So a node whose storage has been wiped — a fresh volume, a container
with ephemeral disk, an operator clearing a directory — passes the
local check, finds its peers reachable, and calls `initialize()` on a
group that is already running. openraft's own docs name the outcome:
"More than one node performing `initialize()` with the same config is
safe, with different config will result in split brain condition"
(`openraft@0.9.24:src/raft/mod.rs:710`). Nothing covers this: no test in
`api/tests/cluster.rs` bootstraps twice or restarts a node against an
existing `storage_root`.

The information needed to close it is already on the wire. The
liveness poll becomes a poll for agreement, reading the body it
currently throws away.

## Considered Options

- **A minimum-peer-count (quorum) rule instead of all peers** —
  rejected as strictly weaker for this hazard. In the dangerous case
  every peer *is* reachable, because the group is healthy and running;
  a count is satisfied precisely when the fork is most likely.
  Requiring all declared peers is also today's behaviour, not a new
  restriction, and it already protects a partitioned node from
  creating a fork of a group it cannot see.

<a name="no-in-place-recovery"></a>
- **Let the wiped node start and catch up by replication** —
  rejected. It works mechanically, and it is what an operator expects
  from a stateless service, but it reintroduces the RAFT lost-disk
  unsafety: the node's persisted `vote` resets to `(term=0, node=0)`,
  so it can vote in a term it has already voted in and help elect a
  leader missing committed entries. Correctness here depends on
  storage being durable, and a node that lost its storage is a
  different node wearing the same identity.
- **Refuse the group and require operator action** — chosen. The
  remedy needs no new code: `remove-voters` to drop the old id,
  then `add-learner` and `promote-learners` with a fresh identity,
  which is the same path any new replica takes. (When this was
  decided, the route was `change-membership`, which `remove-voters`
  and `promote-learners` have since replaced.)

## Consequences

- **A deployment with ephemeral storage cannot auto-rejoin.** It needs
  an operator `remove-voters`, `add-learner` and `promote-learners`
  with a fresh identity after every wipe. This surfaces an existing
  problem rather than creating one — that deployment is already unsafe
  today, it just fails silently instead of refusing.
- **A single-member group keeps no protection.** It has nobody to ask
  and is its own majority, so a wipe re-initializes it. That is a
  known limit of single-member mode, not an oversight.
- **Refusal is per-group.** A node running several groups refuses only
  the one in conflict and keeps serving the rest, which follows from
  per-group bootstrap tasks already being independent `tokio::spawn`s.
- **The metrics poll becomes semantically load-bearing.** It is a
  liveness probe today and its response body is free to change; after
  this it is a group-existence query, and `/cluster/{group}/metrics`
  gains a consumer that reads its contents rather than its status
  code.
