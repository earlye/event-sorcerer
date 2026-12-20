# Add a clock skew nemesis to the Jepsen test

## Context

Status: resolved for the safety, leader-election and ordering claims. The nemesis skews each node's wall clock per process with libfaketime, because `clock_settime` would skew all node containers at once (they share the host kernel clock). The TTL expiry and ISO-8601 duration claims below are not checked, because the workload sets no TTLs or durations. They need a workload change and remain open.

Originally blocked on the first Jepsen version (issue `54b3bf0f98a7`, `resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`).

Add a nemesis that skews and jumps node clocks (forward, backward, and
gradual drift) while the normal workload and the other faults run.

Why it matters: Raft safety must not depend on wall clocks. Only liveness
should, through election timeouts. The log order is the only order key
(ADR "event positions are not links"), so timestamps must never decide
ordering. Expiry in the design is log-driven (ADR "log-driven TTL
eviction", plus the two ADRs on TTL expiry tombstoning a projection row
and an event), so skew on one node should not cause that node to expire
data early or late relative to the others.

Claims to check under skew:

- No safety violation: no acknowledged write is lost, and each topic keeps
  the same order on every node.
- Election timeouts: the cluster still elects a leader after skew stops,
  and does not flap into repeated elections or hold two leaders in
  different terms with overlapping effects.
- TTL / es-ttl expiry: every node applies the same expiries at the same
  log positions. A skewed node must not tombstone a row or event that the
  others keep, and replicas must converge.
- Timestamps are not an order key: reorder-by-timestamp must not appear in
  event order, consumer positions, or ack handling (ADR "consumer
  positions are derived from acks in apply").
- ISO-8601 durations (ADR "durations are ISO-8601 and never is null")
  are interpreted identically on every node.

Open question: how to skew clocks inside the docker compose nodes (libfaketime
or a privileged container with `date` / `clock_settime`).
