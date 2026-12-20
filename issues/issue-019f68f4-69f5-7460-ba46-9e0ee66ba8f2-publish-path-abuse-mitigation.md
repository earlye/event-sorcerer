# Publish-path abuse mitigation (deferred)

## Context

Surfaced while grilling `issue-019f6760-...-events-api.md`'s
idempotency design. Because `raft_events` must accept writes
unconditionally (RAFT's own safety model requires log storage to be a
dumb, unconditional append target — see that issue's Grill Log),
duplicate detection only happens downstream, in `apply()`, once an
entry has already paid the full cost of a RAFT commit (quorum
replication, disk write). That means replaying the same event `id` in
a tight loop is a way to burn RAFT commit capacity, not just a
theoretical concern — dedup provides no relief against a flood, since
the cost is paid before dedup ever runs.

Two deferred mitigations were discussed, deliberately **not** built as
part of `events-api` itself — this issue is a placeholder to track
them, not a spec:

1. **Rate limiting / quota, scoped per authenticated identity.** The
   natural, conventional defense — `vision.md`'s Authentication and
   authorization model already means every publish carries a verified
   identity, so a quota (publishes/sec per identity, or per
   identity+topic) has somewhere to hang. Explicitly **not
   universal** — some legitimate workloads (e.g. high-frequency
   trading) need throughput a fixed rate ceiling would wrongly block,
   so this can't be the *only* answer, and probably needs to be a
   per-topic or per-identity-class configurable, not a global default.
2. **Anomaly-detection-driven revocation, as an ordinary event-sourced
   pattern, not a bolted-on security feature.** An anomaly detector is
   just another `client-sdk` subscriber — no new core mechanism —
   watching the event stream for a suspicious pattern (repeated `id`,
   abnormal per-actor frequency, whatever heuristic) and, on
   detection, publishing an ordinary actor-lifecycle event (e.g.
   `actor.suspended {actor_id}`). Since actors are entities created by
   events and their metadata (including RBAC) is already an Atomic-tier
   projection consulted by every authz check, "banning" an actor is
   just one more field on a lookup authz already performs — no
   separate ban-list mechanism. Requires the anomaly detector itself
   to hold elevated/admin-scoped publish rights to emit
   `actor.suspended` events, tying to `minimal-admin-scoped-authz`.

Also flagged, narrower in scope, not yet decided whether it belongs
here or stays a detail of `events-api` itself: a best-effort,
**in-memory** "ids currently in flight" set on the leader, checked
before proposing to RAFT, to short-circuit a same-`id` burst arriving
faster than one commit round-trip. Not durable, not authoritative —
`apply()`'s dedup still catches anything it misses — cheap to add,
low risk if it misses. Unresolved: is this in scope for `events-api`
now, or deferred alongside the two mitigations above?

## Carried in from grilling `resolved-019f8c19-...-event-bundle-mechanism.md` (2026-09-11)

**Quota dimensions should gain "novel topic names per identity per
interval."** If publishing to an unknown topic auto-creates it (open in
`global-per-group-event-store`), the topic *name space* becomes an
abuse surface in the same way event ids already are — and with the same
cost profile this issue already documents, since the RAFT commit is
paid before any downstream check runs. No new mechanism needed: it is
one more dimension on the per-identity quota already sketched here, and
the anomaly-detector/`actor.suspended` path covers it unchanged.

**Also reaffirmed here, from the other direction:** the bundle grill
rejected having followers inspect entries at append time (a follower
halting before acking would stop a bad entry committing at all)
specifically because this issue's premise — RAFT requires log storage
to be a dumb, unconditional append target — must hold.

## Relevant files

- `issues/issue-019f6760-...-events-api.md` — where this was
  discovered; owns the idempotency/dedup mechanism this issue's
  concerns sit downstream of.
- `issues/issue-019f6762-...-minimal-admin-scoped-authz.md` — where
  the anomaly-detector's elevated publish rights would need to be
  scoped.
- `vision.md` (Authentication and authorization section) — identity
  model any quota or revocation mechanism would build on.

## Next steps

Not yet scoped — deliberately deferred. Do not block `events-api`'s
implementation on this.
