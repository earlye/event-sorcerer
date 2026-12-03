# A chain purge is an Atomic-tier ongoing-purges table driven by a leader chunk loop

`events.evict_immediately { start_of_chain, events_caused_via_link }`
evicts one causal chain early: the root event and every event that
links to a chain member under the one named key, transitively. It is
for a leak scoped to one chain, where a topic-wide retention change
would remove too much
(`resolved-019f80ab-...-events-evict-immediately.md`).

A chain has no upper bound on its size, and everything that deletes
events runs on the single serial applier. One `apply()` that deleted a
whole chain would stall every publish behind it, which is the reason
TTL eviction is chunked (`docs/adr/0005-log-driven-ttl-eviction.md`).
So a purge needs several log entries, and something has to keep
proposing them until the chain is gone, across crashes and leader
changes.

The decision has four parts.

1. **The request records an ongoing purge in its own `apply()`.**
   Applying `events.evict_immediately` stores the request in the
   reserved topic `es.evict` like any event and, in the same `apply()`,
   inserts a row into the replicated table `es_evict_purges`, keyed by
   the request's position `(log_index, part)` and holding the request
   id, the root and the link key. This is the Atomic tier
   (`vision.md#placement-tiers`): no member can hold the request
   without the row. Checkpoints carry the table, since nothing else
   records it.
2. **Chunks delete newest first.** An `events.evict_chunk` entry runs
   one `WITH RECURSIVE` statement that walks the chain from the root
   under the one key and deletes the newest `max_events` stored members
   by `(log_index, part)`. An edge is recorded only when its target is
   already stored, so every member is newer than the member it links
   to, and whatever a chunk leaves behind is still reachable from the
   root. The root goes last. The statement is pinned by
   `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`.
3. **A leader loop proposes the chunks.** `PurgeManager`, built like
   `TtlManager`, reads the oldest row of `es_evict_purges` and proposes
   a chunk for it, one purge at a time in request order. It keeps no
   state of its own, so a new leader resumes from the replicated table.
   The chunk that leaves the chain empty removes the row.
4. **Progress and completion are events written by the chunk's
   `apply()`.** A chunk that deletes something stores
   `events.evict_progress { request, deleted }`. The chunk that leaves
   the chain empty then stores
   `events.evict_completed { request, deleted }`, with `deleted`
   summed over the progress events linked to the request. A chunk that
   finds the chain already empty writes only the completion. Both go in
   `es.evict` with a `logical` link to the request. Their ids and
   positions are functions of the chunk entry's own position, so every
   member writes the same bytes.

A request whose root is not stored is accepted and completes with
`deleted: 0`. A request that carries `es-links` is rejected, because a
link to the root would make the request a member of the chain it purges.
A request that names itself as `start_of_chain` is rejected too, since
the purge would delete the record that it reports against.

## Considered Options

- **One unbounded `DELETE` per request** — rejected. It stalls the
  serial applier for the length of the chain, the same stall that made
  TTL eviction chunked.
- **Copy the chain's member ids into a queue table first, then delete
  from the queue** — rejected. Copying the ids is the same unbounded
  write as deleting them, moved to a different table.
- **The caller re-publishes until nothing remains** — rejected. A
  caller that dies leaves a half-done purge with no record on the
  cluster.
- **Record the ongoing purge Durable-Relayed** (the leader appends the
  row as a later entry) — rejected. Between the request committing and
  the row being logged, a leader failover could lose the purge.
- **Walk the chain in Rust instead of `WITH RECURSIVE`** — not needed.
  This was the fallback if turso could not run the recursive statement;
  the conformance claim shows it can at `ff6103c3`.
- **Keep the running total in a column of the ongoing-purges row** —
  rejected. The progress events already hold it, and they outlive the
  row.
- **Have the leader loop publish progress as separate entries** —
  rejected. A leader crash between a chunk and its progress entry
  would lose the count.

## Consequences

- **The root, often the event holding the secret, is deleted last.**
  The delay is small next to the time it takes to detect a leak. If
  root-first ever matters, reads could filter against the ongoing
  purges without changing the request's shape.
- **Purge promptness is coupled to leader liveness**, as TTL eviction
  is: with no leader there are no chunks.
- **A purge cannot reach descendants of a root that is already gone.**
  When a root expires by TTL, the cascade removes its edges, so a purge
  must start from a root that is still stored.
- **"Evicted" does not mean physically erased.** Copies survive in the
  stored checkpoint, in RAFT log entries not yet compacted, and in free
  pages of the database file, and turso has no `secure_delete`.
  Rebuilding the checkpoint and compacting the log after
  `events.evict_completed` are follow-ups. Later note (ADR 0011):
  checkpoints are no longer stored, so that copy and that follow-up
  are gone; a follower's staging table holds copies only until it
  installs or discards the checkpoint it is receiving. Later note
  (2026-12): members that run chain purges now remove the log and
  staging copies; see Residual copies below.

- **The completed total counts only progress events whose link to the
  request still exists.** If the request expires from `es.evict` while
  its purge is still running, the cascade removes the edges from every
  progress event to it, earlier ones included, and later progress
  events land without one. The completed total then counts none of
  them. The purge itself still finishes, because `es_evict_purges` has
  no foreign key to the request.
- **Publishing `events.*` kinds is not gated.** Anyone who can publish
  can request a purge, or publish a fake progress event that a
  completion total would count. Gating the reserved kinds as a group is
  a follow-up; `events.ttl_chunk` has the same gap today.
  Later note (ADR 0009, 2026-11): `api` has an event-kind allow-list
  on its publish routes (`POST /client/write` at the time;
  `POST /events/v1/{group}` and `/ws/v1` publishes since 2026-12) that
  can refuse these kinds. Its default, `*`, allows every kind, so an operator must
  narrow it with `--allowed-event-kinds`.
- **The checkpoint format changed** from a bare list of events to
  events plus ongoing purges, and the group db gained a core table. A
  db created before this change has an incomplete set of core tables,
  and `turso_db::open` refuses it.

## Residual copies

Added 2026-12. The `DELETE` removes a chain from `es_events`, but
copies of it stayed on every member: in `es_raft_log`, until the
checkpoint policy compacted it (every 5000 entries by default, keeping
1000), and in checkpoint staging that a follower abandoned. Each member
now removes its own copies.

1. **The entry that completes a purge is the compaction target.** When
   a chunk stores `events.evict_completed`, the same `apply()` writes
   that entry's log index to the state-machine meta key
   `compact_through`, keeping the maximum. Every entry that carried an
   evicted event comes before it.
2. **Each member compacts its own log.** `PurgeManager::run`, which
   runs on every member, also takes one cleanup step per tick, on
   followers as well as the leader. Until the member's `purged` reaches
   `compact_through`, the step asks openraft for a checkpoint while
   none covers the target, and for `purge_log(compact_through)` once
   one does. openraft 0.9.24 drops a checkpoint request while a build
   runs, and a policy build can lower a purge that is still waiting
   (see the race below), so the step repeats until it is done. A manual
   purge ignores `max_in_snapshot_log_to_keep`; on the leader it waits
   only while a replication request reads those entries, and a follower
   that falls behind the purge gets a checkpoint instead. A member
   started with chain purges disabled runs no `PurgeManager`, so it
   takes no step, and its log keeps those entries until the checkpoint
   policy compacts them.
3. **A manual purge and a checkpoint build never overlap.** On a
   leader, a build that finishes while a manual purge waits for
   replication can lower the purge's target, which fails a
   `debug_assert` in openraft
   (`openraft@0.9.24:src/engine/handler/log_handler/mod.rs:66`).
   So the step does not ask for a checkpoint while a purge it asked for
   has not landed (`purged` below that purge's target), which matters
   when a second purge completes soon after the first; it asks for that
   purge again instead. Nor does it ask for a purge while a build may
   be running. openraft does not report a running build, so the step
   infers one: a build it asked for may run until openraft's checkpoint
   changes, and a policy build may run while the policy's condition
   holds (`committed` at least `every_entries` past the checkpoint).
   In that case the step asks for a checkpoint instead of the purge.
4. **Stale staging is discarded.** `Staged` records the `last_log_id`
   from the checkpoint's header document. The same step discards
   staging whose `last_log_id` is at or before the member's
   `last_applied`, since openraft would refuse to install it. Staging
   written by an older version has no `last_log_id` and is treated as
   stale. The step skips staging that a receive or install holds.
5. **Operators check each member, per purge.** `GET
   /cluster/{group}/eviction-cleanup` returns:

   - `purged_through`: the last log index this member has purged, or
     `null`;
   - `compact_through`: the log index of the latest purge completion
     that this member has applied, or `null`. A member that lags the
     leader reports an older value, and a member that caught up by
     installing a checkpoint may report none, because the checkpoint
     does not carry it. It is a record of what this member has seen,
     not a target to compare other members against;
   - `staged_checkpoint`: `{ id, last_log_id }` or `null`;
   - `staging_stale`: staging is present and its `last_log_id` is
     `null` or at or before `last_applied`, the rule that item 4 uses.
     The next cleanup step discards it;
   - `cleanup_enabled`: a `PurgeManager` loop is running on this
     member. It is `false` on a member started with chain purges
     disabled.

   Each purge has its own target: the log index of the entry that
   holds its `events.evict_completed` event. The read routes do not
   expose that index: a stored event carries no `es-positions` header,
   and only the publish response reports an index, which an internally
   proposed completion never gets. So the operator reads the leader's
   `compact_through` once the purge's `events.evict_completed` event
   appears in the `es.evict` topic. If a later purge has completed in
   the meantime, the value is that purge's index, which is higher and
   so still a safe target. For that target, every member must report
   `purged_through` at or past it, `staging_stale: false` and
   `cleanup_enabled: true`. A member with `cleanup_enabled: false`
   keeps the data until the checkpoint policy compacts its log. The
   endpoint does not judge whether a member is finished: a member
   that lags can only judge against the purges it has applied, which
   is why an earlier `done` field was removed. The endpoint is separate
   from `/cluster/{group}/metrics`, which returns openraft's
   `RaftMetrics` unchanged.

What this leaves:

- **A checkpoint send already in flight.** It reads the store through
  a view opened when the send began, so it can deliver events evicted
  after that. The window ends with that send. The follower deletes
  those rows again when it catches up past the purge, from the log or
  from a later checkpoint. Cancelling transfers was rejected.
- **Free pages in the database file**, tracked separately
  (`issues/issue-01a21b94-1d89-75e8-8413-c5e6794dab41-turso-secure-delete-nqaf.md`).
- **A narrow race with the checkpoint policy.** A policy build can
  start between the step's read of openraft's state and its purge, if
  enough entries commit in between. Its checkpoint is then at least
  `every_entries` past the purge target, so the policy's own purge
  lands at or past the target, unless `keep_entries` is larger than
  `every_entries`. In that case a debug build fails the `debug_assert`;
  a release build lowers the waiting purge, and the next step asks for
  it again.

**Cost, and why it is accepted.** A review raised a concern: every
completed purge makes every member take a checkpoint and delete its log
up to the purge, so frequent purges could make members keep rebuilding
and resending the whole event table. The assessment:

- **Chain purges are expected to be rare.** `events.evict_immediately`
  exists to remove data that must not be kept, such as leaked PII.
  Routine expiry goes through TTL eviction (ADR 0005), which never
  raises `compact_through`; only a completed chain purge does.
- **Taking a checkpoint is cheap.** A checkpoint is streamed from a
  read view of the live store (ADR 0011). Taking one reads only its
  metadata; the event table is read only when a checkpoint is sent to
  a follower.
- **Only a follower that lags the purge pays.** The purge stops at the
  entry that completed the chain purge and keeps every later entry. A
  follower that has already applied that entry keeps catching up from
  the log. A follower that has not gets a full checkpoint instead,
  which is intended: replaying those entries would resend the evicted
  data.

So each chain purge costs at most one full checkpoint transfer for each
follower that lags it at that moment. If chain purges ever become
routine, limit how often the step compacts, for example to once per
interval, rather than compacting after every purge.

Rejected: waking the step from `apply()` through a channel, which a
restart loses; deleting chain members from staging directly, since
staging has no chain columns; discarding staging whenever a purge
completes, which would throw away a transfer that can still resume;
and adding fields to `/metrics`.
