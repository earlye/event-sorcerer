# Remove the copies of evicted events that survive the DELETE

## Context

Follow-up from `resolved-019f80ab-...-events-evict-immediately.md`
(`resolved-019f80ab-...-events-evict-immediately.md#residual-copies`).
`events.evict_immediately` removes a causal chain from `es_events` with
an ordinary `DELETE`, and ends by storing `events.evict_completed`.
After that, the evicted events are gone from query results, but copies
of them still exist on every replica:

- **The snapshot blob.** `current_snapshot` in
  `es_raft_state_machine_meta` holds a JSON copy of every event that
  was stored when the snapshot was built. An evicted event stays in it
  until the next snapshot replaces it, and a lagging follower can still
  be sent that snapshot.
- **The RAFT log.** `es_raft_log` holds the original bundle that
  carried each event, until log compaction removes that entry.

Both are per-node, local actions rather than replicated state: each
replica rebuilds its own snapshot and compacts its own log. They
therefore cannot simply run inside the `events.evict_completed`
`apply()`, and they need their own design. Questions to settle:

- What triggers the rebuild and the compaction on each replica:
  observing `events.evict_completed` in `apply()` and then scheduling
  local work, or something else?
- Can each node compact its log as far as the evicted entries, given
  that openraft decides how much log to keep for followers that are
  behind?
- What happens to an old snapshot that is already being sent to a
  follower when the purge completes?
- How does an operator confirm that every replica has finished?

Free pages in the database file are a third copy. They are covered
separately by `issue-01a21b94-...-turso-secure-delete-nqaf.md`.

`issue-01a09fd3-...-file-backed-bundle-storage.md` discusses the same
plaintext window in the RAFT log, which it bounds by compaction rather
than by TTL, and proposes crypto-shredding (per-part keys held in the
event row) for the compact bundle shape. Any design here should be
checked against that direction, since crypto-shredding of the log
copy would make log compaction less urgent for eviction.

## Relevant files

- `issues/resolved/resolved-019f80ab-b8db-7821-91e9-bbeb5f196b1e-events-evict-immediately.md`
  — the purge design whose residual copies this cleans up.
- `issues/issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — RAFT log plaintext window and crypto-shredding.
- `event-sorcerer-sdk/src/storage/state_machine.rs`
  `META_CURRENT_SNAPSHOT`, `get_current_snapshot` — where the snapshot
  blob is kept.

## Grill Log

### 2026-12-01

- Q: The stored snapshot blob no longer exists (PR #39 streams checkpoints from a read transaction on the live store). What is the scope now? — A: (a) compact the RAFT log past the evicted entries on every node; (b) clear stale follower checkpoint staging (`es_checkpoint_staging`) that holds evicted events; (c) fix the stale "stored checkpoint" text in `CONTEXT.md:247-249`. A checkpoint send already in flight keeps its MVCC view and can still deliver events evicted after it opened; accept that as a window limited to that send and document it, rather than cancel transfers. The follower deletes those rows when it applies the eviction from the log after installing the checkpoint.
- Q: What triggers log compaction on each node? — A: When `run_evict_chunk` stores `events.evict_completed`, it also records that entry's log index in a state-machine meta key (`compact_through`, keep the max). The `PurgeManager` loop, which already runs on every member, compares it on each tick with the node's `RaftMetrics`: if no checkpoint covers `compact_through`, call `raft.trigger().snapshot()`; once one does, call `raft.trigger().purge_log(compact_through)`. It repeats each tick until `purged >= compact_through`, because openraft 0.9.24 drops a snapshot trigger while a build runs, and drops the part of a purge past the current snapshot without remembering it. Rejected: a channel or `Notify` from `apply()`, which a restart loses. Verified in openraft 0.9.24: manual `purge_log` ignores `max_in_snapshot_log_to_keep`; the leader delays it only while a replication request is reading those entries; a follower behind the purge gets a checkpoint. Quirk: an automatic purge that finishes while a manual purge is pending on the leader can lower the pending target, which fails a `debug_assert` (`engine/handler/log_handler/mod.rs:66`) in debug builds. Avoid by not issuing the manual purge while a checkpoint build is in progress.
- Q: How is a follower's abandoned checkpoint staging cleaned up? — A: `Staged` persists only `{ id, through }` (`storage/checkpoint.rs:333-339`); the header's `last_log_id` lives only in memory. `node.rs:519` already discards staging after every `install_full_snapshot`, so the remaining gap is a stream that stops (crash, restart, or a new leader that catches the follower up from the log) with no later stream. Add `last_log_id` to `Staged`, written from the header when staging a new checkpoint. The `PurgeManager` loop discards staging when `last_log_id <= last_applied`, since openraft would refuse to install it. Staging written before this change has no `last_log_id` (deserializes as `None`) and is treated as stale. Rejected: deleting evicted chain members from staging directly, since staging has no chain columns and would need each row's headers parsed. Rejected: discarding staging whenever an eviction completes, which would throw away a transfer that can still resume.
