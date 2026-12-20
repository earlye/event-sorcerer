# Remove the copies of evicted events that survive the DELETE

## Context

Follow-up from `resolved-019f80ab-...-events-evict-immediately.md`
(`#residual-copies`). `events.evict_immediately` removes a causal chain
from `es_events` with an ordinary `DELETE`, and the last
`events.evict_chunk` stores `events.evict_completed`. After that, the
evicted events are gone from query results, but copies of them can
still exist on each replica.

When this issue was written, one of those copies was a stored snapshot
blob (`current_snapshot` in `es_raft_state_machine_meta`). PR #39
(snapshot-contents-format) removed it: the leader now streams each
checkpoint from a read transaction on the live store (ADR 0011) and
stores no copy. The copies that remain are:

- **The RAFT log.** `es_raft_log` holds the bundle that carried each
  event until compaction removes that entry. Today compaction runs only
  from the snapshot policy (a checkpoint every 5000 entries, keeping
  1000), so an evicted event can stay in every node's log for thousands
  of entries.
- **Abandoned follower staging.** A follower saves an incoming
  checkpoint in `es_checkpoint_staging`. If the stream stops (crash,
  restart, or a new leader that catches the follower up from the log)
  and no later stream arrives, the staged rows stay, and they can
  include events that were evicted since.
- **A checkpoint send already in flight.** It keeps its MVCC view, so it
  can deliver events evicted after the view opened. Accepted: the window
  ends with that send, and the follower deletes those rows when it
  applies the eviction from the log after installing the checkpoint.

Free pages in the database file are a further copy, tracked separately
in `issue-01a21b94-...-turso-secure-delete-nqaf.md`. Crypto-shredding
(`issue-01a09fd3-...-file-backed-bundle-storage.md`) is exploratory,
and would still leave plaintext in the log until compaction, so it does
not replace this work.

## Plan

1. **Record the compaction target.** When `run_evict_chunk`
   (`demux.rs`) stores `events.evict_completed`, it also writes that
   entry's log index to a state-machine meta key `compact_through`,
   keeping the maximum. Every evicted event was logged before that
   entry, so purging through it removes every bundle that carried one.
2. **Compact on each node.** The `PurgeManager` loop (`evict.rs`), which
   already runs on every member, checks on each tick against the node's
   own `RaftMetrics`, until `purged >= compact_through`:
   - no checkpoint covers `compact_through` → `raft.trigger().snapshot()`;
   - a checkpoint covers it → `raft.trigger().purge_log(compact_through)`.

   Repeating is required and harmless: openraft 0.9.24 drops a snapshot
   trigger while a build runs, and drops the part of a purge past the
   current snapshot without remembering it. Manual `purge_log` ignores
   `max_in_snapshot_log_to_keep`; on the leader it waits only while a
   replication request is reading those entries, and a follower behind
   the purge gets a checkpoint. Do not issue the manual purge while a
   checkpoint build is in progress: an automatic purge that finishes
   while a manual one is pending on the leader can lower the pending
   target, which fails a `debug_assert` in openraft
   (`openraft@0.9.24:src/engine/handler/log_handler/mod.rs:66`).
3. **Discard stale staging.** Add `last_log_id` to `Staged`
   (`storage/checkpoint.rs`), written from the header document
   when staging. The same loop discards staging when
   `last_log_id <= last_applied` (openraft would refuse to install it).
   Staging without `last_log_id` (written before this change) is
   treated as stale.
4. **Operator check.** Add a per-node endpoint
   `GET /cluster/:group/eviction-cleanup` returning `purged_through`,
   `compact_through` (the latest purge completion this node has
   applied), `staged_checkpoint` (`{ id, last_log_id }` or `null`),
   `staging_stale` and `cleanup_enabled` (a purge loop runs on this
   node). For one purge, an operator takes the log index of its
   `events.evict_completed` entry (the leader's `compact_through` once
   the completion appears; the read routes do not expose an event's
   log index) and checks that every node reports `purged_through` at
   or past it, `staging_stale: false` and `cleanup_enabled: true`. Not
   added to `/metrics`, which returns openraft's `RaftMetrics`
   unchanged.
5. **Docs.** Fix the stale "stored checkpoint" text in
   `CONTEXT.md`; describe the in-flight send window; add a
   residual-copies section to ADR 0008 (chain purge).

## Relevant files

- `event-sorcerer-sdk/src/storage/demux.rs` — `run_evict_chunk`.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — meta keys,
  `discard_checkpoint`, `install_snapshot`.
- `event-sorcerer-sdk/src/storage/checkpoint.rs` — `Staged`,
  `receive_with_idle`.
- `event-sorcerer-sdk/src/node.rs` — raft `Config`, `metrics()`,
  `receive_checkpoint`.
- `event-sorcerer-sdk/src/evict.rs` — `PurgeManager::run`.
- `api/src/routes/admin.rs` — admin routes.
- `CONTEXT.md`, `docs/adr/0008-chain-purge.md`.

## Grill Log

### 2026-12-01

- Q: The stored snapshot blob no longer exists (PR #39 streams checkpoints from a read transaction on the live store). What is the scope now? — A: (a) compact the RAFT log past the evicted entries on every node; (b) clear stale follower checkpoint staging (`es_checkpoint_staging`) that holds evicted events; (c) fix the stale "stored checkpoint" text in `CONTEXT.md`. A checkpoint send already in flight keeps its MVCC view and can still deliver events evicted after it opened; accept that as a window limited to that send and document it, rather than cancel transfers. The follower deletes those rows when it applies the eviction from the log after installing the checkpoint.
- Q: What triggers log compaction on each node? — A: When `run_evict_chunk` stores `events.evict_completed`, it also records that entry's log index in a state-machine meta key (`compact_through`, keep the max). The `PurgeManager` loop, which already runs on every member, compares it on each tick with the node's `RaftMetrics`: if no checkpoint covers `compact_through`, call `raft.trigger().snapshot()`; once one does, call `raft.trigger().purge_log(compact_through)`. It repeats each tick until `purged >= compact_through`, because openraft 0.9.24 drops a snapshot trigger while a build runs, and drops the part of a purge past the current snapshot without remembering it. Rejected: a channel or `Notify` from `apply()`, which a restart loses. Verified in openraft 0.9.24: manual `purge_log` ignores `max_in_snapshot_log_to_keep`; the leader delays it only while a replication request is reading those entries; a follower behind the purge gets a checkpoint. Quirk: an automatic purge that finishes while a manual purge is pending on the leader can lower the pending target, which fails a `debug_assert` (`openraft@0.9.24:src/engine/handler/log_handler/mod.rs:66`) in debug builds. Avoid by not issuing the manual purge while a checkpoint build is in progress.
- Q: How is a follower's abandoned checkpoint staging cleaned up? — A: `Staged` persists only `{ id, through }` (`storage/checkpoint.rs`); the header's `last_log_id` lives only in memory. `node.rs:1223@840631dfed67` already discards staging after every `install_full_snapshot`, so the remaining gap is a stream that stops (crash, restart, or a new leader that catches the follower up from the log) with no later stream. Add `last_log_id` to `Staged`, written from the header when staging a new checkpoint. The `PurgeManager` loop discards staging when `last_log_id <= last_applied`, since openraft would refuse to install it. Staging written before this change has no `last_log_id` (deserializes as `None`) and is treated as stale. Rejected: deleting evicted chain members from staging directly, since staging has no chain columns and would need each row's headers parsed. Rejected: discarding staging whenever an eviction completes, which would throw away a transfer that can still resume.
- Q: How does an operator confirm that every node has finished? — A: A per-node endpoint `GET /cluster/:group/eviction-cleanup` returning `compact_through`, `purged`, `staged_checkpoint` and `done`. Rejected: adding fields to `/metrics`, which returns openraft's `RaftMetrics` unchanged. The fix also corrects `CONTEXT.md`, documents the in-flight send window, and adds a residual-copies section to ADR 0008 (chain purge).

### 2026-12-03

- Q: Should the endpoint report `done`? — A: No. Each node compared against the purges it had applied, so a lagging node reported `done: true` while it still held evicted data. Replaced by `purged_through` (renamed from `purged`), `staging_stale` and `cleanup_enabled`, with `compact_through` documented as the latest completion this node has applied rather than a target. Each purge's target is the log index of its `events.evict_completed` entry. The read routes do not expose an event's log index, so an operator uses the leader's `compact_through` once the completion appears.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
