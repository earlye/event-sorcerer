# events.evict_immediately — surgical causal-chain eviction

## Context

Surfaced while grilling `issue-019f6bef-...-global-per-group-event-store.md`'s
retroactive-TTL-change design (`topic.changed { recalculateExisting,
mode: relative|absolute }`), itself motivated by a compliance scenario:
events in a topic are found to contain secrets and need evicting ASAP.
That mechanism is topic-scoped (evict everything in a topic). This
issue tracks a more surgical variant:
`es-event-kind: events.evict_immediately { eventsCausedViaLink: key,
startOfChain: eventId }` — evict one specific event and everything
transitively caused by it (walking the `link_edges` reverse-links
mechanism), for when the leak is scoped to one causal chain, not an
entire topic's contents.

<a name="atomic-tier-argument"></a>

**Recommended implementation: an embedded-atomic handler (Atomic tier),
not an external worker.** The causal-chain walk is purely a function of
already-deterministic, already-replicated state (`link_edges` + the
global event store, both populated identically on every replica by
`apply()`) — no ambient nondeterminism (no wall-clock dependency if
deleting directly rather than setting `delete_after`), so it's a
legitimate, deterministic Atomic-tier computation across every replica.
This also gives stronger guarantees than an external worker for a
severity-sensitive compliance action (no risk of the worker crashing/
lagging mid-walk and leaving a partial purge). A good addition to the
Atomic tier's worked-example list in `vision.md`, alongside
topic-metadata.

<a name="gc-requested"></a>

~~**Related, separate concept also worth tracking here:
`es-event-kind: events.gc_requested`** (or similar) — an explicit,
on-demand "run the eviction loop now, bypassing the normal
nicety-duration throttling" trigger, for the topic-scoped case
(`recalculateExisting` sets `delete_after`, but the actual deletion
still waits for the next self-paced eviction pass otherwise). Open,
not resolved: whether `gc_requested` is always topic-scoped or can also
request a group-wide pass across all topics.~~

**Retired — `gc_requested` no longer exists as a concept.**
`docs/adr/0005-log-driven-ttl-eviction.md` and
`resolved-01a09fd3-...-ttl-eviction-determinism.md` make routine eviction
*itself* a log-anchored event (`events.ttl_chunk { cutoff, max_events }`,
plus `projection-entry.ttl_chunk` for the second TTL'd table) driven by
a `ttl-manager` client loop. Two consequences: the nicety-duration
throttle this was designed to bypass is **retired** — the single serial
applier is a FIFO, so publishes interleave between chunks on their own
— and "run gc now" is therefore just a local wake of ttl-manager, an
RPC or channel poke, not a log entry at all. The name was wrong for the
replacement in any case: "requested" carries exactly the advisory
framing ADR 0005 replaced with a carried, authoritative cutoff. The
open topic-scoped-vs-group-wide question dissolves with it — one chunk
sweeps a whole shared table against a group-wide cutoff, since
`docs/adr/0004-...` retired per-topic tables.

**The surgical half of this issue is unaffected.**
`events.evict_immediately` deletes directly rather than setting
`delete_after`, which is precisely why the Atomic-tier argument above
("no ambient nondeterminism (no wall-clock dependency if deleting
directly...)") held all along. It was the *contrapositive* — that
`delete_after`-driven routine eviction does carry a wall-clock
dependency — that went undrawn here and became
`resolved-01a09fd3-...-ttl-eviction-determinism.md`.

**Also surfaced: verified via turso's `COMPAT.md`** that plain in-place
`VACUUM` is experimental (`VACUUM INTO`, writing a compacted copy to a
*new* file, is supported) and `PRAGMA secure_delete` is not supported
at all. This matters for the compliance motivation specifically — an
ordinary `DELETE` doesn't zero out underlying bytes, so "evicted"
doesn't mean "physically unrecoverable from the raw file" without
`secure_delete` (and even with it, true secure erasure has limits — SSD
wear-leveling/COW, existing backups — no application-level mechanism
can fully close). Worth an NQAF ask for `secure_delete` support, and
honest documentation that eviction means "gone from query results,
much less likely to be recoverable," not an absolute guarantee.

**Also worth verifying (not assumed):** whether turso supports `WITH
RECURSIVE` (the natural way to express "everything transitively
reachable via `link_edges`" as one query) — if not, the chain-walk
needs to happen iteratively in application code instead.

## Relevant files

- `issues/issue-019f6bef-...-global-per-group-event-store.md` —
  `link_edges`, `delete_after`, the topic-scoped `recalculateExisting`
  mechanism this is a more surgical sibling to.
- `issues/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
  — similar verify-don't-assume pattern for turso claims; this issue
  has its own separate verification needs (`WITH RECURSIVE`, `VACUUM`,
  `secure_delete`).
- `vision.md` (In-process projectors section — Atomic tier worked
  examples).
- `standards.md` (Patching forked dependencies via NQAF).

## Grill Log

### 2026-11-26

- Q: Should one `events.evict_immediately` entry delete the whole chain,
  or a bounded number of events? — A: Bounded chunks, newest-first.
  Each entry walks the chain from `startOfChain` (following the single
  `eventsCausedViaLink` key), sorts the members by log position
  `(log_index, part)`, and deletes the last `max_events` of them in one
  transaction. The proposer re-issues until nothing remains. This is
  safe because an edge is only recorded when its target already exists,
  so every event comes later in the log than its cause: whatever
  survives a chunk is a prefix of the chain, and still reachable from
  the root. Under one key each event has at most one cause (`es-links`
  is a JSON object), so the chain is a tree; self-links are skipped.
  Accepted cost: the root, often the event holding the secret, is
  deleted last. That delay is small next to detection latency. If
  root-first ever matters, the evict event could be projected into a
  list of chains being evicted that reads filter against, at a cost to
  read speed; that can be added later without changing the event's
  shape. Rejected: one unbounded delete (stalls the serial applier, see
  `issue-01a214ba`), and copying member ids into a queue table first
  (the same unbounded write, moved).
- Q: Walk the chain with `WITH RECURSIVE`, or with a loop in Rust? — A:
  Let a `turso-conformance` claim decide. Write a claim that a
  `WITH RECURSIVE ... DELETE` chunk (seeded with `startOfChain`,
  following one link key, `UNION` to collapse self-links, ordered by
  `(log_index, part)` descending, `LIMIT max_events`) deletes exactly
  the expected members, with a control that must fail. If the claim
  holds, keep it and implement the chunk as that single statement. If
  it does not, drop the claim and implement a breadth-first walk in
  Rust over the `(target_id, link_key)` primary-key prefix, then delete
  the newest `max_events` members by id. The planner was not expected
  to help either way: the CTE performs the same index lookups the loop
  would, and turso runs in-process, so one statement saves no round
  trips. **Result: the claim holds** at turso `ff6103c3`, under both WAL
  and MVCC (`turso-conformance/tests/claim_recursive_cte_chain_delete.rs`),
  so the chunk is the single `WITH RECURSIVE ... DELETE` statement.
  turso's `COMPAT.md` row saying that `WITH RECURSIVE` is unsupported is
  out of date for this revision.
- Q: Who sends the follow-up chunks? — A: The cluster, not the caller.
  Applying `events.evict_immediately` projects the request into a
  replicated "ongoing purges" table, keyed by the request's log
  position, holding `(start_of_chain, link_key)`. The group leader
  keeps a purge loop running, built like `TtlManager`: while the table
  has rows, it proposes internal `events.evict_chunk { startOfChain,
  eventsCausedViaLink, max_events }` entries for the first row (request
  order, one purge at a time). The chunk that finds the chain empty
  deletes the row. This survives crashes and leader changes because the
  table is applied state, and the table is also the hook for a future
  read filter (Q1). Rejected: the caller re-publishing until
  `remaining` is 0, because a caller that dies leaves a half-done purge
  with no record on the cluster.
- Q: Which placement tier does the ongoing-purges projection use? — A:
  **Atomic** (`vision.md#placement-tiers`). The row is inserted in the
  same `apply()` that applies the request, on every replica, so no
  replica can hold the request without the row. Durable-Relayed is
  ruled out because its window (request committed, row not yet logged)
  could lose a purge on leader failover. Each `events.evict_chunk` is
  Atomic too: the recursive delete and the removal of the finished row
  happen in that entry's `apply()`. The leader's purge loop is not a
  projector. It only proposes chunk entries, like `TtlManager`, and
  holds no state of its own.
- Q: Is the request itself kept as an event? — A: Yes. The
  `events.evict_immediately` request is stored in `es_events` under a
  reserved topic, `es.evict` (alongside `es.ttl`), and that topic's TTL
  governs it. It is the lasting record of the purge once the
  ongoing-purges row is gone, and its body holds only an id and a link
  key, never the secret. `events.evict_chunk` entries are not stored,
  like `ttl_chunk`. The request must not carry `es-links`: a link to
  `startOfChain` would make the request a member of the chain it
  purges, or lose its edge to the cascade. Validation rejects a request
  that has `es-links`; the target travels only in the body.
- Q: What if `startOfChain` is not stored? — A: Accept it anyway. Every
  request gets the same lifecycle (request, chunks, completion); a
  request whose root is missing ends in `completed { deleted: 0 }`.
  Document the orphan limit: when a root expires by TTL, the cascade
  removes its edges, so descendants with longer TTLs can no longer be
  reached from it, and a purge must start from a root that is still
  stored. Rejected: rejecting the request, which would give a typo
  faster feedback but makes the lifecycle inconsistent.
- Q: How are progress and completion recorded? — A: As stored events in
  `es.evict`, written inside the chunk's own `apply()` (Atomic), each
  with a `logical` link to the request and an id and position derived
  from the chunk entry. Each chunk that deletes something stores
  `events.evict_progress { request, deleted: n }`. The chunk that finds
  the chain empty removes the ongoing-purges row and stores
  `events.evict_completed { request, deleted: <total> }`, summing the
  progress events linked to the request. Counts only, not ids: a list
  of ids in one event has no upper bound. Rejected: a `deleted` column
  on the ongoing-purges row (the log holds the running total instead),
  and having the leader loop publish progress as separate entries (a
  leader crash between a chunk and its progress entry would lose the
  count).
- Q: What about the copies that survive the `DELETE` (the snapshot blob
  in `es_raft_state_machine_meta`, the bundle in `es_raft_log`, and
  free pages in the database file), and who may publish the request? —
  A: Out of scope for the fix, but documented: "evicted" means gone
  from query results and harder to recover, not physically erased.
  Follow-up issues: rebuilding the snapshot and compacting the log on
  each replica after `events.evict_completed` (local actions on each
  node, needing their own design); an NQAF ask for turso
  `secure_delete`; and gating publication of every reserved `events.*`
  kind (`events.ttl_chunk` is ungated today too), rather than gating
  this one alone.
