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
