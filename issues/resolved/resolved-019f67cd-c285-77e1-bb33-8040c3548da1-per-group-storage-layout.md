# Per-group storage layout: events and projections

## Context

Spun out of grilling `issue-019f6760-...-multi-group-instantiation-routing.md`
(itself split from `resolved-019f3da9-...-implement-admin-ui.md`'s
blockers). What started as "does a group's log and state machine need
separate files" grew into a full per-group storage design, resolving
several things `vision.md` currently marks "open, not yet resolved"
(the `fab8` storage-engine question, the RAFT-compaction-vs-TTL
tension, and the "log compaction and TTL eviction might be the same
mechanism" hypothesis).

**Current state.** `event-sorcerer-sdk/src/storage/` opens two
turso_core-backed files per node today: `raft_log.db` (the RAFT
consensus log, `log`/`meta` tables, already has a `last_purged` key
anticipating log compaction) and `state_machine.db` (openraft's own
snapshot/checkpoint bookkeeping — today a trivial identity projection,
recording applied payloads verbatim). Both are wrapped identically as
`Arc<Mutex<Arc<turso_core::Connection>>>`, opened via a shared
`turso_db::open()` helper.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** the two
> files are merged into one db opened from the caller-supplied
> per-group `storage = { io, name }` by `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`,
> which goes first. The RAFT tables become `es_raft_log` /
> `es_raft_log_meta` / `es_raft_state_machine_meta` beside the shared
> `es_events` table (ADR 0004; `es_` marks core tables, 2026-10-02);
> the "trivial identity projection" (the
> `applied` table) is already gone.

**The RAFT-compaction-vs-TTL tension.** RAFT's own log compaction is
triggered by operational/volume concerns (keep the log small so a
lagging/new replica can catch up via snapshot); TTL-based event
eviction is per-event-type wall-clock expiry. These triggers can
point in opposite directions on a shared physical log — a long-TTL
event could get purged by RAFT's cadence before its retention window
closes, or a short-TTL topic's rows could sit uncompacted far past
their logical expiry if RAFT only compacts infrequently.

> **Superseded (2026-09-03).** The per-topic demux below is retired —
> see `docs/adr/0004-one-shared-event-store-table-per-group.md`.
> Committed events live in one shared per-group table
> (`global-per-group-event-store`), with per-topic ordering as a
> secondary index. The MVCC rationale given later in this issue for
> disjoint per-topic *tables* was never load-bearing: a group's RAFT
> log is a total order applied by one serial `apply()`, so
> topic-vs-topic write contention never materialises. What does
> survive from this issue: the decoupling of RAFT log compaction from
> TTL eviction (now achieved by per-event `delete-after` rather than
> by per-topic tables), the Atomic-tier placement of topic metadata,
> topics-as-ordinary-events, and the chunked/self-paced eviction loop
> with its nicety duration.

<a name="per-topic-copies-purge-independently"></a>
**Resolution: one physical row set per topic, not one shared log.**
The RAFT consensus log itself (append/vote/leader-election — the
mechanical protocol data) stays one thing per group, but the
*durable copy of committed events a subscriber/projector reads* gets
demuxed by the same deterministic `apply()` step that already runs on
every replica, fanned out per topic instead of collapsed into one
"applied" table. This fully decouples the two triggers: RAFT's own
log can compact as aggressively as its snapshot policy wants (once an
entry is applied/demuxed, RAFT doesn't need the raw entry anymore),
while each topic's own copy is purged independently by that topic's
own TTL. No shared cadence, no conflict.

**Topics and projection types are created via ordinary events.**
`topic.created {id: uuidv7, name}` / `topic.renamed {id, name}` (and
the equivalent for projection types) are just events submitted through
the group's one RAFT log like anything else — no special ingestion
path. A separate app-level pre-routing table ("`sorcery_events`") was
considered and rejected as redundant: the RAFT log itself already is
that fast, durable, ordered landing zone for every event regardless of
topic, before demuxing.

**Topic/projection-type metadata is a projection, not special RAFT
state.** A topic's name and RBAC (who may read/write it) are entity
data like any other projection — servable through the ordinary
`GET /topics/v1/{group}/es.topics/entry/{name}` API, not hidden behind an
internal-only path. What's special is *placement tier*, not table
category: topic/projection-type metadata needs the **Atomic** tier
(vision.md's In-process projectors section — every replica
re-executes, same `apply()` step as the triggering entry) because
routing (which topic table does this event belong to) and authz
(may X publish/subscribe/write) are both on paths that can't tolerate
a gap between "event committed" and "derived state visible." Notably,
even **Durable-Relayed** doesn't close that gap (its computed result
is a separate, subsequently-committed log entry — a leader crash
mid-computation leaves a real window), so Atomic is required here
specifically for its atomicity, not just its latency. Given topic/type
creation is low-volume, the whole metadata projection (name + RBAC
together) stays at the Atomic tier rather than splitting fields across
tiers.

<a name="one-file-per-group-many-tables"></a>
**Storage layout: one shared turso file per group, many tables, not
one file per topic/type.** Considered and rejected: physically
separate files per topic/projection-type (`log_{id}.db`,
`projections_{type}.db`) — this buys write-lock isolation but loses
cross-table atomicity (an event write and its Atomic-tier projection
update can't be one transaction across two files). Instead:

- `raft_events` — the one per-group RAFT consensus log; everything
  lands here first, in commit order.
- `raft_projections` (or similar) — openraft's own snapshot/checkpoint
  state, plus topic/projection-type metadata (both are Atomic-tier
  projections of `raft_events`, populated by the same `apply()`).
- `{topic-id}_events` — per-topic demuxed event tables, populated by
  `apply()` reading `raft_events`.
- `{type-id}_projections` — per-projection-type tables, written either
  externally (a `projection-entry.upserted` event; the
  default/External tier) or atomically by
  `apply()` (Atomic/Durable-Relayed tiers).

> **Updated 2026-09-25 (single-turso-db-per-group grill):** superseded
> for the RAFT tables. `raft_events` and `raft_projections` are not the
> names: `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
> owns them as `es_raft_log` (the consensus log), `es_raft_log_meta`
> and `es_raft_state_machine_meta` (openraft bookkeeping), beside the
> separate shared `es_events` table — `raft_events` would now mislead
> beside it. Projection tables carry no `es_` prefix, which is what
> lets that issue's freshness rule allow them (2026-10-02).
> `{topic-id}_events` was already dead per ADR 0004. Still live here:
> where topic/projection-type metadata and `{type-id}_projections`
> live.

> **Updated 2026-11-29:** `PUT` no longer exists, and External-tier
> projection writes no longer skip consensus by default. A projection
> write is a `projection-entry.upserted` / `.deleted` event on
> `POST /events/v1/{group}`, applied into `{type-id}_projections` only
> (never also `es_events`); skipping consensus is a per-projection-type
> opt-out, `consensus: bypass`. The metadata read above is
> `GET /topics/v1/{group}/es.topics/entry/{name}`, since `/projections/v1`
> is dropped. See
> `docs/adr/0010-topics-and-projection-types-are-one-concept.md`.

All as tables in one shared turso file per group, relying on turso's
MVCC (`BEGIN CONCURRENT`) for cross-table write concurrency — since
verified by running it, not just by web search: `turso-conformance`
(2026-09-03, turso `4b59a37`) confirms row-granular,
first-committer-wins conflict detection, so concurrency holds within a
single table as well as across tables. Original web-search finding,
kept for provenance: this is a real, implemented
optimistic-concurrency mechanism (up to 4x SQLite's write throughput,
eliminates `SQLITE_BUSY`), not just queued/serialized submission with
an async label on top. Caveat, also verified: `BEGIN CONCURRENT` is
currently tagged **experimental** upstream, and its concurrent-tx path
doesn't yet fully exploit turso's own async I/O (io_uring), so real
throughput scaling is still in progress upstream. Given `event-sorcerer`
is itself experimental and already vendors a forked, BETA-labeled
storage engine (`standards.md`'s Turso section) for exactly this kind
of reason, this is an acceptable, already-precedented risk — not a new
category of risk.

> **Updated 2026-09-25 (single-turso-db-per-group grill):**
> `BEGIN CONCURRENT` is the *eventual* step, not the starting point.
> `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md` ships one
> connection behind a tokio mutex, reached through per-consumer
> handles and an RAII transaction guard, so moving to
> `BEGIN CONCURRENT` on per-consumer connections changes the handle's
> internals, not its callers. A plain-WAL reader connection comes
> before it. Missing conformance claim for that step: a concurrent
> writer alongside `replace_all`'s full `DELETE FROM es_events` +
> reinsert.

**NQAF ask — not needed.** The plan was: if `BEGIN CONCURRENT` isn't
reliable enough as-is in `earlye-forks/turso`, harden/expose it there
via the project's existing NQAF mechanism (`standards.md`) rather than
waiting on upstream's own graduation timeline. As of 2026-09-03 it
behaves as required (`turso-conformance`, `just conformance`), so no
patch is requested. The suite stays as the regression guard, since
NQAF re-mirrors reconstruct fork changes lossily.

> **Updated 2026-09-28 (single-turso-db-per-group grill):** one fork
> change is now a prerequisite for `BEGIN CONCURRENT`, unrelated to its
> reliability: an opt-in option that names the MVCC log `{name}-log`
> (today `{stem}.db-log`) and checks its existence through the supplied
> IO rather than `std::fs`. Tracked in `earlye/nqaf`
> `issues/issue-01a0e610-b72a-7142-be6a-e873dd930ace-turso-mvcc-log-through-io.md`.

## Carried in from grilling `resolved-019f8c19-...-event-bundle-mechanism.md` (2026-09-03..11)

**The per-topic-table split is now the underdog against
`global-per-group-event-store`'s single shared table.** A bundle is one
RAFT entry whose parts are routinely bound for different topics (group
bootstrap; an ack plus follow-ons), demuxed in one transaction — which
is far more natural as one multi-row insert into a shared table than as
inserts across N dynamically-named ones. Not closed, but the lean has
shifted; see that issue for the full set of carried-in notes.

<a name="apply-time-validation-is-deterministic"></a>
**This issue's Atomic-tier argument got its payoff.** The claim that
routing and authz "can't tolerate a gap between event committed and
derived state visible" is exactly what makes apply-time validation
deterministic: every replica reads identical topic/authz state at the
same log index, so an apply-time rejection is a consistent decision
rather than a divergence.

## Resolution (2026-12-13)

Closed without code. Everything this issue left open has been built under other issues:

- One turso file per group with `es_raft_log`, `es_raft_log_meta`, `es_raft_state_machine_meta` and the shared `es_events` table: `resolved-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`.
- Topic and projection-type metadata as an Atomic-tier projection (`es.topics`, written inside `apply()` by `storage/registry.rs` and `storage/demux.rs`): ADR 0010, ADR 0013 and `resolved-01a214ba-...-topic-registry-and-ttl-recalculation.md`.
- `{type-id}_projections` tables and `projection-entry.upserted` / `.deleted` handling (`storage/projection.rs`, `storage/demux.rs`), including the per-type `consensus: bypass` opt-out: `resolved-019f6761-6de9-...-projections-api.md`, `resolved-01a23f8a-...-per-type-consensus-bypass.md`.
- The per-topic `{topic-id}_events` demux was dropped by ADR 0004. Eviction is log-driven: `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.

The "Relevant files" and "Next steps" sections below describe the state before that work and are kept as history.

## Relevant files

- `event-sorcerer-sdk/src/storage/log.rs`, `state_machine.rs`,
  `turso_db.rs` — current two-file-per-node layout, to be superseded.
  **Updated 2026-09-25:** superseded by
  `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`.
- `vision.md` (In-process projectors section — Atomic/Durable-Relayed/
  External tiers), (Data storage model section — `fab8`, the
  log-compaction/TTL-eviction "same mechanism" open question),
  (Observability section — admin-scoped topic/health visibility).
- `standards.md` (Vendored dependency: Turso; Patching forked
  dependencies via NQAF).
- `issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md`
  — open question of whether "skip RAFT consensus entirely" becomes a
  tunable knob or the extreme end of an existing Durability-tiers axis.
  **Settled 2026-11-29:** a per-projection-type opt-out
  (`consensus: required | bypass`, default `required`) and a new
  fourth axis; see
  `docs/adr/0010-topics-and-projection-types-are-one-concept.md`.
- `issues/issue-019f6bef-...-global-per-group-event-store.md` — may
  significantly simplify or replace this issue's per-topic-table split
  (per-event TTL, one shared table); genuinely open, not yet decided.
- `issues/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
  — where this issue's MVCC rationale was tested and found not
  load-bearing; now tracks row granularity as an informational
  `turso-conformance` claim and `ON DELETE CASCADE` as a blocking one.
- `docs/adr/0004-one-shared-event-store-table-per-group.md` — the
  decision superseding this issue's per-topic demux.

## Next steps

Not yet scoped into concrete implementation tasks — this issue
captures the resolved design; breaking it into buildable steps (e.g.
schema migration for the multi-table layout, the `apply()`
demux/fan-out logic, wiring `BEGIN CONCURRENT`, the NQAF request
itself if needed) is follow-on work.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** scope
> narrowed. The single file, the handle/guard, the RAFT table names and
> the concurrency path belong to `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`,
> which precedes this issue. What remains here is topic/projection-type
> metadata as an Atomic-tier projection, and projection storage.

## Grill Log

### 2026-07-16

<a name="eviction-always-chunks"></a>
- Q: How does TTL eviction actually execute against a `{topic-id}_events`
  table without risking one huge, lock-holding transaction (e.g. right
  after an operator *reduces* a topic's TTL, creating a large one-time
  backlog)? — A: **Always chunk, unconditionally** — never a single
  unbounded `DELETE`, and no upfront "estimate the backlog, then decide
  whether to chunk" step either (that's an extra moving part for no
  real gain, since a chunked loop is already cheap when there's little
  or nothing to evict). Each chunk is its own small transaction
  (`SELECT`/`DELETE ... LIMIT n`), bounding both duration and lock-hold
  time to that chunk regardless of total backlog size.
- Q: How does the loop pace itself between chunks? — A: Self-paced by
  whether the last chunk was full, not a fixed timer: a full chunk
  (hit the `LIMIT`, implying more work is likely pending) triggers the
  next chunk after a configurable **nicety duration**, not immediately
  and not on the normal idle interval; a chunk coming back under the
  limit means caught-up, and the loop falls back to the normal idle
  cadence. This gives fast, unattended catch-up after a TTL reduction
  without one big transaction, while staying cheap in steady state.

<a name="nicety-duration"></a>
- Q: Should catch-up run at full speed (zero delay between full
  chunks)? — A: No — an operator-tunable **nicety duration**, an ISO
  8601 duration string (e.g. `PT0.5s`, default `PT0S`), inserted
  between consecutive full chunks so a large catch-up run doesn't
  starve ordinary publish/read traffic sharing the same per-group
  turso file. Scoped as a **group-level default with per-topic
  override** — matching this design's existing "sensible default plus
  per-topic escape hatch" pattern (durability tiers, TTL itself) —
  since an especially high-volume topic's catch-up run is exactly the
  case most likely to want a different value than the group default.
- Q: Does the `event_topic_index` system-level projection (spun out as
  its own issue, now renamed/expanded to
  `issue-019f6bef-...-global-per-group-event-store.md`) change
  anything about this eviction loop? — A: Its cleanup is enforced by a
  trigger on `{topic-id}_events`, not by this eviction loop's own code
  — see that issue for the trigger mechanism. This loop's chunking/
  pacing behavior applies uniformly regardless of what triggers fire
  as a side effect of its `DELETE`s. (Note: that issue has since grown
  into a broader "global event store" redesign, per-event TTL
  included, that may change whether per-topic tables exist at all —
  see it for the current state, not this historical entry.)

### 2026-09-03

<a name="uniform-eviction-delete"></a>
- Propagated from `resolved-019f76f4-...`'s grill. **This issue's
  per-topic-table split is superseded** — see the note at the top and
  `docs/adr/0004-one-shared-event-store-table-per-group.md`. The MVCC
  argument for disjoint per-topic tables assumed concurrent
  topic-vs-topic writers, which the write path does not produce:
  openraft's `RaftCore` is one task and `apply` is `&mut self`
  (`state_machine.rs apply() :722@840631dfed67`), so every published event — however many
  publishers or **Event apprentices** on however many connections —
  funnels into one serial applier. The eviction chunking/pacing design
  in the entries above is unaffected and still applies, now against
  one shared table with a uniform
  `DELETE WHERE delete_after < now()`.

### 2026-09-14

- **The eviction chunking/pacing design above needs revisiting, because
  the trigger moves.** `DELETE WHERE delete_after < now()` run as a
  self-paced local loop makes the presence of an expired row a function
  of each member's own clock, and Gate 2's dedup reads exactly those
  rows — so two members applying the same entry can reach different
  verdicts. The resolution is that eviction becomes an ordinary event
  carrying a leader-assigned cutoff, applied at a known log index on
  every member; see
  `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.
  What that costs this design specifically: the loop no longer runs
  independently of the applier, so chunking has to be re-expressed
  against `apply()`'s critical path rather than as a background loop
  free to pace itself. The nicety duration survives as the cadence at
  which eviction events are *injected*; whether a chunk remains one
  transaction or becomes one event per chunk is open there.
- **Where event bodies physically live is open again.** The per-event
  copy this issue assumes may be replaced by one physical copy per
  member, referenced by both the RAFT log and the event store under
  independent lifetimes so that compaction and TTL stay decoupled — the
  property this issue's central decision exists to secure. See
  `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
  Exploratory; it would change the demux's write target, not its
  semantics.

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
