# Vision: Event Sorcerer

A single deployable service implementing windowed event sourcing:
publish events over HTTP, subscribe to them over HTTP/WebSocket, let
external projectors write derived state back in, and let clients read
that state as REST/GraphQL projections or keep it live locally via
subscription. No Kafka/Redpanda, no Postgres, no Grafana — one binary,
forming a RAFT group for replication and availability, and designed
for multi-region deployment from the outset: this is meant to be an
enterprise-grade backend, not a single-group toy. The
same model needs to scale down as well as out — to a single instance
on a laptop in a clinic with intermittent mobile connectivity, not
just to well-connected cloud regions (see Edge and intermittent-
connectivity deployments, below).

## What this replaces

Three categories of external dependency collapse into this service:

- **A log/broker** (Redpanda/Kafka) — event storage, ordering,
  pub/sub fan-out.
- **A database** (PostgreSQL) — projected/materialized state.
- **A dashboard** (Grafana) — observability, though this vision
  doesn't commit to *how* that gets replaced yet (see Open Questions).

The goal isn't "reimplement those three systems" — it's a narrower
service purpose-built for windowed event sourcing, so the pieces of
those systems that don't serve that purpose (arbitrary SQL, general
pub/sub topics with unbounded retention, generic dashboards) aren't in
scope.

## Core model

### Windowed event sourcing

Events are the system of record, but only for a bounded window —
retention is a first-class, per-event-type setting, not an
afterthought. This is a deliberate acceptance that eternal history is
not the goal: projections are expected to stay caught up with the
event window, and nothing in the design assumes replay-from-genesis is
possible. This needs to be true and enforced from day one — there's
no "tiered storage" escape hatch making it accidentally fully
event-sourced. If the window closes on an event before it's
projected, that data is gone.

**A deliberately-scoped, narrower reconsideration is tracked, not
assumed to already comply with this:** `resolved-019f80ae-...-generational-archival.md`
proposes moving already-projected, explicitly never-evicted
(`delete_after = NULL`) events to cold storage — not extending any
TTL'd event's life, not a fallback anyone can rely on for
replay-from-genesis. The line that must hold for it not to become the
escape hatch this section rules out: windowed retention still governs
*whether* an event survives at all; archival only ever governs *where*
an event an operator already decided to keep forever physically lives.

### Deterministic ordering (per topic)

UUIDv7 is time-ordered but not *totally* ordered — multiple events
generated within the same millisecond tie, and the tiebreak is random
bits, not causal or arrival order. A RAFT log already assigns every
committed entry a strictly increasing, gap-free index, decided by the
leader at commit time. That index — not a timestamp — is the
canonical order key for a topic. UUIDv7 (or any UUID) remains the
event's opaque *identity* (idempotency/dedup), fully decoupled from
ordering.

The important scoping rule: this order is authoritative *only* within
one topic, produced by one group. It says nothing about
how that topic's events relate to any other topic's events, including
a replicated copy of itself living in another group. That's fine —
see below for why the core never needs a cross-topic or cross-group
order.

### Causal tracing: physical and logical links

Every event and every derived write should be traceable back to what
caused it, without a separate tracing system. Two distinct kinds of
"link" matter and shouldn't be collapsed into one:

- **Physical link** — the immediate, mechanical cause: this exact
  request/response pair, this retry of that failed attempt. Tracks
  execution flow.
- **Logical link** — the business-level cause, which may be several
  hops upstream and may cross projection boundaries: "this projection
  update ultimately exists because of that originating event," even
  though three other events sat in between.

Rather than hardcoding exactly two link slots, generalize this to a
**map of `link name -> target event id`**: each projection/view a
downstream write participates in can record its own link
independently. A single derived event might have one link from the
audit view's perspective and a different (or absent) link from a
billing view's perspective. This produces a lineage graph queryable
per-view instead of a single fixed causal chain, and it's the
replacement for both physical/logical tracing and for whatever
Grafana/tracing dashboard would otherwise visualize it.

Cross-group replica provenance is deliberately **not** an entry in this
map — see Event provenance, below. When a replicator republishes an
event into a mirror topic (see Consistency and replication), the event
keeps its original identity (the same UUID) but occupies a new
*position* (`group`, `topic`, `log-index` — identity and position are
different things, per Deterministic ordering, above). A position
locates *the same event elsewhere*, whereas every entry in this map
references *another event* — different kinds of thing, conflated in
earlier drafts of this document as a `replica-origin` links key. That
key is retired in favour of the `es-positions` provenance list; see
`docs/adr/0001-event-positions-are-not-links.md` for the reasoning,
including the storage-schema consequence that forced the split.

**General convention: for an event whose kind is `{entity}.created`,
the event's own id *is* the created entity's id** — not a separate id
carried in the payload. A `topic.created` event's id is the new
topic's id; a `user.created` event's id is the new user's id; and so
on for any entity type. This is strictly enforced for event-sorcerer's
own control-plane entities (topics, projection types, actors/roles —
see Consistency and replication and Authentication and authorization)
and merely suggested, not enforceable, for application-defined entity
types (an application could always ignore it, and there's no way for
the core to check).

**Actors (users, roles) are themselves entities created by events,
which means a "who caused this" reference is an ordinary event id
too, not a different kind of reference.** A links entry naming the
acting identity (e.g. an `actor` link) resolves to that identity's own
creation event, exactly the way `physical`/`logical` entries resolve
to other events — there's only one reference namespace in this
system, because everything addressable is addressable by the id of
the event that created it. Unlike `physical`/`logical` (which record
*causation* — what upstream event explains this one), `actor` records
*attribution* — who performed the action — a different relationship
that happens to share the same wire mechanism. Worth flagging for
whoever builds the causal-tracing admin UI view: an attribution edge
probably wants to render distinctly from a causation edge, even though
both are stored identically.

`4b7f` - ~~Does "parent map" remain the right name, now that entries
span both causation and attribution?~~ **Resolved: renamed to
`links`** — neutral to causation vs. attribution, unlike "parent."
This also settled the wire-encoding question it exposed: link names
are open-ended/application-definable (the `audit`/`billing` examples
above), and HTTP header *names* are restricted to a narrow token
charset (no arbitrary punctuation, no non-ASCII) — encoding an
arbitrary link name as part of a header name would need its own
escaping scheme on top of the value-escaping already needed elsewhere.
Carrying the whole map as **one `links` header with a JSON object
value** sidesteps that: JSON object keys accept arbitrary Unicode
natively via `\uXXXX` escaping, so serializing with non-ASCII escaped
keeps the header value pure ASCII with no separate percent-encoding
pass required for this field specifically — see Carrying
causal-tracing metadata over the wire.

### Event provenance: where a copy has been

Distinct from Causal tracing, above, and for a different question: not
"what caused this event" but "where has this copy of it been." An
event carries **`es-positions`**, a 1:n set of the positions it has
occupied, one entry per copy:

```
es-positions: [
  {"group": "...", "index": 91, "part": 0, "topic": "...",
   "observed-at": 1764633600000, "group-observed-at": 1764633599000},
  ...
]
```

Both timestamps are integer milliseconds since the Unix epoch, the same
reading `es-ingested-at` carries.

**Forward-accumulated only.** A copy knows every position upstream of
itself and none downstream, because a group's replicated state has to
be derivable from that group's own log — every member must compute an
identical set. A source group therefore never learns which downstream
groups mirrored its events, and deliberately does not try to: that
would need a replica-to-source back-channel, and group placement and
discovery are out of scope (see Consistency and replication).

**Two timestamps per entry, both required.** `observed-at` is the
*observing* group's own reading, applied uniformly to every entry a
single arrival brings in — so entries land in cohorts, one per
arrival. `group-observed-at` is the *owning* group's reading for that
position, set once and forwarded immutably. An entry travels complete
or it does not travel; there is no positions-without-times mode,
because that would spend an entry's bytes while withholding the field
that makes it answer anything.

**`observed-at − group-observed-at` is replication lag** from that
group to this one — the per-event measurement the
replication-lag-vs-TTL question below needs, and one nothing else in
this design produces. **It is a lag metric only, never an ordering
key.** The two readings come from unsynchronized clocks, so values are
non-monotonic along a chain (a downstream group can legitimately stamp
*earlier* than its upstream) and a computed lag can be negative. A
negative lag is evidence of clock skew and should be surfaced as such,
not clamped to zero — a badly-skewed member is worth knowing about.

**Duplicate arrivals merge non-destructively.** The same event
reaching a group by two paths dedups as one event (Idempotency) but
unions its provenance, so a diamond topology keeps both paths rather
than discarding whichever lost the race. The merge is idempotent by
construction, which also means the set is *bounded* — repeated
traversal, including a replication cycle, converges instead of
accumulating.

**`es-hop-count`** is a companion scalar counting forwards, so a
locally-originated event is `0` and an un-stripped entry set is always
`es-hop-count + 1` long. Its purpose is to make stripping detectable:
without it, a group holding one entry cannot distinguish "this only
ever had one hop" from "four entries were removed." Comparing the two
is diagnostic rather than a simple test, since merging inflates the
entry count above the hop count while stripping deflates it below.

**Policy, at every hop.** What an outbound publisher forwards is its
own choice — `all`, `origin-only` (the default), `mine-only`, or
`none` — and a hop may strip entries it received, not merely decline
to add its own. `origin-only` defaults because the origin entry is the
load-bearing one, it is identical across every path anyway, and it
holds per-event size flat instead of growing with chain depth.
Separately, a topic configures what a receiving group *stores*:
`full`, `origin-only`, or `none`. Under `none` a topic writes no
provenance at all and derives the local position on read from the event
row itself — full elision for a high-volume stream, at no read-path
cost.

**Every entry is an unverifiable claim.** Validating a foreign
position would mean querying the foreign group, which the previous
paragraph's scope boundary rules out. Provenance is therefore governed
by ordinary per-topic publish authorization and nothing stronger, and
consumers must treat entries as assertions. An **Event apprentice**'s
position is additionally never *dereferenceable* by anyone — nothing
can fetch an event out of a client's log, since an upstream never dials
a downstream — so those entries are purely informational labels.

### Projections

<a name="external-projector-model"></a>
External projector processes subscribe to the event stream (HTTP/WS)
and publish derived entity state back into the service as ordinary
`projection-entry.upserted` events (below). The service
itself does not run projection logic — it hosts the log, the
subscription fan-out, and the resulting projection store. This keeps
projection logic (which is where business complexity lives) fully
external and independently deployable/scalable, while the service
stays a narrow, generic primitive. This is the default for projectors
generally — including an ordinary client acting as its own projector
(Client model) — and stays the default even once in-process options
exist (Core model, In-process projectors) for the minority of
projection types that specifically want them.

**Prefer many small, independently-composable projection types over
few large ones — this is a read-complexity-vs-write-complexity trade,
and read complexity wins.** A client that wants to stay live either
subscribes to source events and runs its own local projector, or
subscribes to a projection type directly and receives its current rows
and then each upsert (Client model) — and either way a monolithic
entity fed by every event type forces every consumer to filter a
shared firehose just to find the slice it cares about. Fine-grained
decomposition (e.g. a
game's universe state as many independently-projected per-entity types,
not one universe-wide document) lets a client subscribe to only what it
needs, and lets the server fan out only that slice — the same reasoning
that already motivates per-topic TTL and durability tiers, applied to
subscription cost specifically. A periodically-recomputed large
composed snapshot (a new client's bootstrap read, a leaderboard) is
fine as a *complement* — an ordinary External-tier projector running on
a timer instead of strictly per-event, not new mechanism — but it needs
to record its own **as-of** position (per source topic, `{topic:
log_index}`, or `{topic: {group, index}}` for cross-group sources) as
part of its own projected data, so a client bootstrapping from the
snapshot knows exactly where to resume live-subscribing to each
underlying fine-grained topic without a gap or reprocessing what the
snapshot already reflects.

**Topics and projection types turn out to be the same underlying
concept, differing only in demux behavior — confirmed while grilling
`projections-api`.** Both are named, addressable destinations minted
by an `{entity}.created` event (Causal tracing), both get an
Atomic-tier metadata projection (name, RBAC) — a topic *is* a
projection type, registered via the same `topic.created` event with an
`asProjection: true` field, not a parallel `projection-type.created`
event kind (see Consistency and replication for the bootstrap-time
self-registration this implies). A per-type `fields` declaration for
indexed or unique projected fields is tracked in
`issue-01a23f93-f43c-71b9-b6b6-b2c7db9d224f-projection-schema.md`. <a name="projection-writes-are-events"></a>

A projection write is just an ordinary event too:
`es-event-kind: projection-entry.upserted`, reusing `es-topic` for
which destination and `es-id` for the entity being written, submitted
the same way any other event is (`POST /events/v1/{group}`, including
the same `multipart/mixed` atomic-bundle mechanism) — there is no
longer a separate `PUT` endpoint. (Named `projection-entry.upserted`,
not the shorter `projection`, specifically to avoid colliding with
`{entity}.created`-style events *about* projection types generally.)
The only real difference is what `apply()`'s demux step does with a
committed entry: append it into the group's shared event store,
`es_events` (subject to event-window TTL;
`docs/adr/0004-one-shared-event-store-table-per-group.md`), or upsert
it (replace-by-`es-id`) into `{type}_projections` — and *only* there:
an applied `projection-entry.upserted` never also writes an `es_events`
row, so there is no durable upsert history beyond the RAFT log, which
keeps it until compaction. Explicit
deletion follows the same shape: a distinct reserved kind,
`es-event-kind: projection-entry.deleted`, reusing `es-topic`/`es-id`,
no body needed, plus a required `es-deleted-by`: the id of the source
event that triggered the delete, a UUID that the projector supplies
(not an `es-links` entry, because ADR 0001 keeps `es-links` to local
event ids). Gate 1 refuses `es-deleted-by` on an upsert, because only
a delete carries it, and refuses `es-ttl` on either write, because a
row's lifetime comes from its projection type.
<a name="conditional-ordering-guard"></a>

Both the upsert and delete demux paths apply the same
conditional-ordering guard (only apply if the incoming write's source
event outranks whatever's already stored) so a delayed or
out-of-order write can't clobber a newer one in either direction —
this is complementary to TTL, not a replacement for it: TTL is ambient
expiry for state nobody's touched in a while, explicit delete is for
an entity's lifecycle ending before that window would ever close.

<a name="projection-tombstones"></a>
A delete does not remove the row: it replaces it with a **tombstone**
that keeps the delete's `es-source-index` and `es-deleted-by`, so the
guard still has something to compare against. A stale upsert that
arrives after the delete loses the guard and changes nothing, rather
than recreating the entity. A newer upsert outranks the tombstone and
makes the row live again, which is how an entity is undeleted. A
delete of an id with no row leaves a tombstone too. Readers never see
a tombstone: point lookups answer 404, collection reads and the rows a
subscription starts with leave it out, and only checkpoints carry it,
because it is state. A tombstone expires by its type's own
`tombstoneTtl` (set by `topic.created`, changed by
`topic.changed`), counted from the delete's ingestion and independent
of the type's `ttl`. Every topic has one: `null` keeps tombstones
forever, and `PT0S` keeps none, so a delete
removes the row outright
(`docs/adr/0023-ttl-expiry-tombstones-an-event.md`). A row that
passes its type's `ttl` becomes a tombstone too (or is removed,
when the type's `tombstoneTtl` is `PT0S`). That tombstone
keeps the row's own `es-source-index`, and its `tombstoneTtl`
counts from the TTL chunk that made it. Subscribers hear of it as a
delete (`docs/adr/0018-ttl-expiry-tombstones-a-projection-row.md`).

<a name="projection-writes-default-to-consensus"></a>
**Projection writes go through RAFT consensus by default**, External
tier included — durable and replicated like any other event. Skipping
consensus is a per-projection-type opt-out (`consensus: required |
bypass | optional`, default `required`; `optional` lets each write
choose) for when latency matters more than that durability, and it is
a fourth Durability tiers axis rather than an extreme point on an
existing one (Durability tiers, per topic). See
`docs/adr/0010-topics-and-projection-types-are-one-concept.md`.

<a name="two-ttls"></a>

TTL is not one setting — it governs two independent things:

1. **Event window TTL**, per event type — how long a published event
   remains in the log before it's evicted.
2. **Projection TTL**, per projected entity type — how long a
   projection remains valid/served before it expires.

These are independent because a fast-changing, cheap-to-recompute
projection might want a short projection TTL even if its source events
live long, and vice versa. Both need per-type configuration, not a
single global value.

Cross-group replication (see Consistency and replication, below)
doesn't add a new TTL problem — it's just another instance of the
existing one. A replicator mirroring `group1.topic1` into
`group2.topic-g1t1` is a projector like any other: if it falls behind
and `group1.topic1`'s TTL evicts events before the replicator has
consumed them, those events are permanently unrecoverable in group2.
Same rule, same consequence, just with cross-group replication as the
projector doing the falling-behind.

### Durability tiers, per topic

TTL and ordering scope aren't the only things that should be
configurable per topic — durability/commit-latency should be too, for
the same underlying reason: windowed event sourcing already accepts
that not everything needs eternal history, and by the same logic, not
everything needs bank-grade durability. A game server tracking
per-tick player position, or a parametric 3D modeler's GUI undo state,
wants write-to-readable latency as close to zero as possible and is
fine sacrificing durability to get there; a bank transaction log wants
the opposite trade, all the way. The right dial is per-topic, matching
TTL's own precedent — and it isn't a novel idea: Kafka's per-topic
`acks`/flush settings and Redis's tunable persistence modes (no
persistence, periodic RDB snapshot, `appendfsync always/everysec/no`)
are both existing, widely-used examples of exactly this tradeoff
already made in production systems this vision otherwise replaces.

This decomposes into at least four largely independent axes, not one:

1. **Does a write need `fsync`'d durability before being considered
   committed, or is in-memory (or OS-page-cache-only) sufficient?**
   Skipping `fsync` doesn't mean giving up on durability entirely — a
   RAFT group's quorum replication already provides a weaker but real
   durability floor even with zero disk persistence: a write survives
   a minority of nodes crashing, just not a correlated majority-loss
   event or a full power-loss across the group. For the use cases
   motivating this, a correlated majority failure is already such a
   catastrophic infrastructure event that losing the last few
   milliseconds of unflushed writes is the least of anyone's
   problems. This is choosing which failure domain the durability
   guarantee protects against, not durability-or-nothing.
2. **Does a write need to reach RAFT quorum (a network round trip)
   before being readable, or can a reader see it optimistically,
   straight from the leader's locally-applied state, before quorum ack
   completes?** This is the axis that actually determines
   write-to-readable latency, and it's different from `fsync`: even a
   fully in-memory, `fsync`-free RAFT group still pays a quorum
   round-trip if reads wait for commit. Genuinely near-zero
   write-to-readable latency likely wants optimistic local reads too,
   accepting the rare chance a value gets superseded or rolled back if
   that specific write later fails to actually reach quorum (leader
   failover, partition).

   **Decision (2026-12-17, ADR 0030):** the reference server does not
   read optimistically today. A write through consensus becomes
   readable on a member when that member applies the committed entry,
   so no read shows a consensus write that later fails to reach
   quorum. By default a read is a *local read*
   (`CONTEXT.md#local-read`): it answers from the serving member's
   own applied state and may be stale. A request asks for a stronger
   read with the `es-read-mode` header (`CONTEXT.md#read-mode`, ADR
   0033).
3. **When does the core forward a write to *other* subscribers
   (projectors, replicators, WebSocket clients) — optimistically
   before consensus, after quorum but before `fsync`'d durability, or
   only once fully durable?** This is distinct from axis 2, which is
   about the leader's own local read path; this axis is about when
   everyone else watching the topic gets told at all. Forwarding
   before consensus gets a subscriber the lowest possible latency but
   means a write that later fails to actually reach quorum was already
   delivered and acted on downstream; waiting for full durability
   before forwarding is the safe default for anything that can't
   tolerate ever notifying a subscriber about a write that gets undone.
   Same per-topic granularity as the other two axes, not a global
   setting.
4. **Does a projection write go through RAFT consensus at all?**
   (`consensus: required | bypass | optional`, per projection type,
   default `required`. Under `optional`, each write chooses with the
   request header `es-consensus: bypass | required`, and the type
   promises readers only what `bypass` promises; see
   `docs/adr/0024-optional-consensus-lets-each-write-choose.md`.) The
   first three axes all assume consensus happens and tune *how*; this
   one skips it, which is why it is its own axis rather than an
   extreme point on one of them. A bypassed write is the one
   stated exception to "all projection state is apply-visible"; the
   conditional-ordering guard (Projections) still orders it. The
   setting is fixed by the type's `topic.created`. A bypassed write
   still goes to the leader, which stamps it, stores it through the
   guard, and pushes the stored row to each follower outside the log,
   on a best-effort basis; the leader is the only writer, so MVCC is
   not needed. A follower that misses a push gets the row back at its
   next checkpoint install, which happens only when the leader has
   already discarded log entries that the follower still needs, and a
   leader change can lose rows that were not yet pushed. The row
   carries `es-consensus: bypass`. See
   `docs/adr/0010-topics-and-projection-types-are-one-concept.md` and
   `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`.

Axes 1-3 are orthogonal, so the interesting middle points matter as
much as the two extremes — quorum-acknowledged but not `fsync`'d
(durable against single-node failure, not against power loss) is a
reasonable default for plenty of non-financial data, not just a
stepping stone between "fast" and "safe." Axis 4 sits above them:
choosing `bypass` makes axes 2 and 3 moot for that projection type.

None of this reopens ordering: a topic's RAFT log still has a strict,
gap-free order (Deterministic ordering) regardless of durability
tier — order is about sequence, this is about survival and
read-timing, separate questions.

**For the tier demanding maximum correctness, "trust but verify"
applies to the storage engine itself, not just the deployment
target.** `ddab`'s verification tooling was framed as validating
whether a *target* honors `fsync`. For a bank-transaction-log-grade
topic specifically, the same discipline should extend to
second-guessing the storage engine's own correctness claims, not just
the OS/hardware beneath it — exactly the case where a BETA-labeled
engine (Turso, `fab8`) is the wrong choice regardless of its
cross-compilation advantages, and where running that verification
suite is an ongoing operational requirement, not a one-time pre-flight
check.

**Open, not yet resolved:**

- ~~Raw dials or named presets?~~ **Resolved in direction: both, and
  the dials mostly already exist — presets are compositions, not a
  separate thing to invent.** For the storage-engine-specific half of
  this (the `fsync`/journal axis), SQLite already exposes exactly this
  as granular pragmas: `synchronous` (OFF/NORMAL/FULL/EXTRA — NORMAL
  in WAL mode *is* the "durable against app crash, not power loss"
  middle tier this section calls out), `journal_mode`, and even the
  macOS dial `ddab`'s PAL discussion proposed building
  (`fullfsync`/`checkpoint_fullfsync`) — already implemented, not
  something to write ourselves, if SQLite is the pick. **Turso's
  current support is a real subset**, not the same set, per its own
  `COMPAT.md`: `synchronous` only supports OFF and FULL — NORMAL and
  EXTRA aren't implemented, meaning Turso can't currently express the
  middle tier this section says matters as much as the extremes.
  `fullfsync` is supported; `checkpoint_fullfsync`,
  `wal_autocheckpoint`, and `journal_size_limit` are not — meaning
  Turso today has no built-in way to bound its own WAL growth, in
  direct tension with this whole vision's anti-unbounded-growth
  stance. A concrete, dated data point for `fab8`'s BETA caution, not
  just an abstract one. The RAFT-side axis (quorum-ack-before-read) is
  not something either engine's pragmas touch at all — that dial is
  entirely event-sorcerer's own, layered above whichever storage
  engine is chosen, and still needs designing regardless of this
  finding.

<a name="durability-tier-per-projection-question"></a>
- Can durability tier differ between a topic and its own projections?
  E.g. a high-volume, low-durability "player movement" stream feeding
  a low-volume, high-durability "player currency" projection derived
  from it. Nothing here rules this out — TTL already works this way,
  independently per event type vs. per projection type — but it
  hasn't been stated as intentional until now.

<a name="per-subscription-ack-durability"></a>
- Per-**subscription** ack-durability is a distinct axis from the two
  above, confirmed while grilling `events-api`: the same topic can
  have consumers with wildly different tolerance for redelivery — a
  dashboard UI reprojecting current state doesn't care if a stale ack
  gets redelivered, a process that (say) injects water into a nuclear
  reactor in response to a delivered message very much does. Not a
  per-topic or per-projection knob — the same source topic can be read
  by consumers wanting opposite answers to "how durable does my own
  ack need to be" at the same time.
- Optimistic (pre-quorum) local reads need a defined rollback/
  visibility story for the rare case a locally-visible write fails to
  actually reach quorum — what does a reader observe when that
  happens? Still open for a future optimistic mode. The reference
  server has no such mode: a consensus write is readable only after
  its entry applies, which happens after commit (ADR 0030). A bypassed
  write is the exception, because the leader stores it without the log
  and a leader change can lose it
  (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`).
- The same rollback/visibility question extends to axis 3, one layer
  further out: a subscriber that received an optimistic,
  before-consensus notification for a write that later fails to reach
  quorum needs a defined story too — not just the local-reader case
  above. Not addressed here either.

### In-process projectors: native or WASM, inside or outside consensus

The strongest motivating case connects directly to Durability tiers,
above: a topic tuned for near-zero write-to-readable latency doesn't
actually deliver that end-to-end if the thing clients read (`GET
/topics/v1/...` on a projection type) is a projection that still waits
on an external projector's full network round trip (subscribe
delivery, compute, publishing the upsert back). For that tier to mean
anything to a client reading
projected state, projection updates need to happen without that hop —
which is what an in-process projector gives you.

**This whole section is an opt-in addition, not a replacement of the
default.** The baseline from Projections is unchanged: an ordinary
external, networked projector — any process, anywhere, including a
plain client (Client model's "Push + local projection" is exactly this
— a client subscribing and projecting, no different in kind from a
dedicated backend projector service) — subscribing and publishing
`projection-entry.upserted` events back over HTTP/WS. That remains the
right default for most projection
types, and needs none of what follows. Everything below is for the
minority of projection types that specifically want to skip the
network hop or need stronger-than-eventual consistency; every
"default" stated in this section (e.g. outside-consensus over
in-consensus) is a default *within that opt-in choice*, not a claim
that projectors in general should move in-process.

This decomposes into two genuinely independent choices, not one:
**what runs it** (native Rust, compiled in at build time, vs. WASM,
sandboxed and dynamically loadable) and **where it runs relative to
consensus** (inside RAFT's replicated state machine vs. outside it).
Every combination is a real, distinct point worth having: native
in-consensus for a single-tenant system wanting both raw speed and
strong consistency (e.g. a game server's authoritative match state);
native outside consensus for raw speed without the consistency cost
(e.g. the same game server's per-tick position updates); WASM outside
consensus for sandboxed, dynamically-deployable projector logic in a
shared/multi-tenant service (the case this section originally assumed
was the only one); WASM in-consensus when a multi-tenant service needs
*both* sandboxing and strong consistency for a specific projection
type. Nothing here forces a single system-wide answer — like TTL,
durability tier, and ordering scope elsewhere in this doc, this is
another per-projection-type choice.

<a name="placement-tiers"></a>

**Where it runs relative to consensus — three named placement tiers,
not two.** This matters given how much of this vision leans on RAFT's
own safety guarantees. Named descriptively rather than numbered, since
numbers alone carry no meaning to a reader who hasn't memorized the
mapping:

- **Atomic** — inside the replicated state machine, every replica
  re-executing. Every voting member independently runs the projector
  against the same committed entry and must reach byte-identical
  output — full determinism discipline. WASM helps more than native
  code here (no ambient syscalls unless the host imports them, and the
  WASM spec pins IEEE 754 float semantics precisely, avoiding
  cross-architecture float-determinism gotchas real distributed
  systems have hit historically), but native isn't ruled out if the
  projector is written to be deterministic on purpose. The host's own
  imports are where nondeterminism sneaks back in regardless of
  execution technology — a "give me the current time" host call breaks
  convergence; such inputs need to come from the committed event data
  itself. Named for what it actually buys over Durable-Relayed: the
  projection update happens as part of the *same* deterministic
  `apply()` that processes the triggering entry, not a subsequent,
  separately-committed step — so there's no window where the
  triggering event is committed but its derived state isn't yet. That
  atomicity, not just latency, is what rules this tier in for anything
  that can't tolerate such a gap (e.g. topic/projection-type metadata,
  per Observability, and the ongoing-purge row for
  `events.evict_immediately`). The purge row is Atomic so that no
  member holds a purge request without the record that drives it
  (`docs/adr/0008-chain-purge.md`).
- **Durable-Relayed** — leader computes once, replicates the result,
  not the computation. The middle tier: the group leader runs the
  projector a single time and appends the *output* (a projection
  delta) as an ordinary log entry every voting member just stores —
  no other replica ever re-executes anything. This gets full
  RAFT-level durability and consistency for the projection (survives
  leader failover, every replica converges) without requiring
  cross-replica determinism at all, since only one instance ever runs
  the code. Real costs: WASM or native execution now sits on (or just
  after) the leader's commit path, adding latency there specifically;
  and a leader crash mid-computation needs a retry story on failover
  (a new leader must know to redo the projection for events that
  committed but never got a result logged) — meaning, unlike Atomic,
  there's a real window where the triggering event is committed but
  its derived result isn't yet. This is the tier that makes "strong
  consistency for a specific projection" achievable without paying
  full cross-replica determinism discipline for *every* in-consensus
  projection.
- **External** — the projector runs outside consensus. Conceptually the
  same relationship an external projector already has to the log
  (consuming an already-committed, already-ordered event, computing a
  projection), just colocated in-process for latency instead of
  running as a separate networked process. No determinism requirement,
  no leader commit-path cost — at the price of the same per-replica
  eventual-consistency the system already tolerates for ordinary
  external projectors. The right default for most projection types;
  Atomic and Durable-Relayed exist for the ones that specifically need
  more. Only the projector's *computation* is outside consensus: the
  write it produces is an ordinary `projection-entry.upserted` event
  and goes through consensus by default, like any external projector's.
  Only a projection type that opts out (`consensus: bypass`, the fourth
  Durability tiers axis) skips consensus for the write itself.

Only Atomic and Durable-Relayed need new core mechanism — a way for a
leader (or every replica, for Atomic) to invoke a projector and have
the result participate in replication. **External needs nothing
new**: it's just an application using the callback API
`event-sorcerer-sdk` already needs for local/mobile consumers (Library
layering) — which is exactly why the mobile "native-code-via-SDK"
story from an earlier draft of this section was already, unknowingly,
describing External with native execution. ~~`api`'s own~~ The "current
health" projector (Observability) **(superseded, while re-grilling
`metrics-as-events-convention`: it lives in `event-sorcerer-sdk-metrics`,
not `api`; see
`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`)**, embedded in-process rather than looping
back over HTTP to itself (until the SDK has a subscription API, it
watches `last_applied` on `node.raft.metrics()` and pages with
`read_after`), is the
first concrete instance of this pattern and doubles as the reference
implementation for how any other `event-sorcerer-sdk` consumer hooks
in an external-but-embedded, native, in-process projector.

**What actually decides native vs. WASM: trust and deployment
flexibility, not platform.** An earlier version of this section split
native-vs-WASM along mobile-vs-server lines. That was the wrong axis.
The real questions are: do you trust the projector's author, and do
you need to load new projector logic at runtime without rebuilding the
host binary? Native Rust is compiled in at build time — strictly
faster and simpler than WASM when neither sandboxing nor dynamic
deployment is needed, which is always true for a single developer's
own trusted code (mobile happens to always be this, but so is a
single-tenant server run by an operator who trusts their own
projectors — the gaming-server case). WASM earns its overhead
specifically when a service needs to run projector logic from a party
it doesn't fully control (shared/multi-tenant hosting), or needs to
hot-load new logic without a redeploy. These needs are orthogonal to
mobile-vs-server and orthogonal to the consensus-placement axis above.

**The real risk native introduces: no sandbox at all.** A panic or
memory bug in a native projector isn't contained the way a WASM trap
is — it can take down the *entire instance's* participation in every
group it's a member of, not just the one projection that was buggy.
Acceptable, even correct, for trusted first-party code where the
operator owns the blast radius — but a deliberate trade to make, not a
default to fall into. This is sharper for Atomic/Durable-Relayed
placements than External, since a crash on the leader's commit path
affects every voting member waiting on that write, not just a local
read path.

**A clean simplification this produces: `105b` (projector-deployment
authz) turns out to be WASM-specific, not a general concern.** Native
projectors are compiled into the binary at build time — there's no
runtime "deploy a projector" API surface for them at all, so nothing
for event-sorcerer itself to authorize. That operation is ordinary
software release engineering, entirely outside this system's scope.
Only WASM's dynamic-loading capability creates an actual API surface
needing its own authz gate.

**Real WASM-specific advantages, still valid for the cases that want
it:**

- **Sandboxing as a security property.** Matters directly for the
  shared-multi-tenant-hosting model flagged as an open
  deployment-model question (`97ad`): untrusted or semi-trusted,
  customer-authored projector logic running in-process would be a
  severe risk as native code. WASM's memory-safe, capability-
  restricted sandbox (no arbitrary memory access, no syscalls beyond
  what the host explicitly imports, fuel/memory metering to bound a
  runaway or malicious module) is a defense-in-depth layer beyond
  authz alone — even an *authorized* but buggy or malicious module
  can't corrupt the host process.

<a name="wasmtime-jit-forbidden-on-ios"></a>
- **Cross-platform portability for the WASM case specifically — with
  one sharp exception to watch.** A single compiled WASM module runs
  identically across targets without per-platform native builds. But
  the *runtime* choice needs the same scrutiny given to the storage
  engine: `wasmtime`'s default backend JIT-compiles WASM to native
  code, and iOS prohibits runtime code generation except for Apple's
  own JIT — moot in practice since WASM is a server-side (`api`
  binary) capability here (mobile uses native, per the trust argument
  above), but worth remembering if that scoping ever changes (`3101`).

**Not something to build from scratch: `Extism` is purpose-built,
adoptable prior art** for the WASM case — a plugin-hosting framework
specifically designed for "let users write plugins in any language
that compiles to WASM, embed them safely in a host app," with a
defined host-function/import interface already worked out. Fastly's
Compute@Edge and Envoy's WASM filters are real production validation
of running untrusted-ish third-party logic, sandboxed, close to the
data, at scale.

**Secondary cost worth naming plainly, for both native and WASM:**
crash isolation and observability of an in-process failure are real,
additional engineering surface. WASM sandboxing contains the crash;
native doesn't (see above) — but *observability* (which projector
misbehaved, restarting just that one, seeing its logs) isn't solved by
sandboxing alone, and neither gets it for free the way an
independently-deployed external projector process does via ordinary
process supervision.

**This walks right up to, arguably past, an already-stated non-goal
(`7610`: no projection business logic inside the service) — for
Atomic and Durable-Relayed specifically, less so for External.** Worth
being honest about that rather than sliding past it. External (native
or WASM, outside consensus) is just an application using a public
callback API, no different in kind from any external consumer. Atomic
and Durable-Relayed are where the core gains real new capability — the
distinction that still holds: it's a *generic execution capability*
(a place to run externally-authored logic), not the core containing
hardcoded business logic, the same relationship a database has to
stored procedures or triggers. Real tension, not a clean non-issue,
and it carries an ongoing discipline risk worth watching rather than
resolving once: "just a generic plugin host" is exactly the kind of
boundary that tends to erode over time as more opinionated tooling
accretes around it.

Consistent with this doc's repeated pattern of a sensible default plus
escape hatches for what needs something different (`8245`, `c20b`) —
now with two independent escape-hatch axes instead of one conflated
choice.

<a name="group-scoped-topics"></a>
## Consistency and replication

**Reads are local reads by default, which promise no
linearizability.** (2026-12-17, ADR 0030.) A local read answers from the serving member's own
applied state (`CONTEXT.md#local-read`), so a follower, or a leader
that a newer leader has deposed without knowing yet, can return a
state older than the latest acknowledged write. For data written
through consensus, a read does promise two things:

- It does not show data that is later lost (ADR 0030 notes an open audit).
  A member applies an entry only after it commits.
- One client never sees data go backward: successive reads of a topic
  from the same member do not lose an entry that an earlier read
  showed.

Neither promise covers a bypassed write, which a leader change can
lose.

A client that needs more sends the `es-read-mode` request header
(`local`, `near-linear-redirect`, `linear-redirect`,
`linear-catchup`; `CONTEXT.md#read-mode`, ADR 0033). Every mode but
`local` covers writes through consensus only, so a
follower can lack a bypassed row in any mode.

**Every topic has exactly one authoritative writer: a group.**
(`8245`, resolved.) A group is a named collection of topics and their
projections, and an instance declares which groups it's a voting
member of at startup — group placement is a manual, operator-time
decision, not something the software manages automatically:

```
event-sorcerer \
  rafts={peer},{peer},{peer} \
  remote={other-instance-url},{other-instance-url}
```

The reference server spells `rafts=` as one `--group
<group-id>:<peer-url>,<peer-url>` per group (a bare `--group
<group-id>` is a single-member group), where each peer URL is that
peer's RAFT base mount and the server appends `/{group-id}`. The node
that creates a group carries `--bootstrap-group <group-id>`.

No identity is configured. An instance is known inside each group by
a member id that the group's storage records, and the reference
server mints a new one when that storage is fresh (`CONTEXT.md#member-identity`).

`rafts=` is the set of groups this instance holds a full replica of and
actively participates in (leader election, writes, checkpoints). One
instance can be a voting member of several otherwise-unrelated groups
at once — ordinary multi-raft, the same pattern a single TiKV or
CockroachDB node uses to serve many range-based shards concurrently.
That's what lets one topic needing global total order live in a
geography-spanning group while everything else on the same instance
sits in small local groups — the flexibility from the earlier
per-topic discussion, without the automatic placement-driver machinery
that makes unbounded per-topic multi-raft expensive at scale. It's
most of the simplicity of "one group per instance" and most of the
topology flexibility of "one group per topic," traded against manual
rather than automatic placement. `rafts=` is join-time config, not a
permanent description of the group — voting membership changes
dynamically afterward through a runtime admin operation, not a
restart (`7048`).

<a name="group-bootstrap-metadata-projections"></a>

**Group bootstrap is an atomic event bundle, confirmed while grilling
`metrics-as-events-convention`.** Once RAFT's own `initialize()` forms
the group (a different layer entirely from the events pipeline — group
membership, not group *content*), the group-topic already trivially
exists (Causal tracing/Carrying causal-tracing metadata over the
wire), so the very next thing that happens is submitting one atomic
bundle into it: ~~`group.created {id: group-id, name, rbac}` followed
by `topic.created` for whatever topics every group should always have
(e.g. its own metrics topic — see `metrics-as-events-convention`)~~, all
via the `atomic` bundle policy specifically, not `lenient` — ~~a group
existing with some of its standard topics missing would be a genuinely
broken, half-initialized state, not a case to tolerate partial
success on~~ **superseded, while re-grilling
`metrics-as-events-convention`: there are no standard topics a group
must have; the metrics topic is created by the emitter's first write
in each group**. `group.created` is the same `{entity}.created` pattern
already established for topics and projection types (its own id is the
group's own id; it gets its own Atomic-tier metadata projection for
name/RBAC) — a third instance of the same mechanism, not a new one.
No deterministic/reserved ids are needed anywhere in this sequence:
RAFT's own replication already gets every replica to agree on whatever
id the bootstrapping submitter picked, the same as any other committed
event, and ~~idempotent re-bootstrap (don't create a second metrics
topic on restart) is handled by checking topic-name uniqueness before
submitting, not by minting a predictable id~~.

**Superseded, while grilling `multi-group-instantiation-routing`: the
bundle's contents are operator-supplied, not a shape the server
knows.** `POST /cluster/{group}/init` takes the bundle as an optional
`multipart/x-es-bundle` body, decodes it with the existing codec and
submits it verbatim; `api` constructs no payloads. `name` became a
`group.configured {key, value}` entry, RBAC belongs to
Authentication and authorization, and no topic list is required at all
since a topic is effectively auto-created on first write — so what
goes in the bundle is per-deployment policy. The `atomic` policy still
applies, and the server still checks one thing: a `group.created`
part's `es-id` must be the group being created. See
`docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md`.

**Superseded, same grill: re-bootstrap idempotency needs no
uniqueness check.** The submit is gated on a successful
`initialize()`, and openraft refuses to initialize an
already-initialized group, so a restart never re-submits and the
bootstrap flag can stay in a deployment's config permanently.

<a name="only-two-streams-trivially-exist"></a>
**Only the group-topic and the global per-group event stream (Data
storage model) trivially exist — everything else bootstraps via this
same event bundle, with no other special-cased exception.** Those two
are structurally required by RAFT and event-sourcing directly (a RAFT
group needs a log; event-sourcing needs an event stream); nothing else
gets that status just for being foundational-*feeling*. In particular,
the topic-metadata registry itself (what `topic.created` populates)
isn't assumed to exist either. It self-registers in the same
bootstrap bundle with `topic.created { name: "es.topics",
asProjection: true, ttl, tombstoneTtl }`, the way any
other `asProjection: true` topic would (Core model > Projections). It
is special in one way: its name is reserved, and only the bootstrap
bundle can declare it
(`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`).

**Learners are intended to be fully supported, not deferred — but not
yet designed.** A learner replicates a group's log and checkpoints
without voting or counting toward quorum (useful for read-scaling, or
staging a new voter's catch-up before promotion). `rafts=` (`--group`)
today has no syntax for joining as a learner rather than a voting member; that's
an open gap, not a decision against learners. A learner is also
distinct from a `remote=` consumer below: a learner is a real member
receiving full log/checkpoint replication as part of the RAFT
protocol itself, where a `remote=` consumer isn't a member at all —
it's an ordinary subscriber at the topic/event level, ignorant of the
source's RAFT internals entirely.

`remote=` is the CLI form of the replicator relationship described
below: this instance subscribes to (mirrors) another instance's groups
without joining them — no vote, no write access, foreign events only.
(Naming still open between `remote`, echoing `git remote`, and
`foreign`, matching the term this doc already uses for the resulting
events. They needn't be the same word — one names the config
relationship, the other names what an event becomes once ingested.)

No instance writes into a group it isn't a member of. This single
invariant is what keeps the core simple — there is no multi-writer
conflict resolution, no cross-group consensus, and no fold-in
machinery anywhere in the service itself.

**Foreign, not synchronized.** Every event is native to the group
that produced it, or foreign — a replica of something produced
elsewhere. This isn't special-cased in the core (a foreign event is
published exactly like any other); it's called out because it rules
out a tempting but wrong mental model. A replicator is not
synchronizing group1 and group2 into one shared history — there is
no shared history to synchronize. It's a subscriber, same as any
projector, keeping its own copy of group1's view of the world.
Group2 never tries to *become* consistent with group1; it just holds
an opinion — continuously updated, always allowed to be stale or
behind — about what group1 published. That framing is what makes the
rest of this section's claims (no partition can block a write, no
retroactive reordering, replication lag is ordinary projector lag)
hold without qualification.

- **Intra-group.** Writes commit through a topic's group leader,
  replicate to its followers, and reads may lag slightly depending on
  which member serves them. Local quorum, local latency — the core
  doesn't do anything beyond group membership-awareness here at all.
- **Inter-group, via federation, not fold-in.** To make one group's
  topic available elsewhere, a **replicator** subscribes to it — over
  the exact same HTTP/WS subscription interface any external projector
  or client uses — and republishes each event into a *new, separate,
  local* topic in the target group (e.g. `group1.topic1` mirrored
  into `group2.topic-g1t1`). The replicated event keeps its original
  identity (same UUID) but gets a new *position* in the target topic's
  own local order — identity and position are different things, and
  only the latter changes on replication. It's tied back to its origin
  by its **Event provenance** (`es-positions`), not by a causal-tracing
  link — the entry records the source *position*, since there is no
  second event id to point at.
  This also simplifies replicator idempotency (`30ee`): since the UUID
  travels through unchanged, a replicator that crashes and retries
  republishes the identical UUID, which the target's dedup index
  catches as an ordinary duplicate — no deterministic-derivation scheme
  needed.

This means federation requires **zero group-awareness in the core
service.** A replicator is architecturally indistinguishable from any
other projector — it's just one whose output happens to be another
append-only topic instead of a projection. Falling out of this:

- No cross-group network partition can block a write. A partitioned
  link between two groups' instances stalls replication (the mirror
  topic stops advancing) but never blocks either group from accepting
  local publishes.
- No out-of-order redelivery problem exists. A mirror topic is a
  plain, independent, append-only stream fed by a subscription —
  there's no shared history to retroactively reorder, so a subscriber
  of the mirror never sees an event "inserted" behind ones it already
  consumed.
- A client wanting "the state of topic1 across every group" gets
  there the same way it gets any merged view: a projector subscribes
  to `topic1` plus every `topic-gNt1` mirror and reconciles them.
  Conflict resolution across groups is therefore ordinary projector
  logic, not a core concern — consistent with projection logic living
  entirely outside the service.
- A replicator is subject to the exact same discipline as any other
  projector: if it falls behind and the source topic's TTL evicts
  events it hasn't consumed yet, those events are permanently lost to
  the target group. This isn't a new failure mode — it's the general
  "projectors must stay ahead of TTL" rule, just applied to a
  projector whose job is cross-group mirroring (see TTL, above, and
  Open Questions).

"Single deployable application" still holds at the unit level: the
same binary is an instance that can be a group's RAFT node for one or
more topics, whether running standalone for dev, joining a group for
durability, or replicating to/from other groups. Multi-region
deployment (spanning physical locations) is topology and replicator
configuration — which topics get mirrored where, and which physical
locations a group's members happen to run in — not a different build
or a different core protocol.

<a name="no-global-order-across-peers"></a>
**What this trades away — and why that isn't actually optional.**
There is no system-guaranteed global total order across peers, and
this isn't a simplification chosen over a harder-but-possible
alternative: past a certain distance and relative velocity, a single
global order doesn't exist to guarantee.

The mundane case first, since it's the one operators actually hit:
two ordinary cloud groups with clocks a few hundred milliseconds
apart will report observation times that disagree about which of two
events came first, and a downstream group can stamp an event
*earlier* than the upstream it received it from. Nothing is broken
when that happens — there simply is no shared clock to appeal to, and
this is why Event provenance's timestamps are barred from being used
as an ordering key. The exotic case shows the same fact is structural
rather than an engineering shortfall. Take a
generation ship traveling toward Alpha Centauri at a meaningful
fraction of `c`. Earth and the ship each have a perfectly good local
order for their own events. But there is no fact of the matter about
whether some event on the ship happened "before" or "after" a
causally-unrelated event on Earth — special relativity makes
simultaneity frame-dependent for events like these, not merely hard to
measure. All either side can ever honestly claim is a receipt-order
relation: "we received the ship's event after our own event B," or
"the ship received Earth's event C after its own event D." That's
exactly what this architecture already produces for free — a foreign
event lands in the receiving peer's local topic at the position
corresponding to when it arrived, not some reconstructed notion of
when it "really" happened. Building a core primitive for true
cross-peer ordering wouldn't just be extra engineering effort; it
would be chasing something that provably doesn't exist once peers are
far/fast enough apart. Nearby peers (two cloud-hosted groups, a clinic
and its regional hub) never hit relativistic effects, but the same
structural fact holds regardless of distance: there is no privileged
global "now" to order against, only "when did I receive it." Use
cases that need strict cross-entity sequencing — the audit/ledger
case — need a policy for handling out-of-order or conflicting local
decisions after the fact (see Fog of war, below), the same way banks
handle overdrafts: the customer, not some global arbiter, is
responsible for knowing their own last-known balance when they act;
the bank's job is to have a reconciliation policy for when that
assumption turns out to be wrong, not to prevent the withdrawal from
ever being physically possible.

**This doesn't rule out a literal geography-spanning group, when that's
the right trade.** Nothing in the core requires a topic's group
membership to stay within one physical location — a topic can be
configured with RAFT voting members spread across every time zone, all
writes forwarded to one leader, and get genuine total ordering for that
topic's events, exactly as any single RAFT group provides. The cost is
real and well understood: every write waits on a round trip to a
distant quorum, and losing quorum reachability (a transoceanic link
down) stalls writes entirely rather than just delaying replication.
That's a legitimate choice for a topic that needs strict total order
badly enough to eat continent-spanning latency on every write —
federation-by-default isn't a claim that a geography-spanning group is
impossible, only that most topics won't want to pay for one. (It also
sidesteps fog of war for that topic entirely, in the CAP sense: a
voting member that can't reach quorum simply can't write, rather than writing
locally and discovering later it acted on stale state — consistency
traded for availability, in the same currency, for that topic
specifically.)

Where it stops being a matter of cost and becomes a matter of physics:
a geography-spanning group assumes every voting member can eventually
reach a live quorum and get an acknowledgment back within a tolerable
window.
That holds for "slow and expensive" (Earth's time zones — milliseconds
to a few hundred of latency). It doesn't hold once round-trip time is
measured in minutes, days, or years — a generation ship can't suspend
its own life-support decisions pending a quorum ack from Earth, any
more than New Orleans could have paused the battle to wait for the
Ghent-treaty ship. Past that point, forcing synchronous consensus
wouldn't just be slow, it would be incompatible with the thing that's
actually required (local write availability while disconnected) —
which is why federation, not a stretched-out group, is the only
workable answer there. The "impossible, not just hard" claim (`e974`)
is about that regime specifically, not about ordinary geography-
spanning latency.

## Edge and intermittent-connectivity deployments

A motivating scenario for this project: a clinic in an area with only
intermittent mobile connectivity (e.g. a public-health emergency
response setting) runs its own local instance, pushing its own events
upstream and pulling upstream history down whenever it happens to have
a connection, then going fully offline for hours or days between.

<a name="upstream-never-dials"></a>
Nothing above requires new architecture for this — it's the same
federation model from Consistency and replication, just at device
scale instead of datacenter scale. A clinic's laptop is an instance
exactly as much as a cloud deployment is — typically hosting a single,
raft-of-one group, since there's nothing else nearby to reach
consensus with — and it publishes a local topic and runs a replicator
against the upstream instance whenever a connection exists. Replication here is
bidirectional in effect but not in mechanism: the clinic is the only
side that can dial out (mobile data, NAT), so the clinic runs both
halves itself — a pull-style replicator subscribing to (mirroring) the
upstream's topics via `remote=`, and a push-style replicator that
subscribes to its *own* local topic and publishes those events into a
foreign-mirror topic hosted at the upstream. Both are just the clinic
acting as an ordinary outbound client of the upstream; the upstream
never needs to dial anyone (see `e961`).

<a name="clinic-ttls-must-span-disconnection"></a>
A long disconnection is an extreme case of the
replication-lag-vs-TTL condition already named as an open question,
which means upstream topics a clinic depends on need TTLs wide enough
to survive realistic field connectivity gaps — days, not minutes — a
concrete instance of the general per-event-type TTL requirement.

### Anticipated common topology

Not a claim about how deployments *are* distributed — nothing has
shipped — but the shape this design anticipates being common, worth
stating so the pieces above can be read against a concrete example:
many **Event apprentices** publishing into one group per **Region**,
with regions replicating to one another for disaster recovery.

Each hop wants a different provenance policy (Event provenance), which
is why the policy is per-hop rather than global:

- **apprentice → its regional group**: `mine-only`. An apprentice has
  nothing upstream to forward, and its own entry carries the one
  measurement only the client can observe — how long the event sat
  before the group ever saw it.
- **regional group → another region**: strip apprentice entries, keep
  the origin region's. Cross-region lag matters for disaster recovery;
  which individual client originated an event generally doesn't, and
  forwarding thousands of short-lived apprentice ids between regions
  is pure overhead.
- **a hub relaying high-volume events for near-realtime fan-out** (a
  massively-multiplayer game bouncing player updates off a regional
  group): provenance off entirely, via the topic's `none` store
  policy — the per-event write cost is exactly what such a topic
  cannot afford.

Note this uses **Region** in its geographic sense and **Group** for the
consensus unit, which are different things: one region hosts one group
here by choice, not by definition.

### 789f - Fog of war

Long disconnections raise a problem replication lag alone doesn't
cover. A clinic offline for a week may act on state that's since been
superseded upstream — the treaty-of-Ghent problem: the generals at New
Orleans fought a battle acting on the best information they had, only
for the mail packet to arrive two weeks later carrying a peace treaty
signed before the battle even started.

This system doesn't try to resolve that for the application, and
that's a deliberate boundary, not a gap: whether a locally-recorded
decision is actually invalidated by a since-arrived upstream event is
a domain-specific semantic judgment, not something the platform can or
should adjudicate. The platform's job stops at making the information
needed to detect it available — the causal-tracing links already
record what state an event was based on when it was made, and
catch-up delivery on reconnect surfaces everything that happened in
the meantime. Walking from "what I knew when I acted" to "what's true
now," and deciding what to do about the gap, is application work built
on primitives the core already provides. No dedicated "fog of war"
primitive is needed beyond that (see Non-goals).

## Data storage model

The deployment spread this needs to run on is unusually wide:
Kubernetes (behind a PVC), docker compose (a bind-mount or named
volume on one host), bare-metal laptops, and — per Edge and
intermittent-connectivity deployments — directly on phones and
tablets. That last category isn't just "another OS to build for." It
changes the storage question more than it first looks like it would.

<a name="mobile-process-lifecycle"></a>
**The mobile wrinkle is bigger than storage: it's process lifecycle.**
A phone or tablet can't run event-sorcerer as an independent,
always-alive OS daemon the way a laptop or server can. iOS in
particular suspends or kills backgrounded processes aggressively —
there's no keeping a persistent voting RAFT member alive in the
background indefinitely the way a datacenter node stays up. Android is
more permissive but trending the same direction (Doze, background
execution limits). Practically, this means event-sorcerer has to ship
as an embeddable library a host app links against, not a standalone
binary, on these platforms.

<a name="raft-of-one-is-a-local-log"></a>
That sounds like it threatens the whole "raft-of-one" edge-device
model from earlier — but it doesn't, and here's why: a single-voter
RAFT group has no one to heartbeat or hold leader elections with. It
degenerates to *a durable, ordered local log with a trivial, permanent
self-leader*. There's no continuous background liveness requirement at
all — only durable local writes when the app is active, plus
opportunistic connectivity-driven sync through the same `remote=`
push/pull mechanism already designed for exactly this case. A phone
being suspended between uses isn't a problem this needs to solve; it's
the expected steady state. Worth stating plainly since it wasn't
obvious going in.

**Embeddability requirements this implies for the storage layer:**

- A linkable library, not a server process — no separate storage
  daemon, no network hop to a colocated sidecar (which rules this out
  by the same logic that already ruled out Postgres/Kafka, just
  sharpened: on mobile there's no "sidecar container" to talk to in
  the first place).
- No raw block-device access — mobile sandboxes only expose ordinary
  file APIs to an app's private storage directory, so the engine can
  only assume standard buffered file I/O plus `fsync`, nothing lower-
  level.

<a name="storage-root-is-caller-supplied"></a>
- **The storage root is always a caller-supplied path, never
  discovered internally.** Every platform has a different convention
  for "where does an app's data live" (a k8s PVC mount, a docker
  volume path, `~/Library/Application Support`, an iOS/Android app
  sandbox directory obtained through host-app APIs the library has no
  access to). The library takes a path; whoever embeds it — an
  operator's config, or a host mobile app — is responsible for
  supplying the right one. This is already consistent with how
  `rafts=` is configured; it just needs to hold for
  storage too.

**This sharpens `fab8` (RAFT library and storage engine) rather than
resolving it.** Cross-compiling to iOS/Android targets should be
treated as a hard filter, not a nice-to-have: a pure-language (e.g.
pure-Rust) embedded engine has a far more tractable cross-compilation
story than one with a heavy C/C++ dependency (RocksDB specifically —
widely used and proven, but a large C++ codebase to cross-compile and
maintain toolchains for across every target here, on top of Rust's
own). Whether an engine's I/O strategy (buffered I/O, `mmap`, page
cache reliance) behaves well under a mobile OS's more aggressive
memory-pressure and process-eviction behavior is an empirical
question, not something to assume from server-side benchmarks alone.

**`fsync` durability is a per-target claim to verify, not assume.**
RAFT's safety proof depends on: once an entry is durably persisted and
acknowledged, it survives a crash. That has to hold across wildly
different storage stacks — datacenter NVMe, a k8s PV backed by network
storage (where `fsync` durability guarantees have historically had
real gaps and incidents industry-wide), a docker volume on whatever
driver a host happens to use, a laptop SSD surviving an abrupt power
loss, and a phone's flash storage under its own OS-managed wear
leveling. An `fsync` that silently doesn't mean "durable" breaks
RAFT's correctness in a way that's invisible until an actual crash —
this needs explicit validation per target, not an assumption that
"POSIX `fsync` means the same thing everywhere."

**Resource-constrained defaults, not just resource-rich ones.** A
phone's storage and memory budget is a small fraction of a server's,
shared with everything else on the device. TTL defaults for
mobile-hosted topics probably need to be more conservative than
cloud-region defaults, and whatever engine gets picked needs its
cache/memtable/buffer sizing to be configurable down to
phone-appropriate scale, not just tuned for server workloads by
default.

**A promising synthesis worth exploring, not yet a decision:** RAFT
already needs its own log-compaction-via-checkpoint mechanism (to
truncate the log and bring lagging/new members up to speed without
replaying from genesis — which nothing here assumes is possible
anyway). TTL-based event eviction is conceptually the same shape:
periodically producing a compacted, smaller state. These might be the
same underlying mechanism rather than two separate systems — though
their *triggers* differ (RAFT compacts based on log size/operational
concerns; TTL evicts based on per-event-type wall-clock expiry), so
"share the mechanism" doesn't mean "share the trigger." Worth
prototyping rather than deciding here.

**Collection-query filtering (`c2ed`) needs indexing built above
whatever raw engine is chosen, regardless of which one wins `fab8`.**
Embedded engines like `redb` or RocksDB are ordered key-value stores,
not query engines — filtering a projection type's collection by an
arbitrary field efficiently means event-sorcerer maintains its own
secondary indexes (e.g. `(field, value) -> entity id`) on the write
path, not something the underlying KV engine provides for free. This
is a design layer that exists no matter which engine gets picked.

**Revised: the raw event store and the projection store may
actually want different storage technologies, not just separate
namespaces in one.** This walks back the original claim here — see
`fab8` for why. SQLite's relational query/index support is a strong
enough fit for the projection store specifically (real secondary
indexes for `c2ed`'s collection queries, TTL eviction as a literal
indexed `DELETE`) that it may be worth the doubled
mobile-compilability/fsync-trust surface, while the raw high-volume
append-only event log remains a separate question with a different
performance shape.

Finally, two filesystem-correctness primitives any candidate engine
needs to already get right, since they're easy to miss in a hand-rolled
implementation: atomic rename (needed for crash-safe write-then-swap
patterns; should hold on all POSIX-ish targets including mobile, worth
explicit verification on Windows/NTFS) and directory `fsync` (durability
of a rename/create often requires fsyncing the *containing directory*,
not just the file — a classic, easy-to-miss correctness gap). A red
flag for any engine choice that gets these wrong; not something to
build from scratch if avoidable.

## Library layering: event-sorcerer-sdk, api, client-sdk

<a name="library-layering-three-crates"></a>
"Library, not server" implies a specific crate boundary, not just a
deployment nuance:

1. **`event-sorcerer-sdk`** — the actual engine: RAFT, storage,
   windowing/TTL, ordering, causal tracing, and the
   publish/subscribe/read operations, exposed as a direct in-process
   Rust API — function calls, plus callbacks for anything push-shaped
   (a new event arriving on a subscribed topic). No networking, no
   wire serialization for its own API surface (it still serializes for
   on-disk storage, per Data storage model). This is what a mobile
   host app links directly — no local HTTP server, no looping back
   over loopback just to talk to yourself in-process, which is both
   wasteful and friction-prone on iOS specifically.
2. **`api`** — a thin HTTP/WS shell around `event-sorcerer-sdk`, translating
   the wire protocol (`POST /events/v1/{group}`, `GET
   /topics/v1/{group}/{topic}[/entry/{id}]`, and the one multiplexed
   WebSocket per client at `GET /ws/v1`, which carries subscriptions and
   publishes for every group on the instance) into direct calls against
   it. This is "the
   event-sorcerer binary" as described
   everywhere else in this doc — for k8s/docker-compose/laptop-as-
   daemon deployments, `api` links `event-sorcerer-sdk` into *one*
   binary/process. Nothing here reintroduces a sidecar or a separate
   RAFT-holding process behind a gateway — "layer" means crate/build
   boundary, not a separate deployable, worth being explicit about
   since "a separate layer" could otherwise be misread as "a separate
   service."
3. **`client-sdk`** — the client side of `api`'s wire protocol, for
   anyone consuming a *remote* instance rather than embedding a local
   one. Its `Connection` is that one WebSocket, and each `Subscription`
   is tagged within it
   (`docs/adr/0012-one-multiplexed-websocket-per-client.md`).

<a name="replicator-is-a-client-sdk-consumer"></a>
**This reuses itself: the replicator is just a `client-sdk`
consumer.** The `remote=` push/pull replication behavior (Consistency
and replication) — subscribe here, publish there under a foreign
identity — doesn't need bespoke networking code; it's ordinary
application logic built on the exact same `client-sdk` any
third-party integrator would use. If `client-sdk` isn't good enough
for event-sorcerer's own replication needs, it isn't good enough for
anyone else's either, which keeps real pressure on it staying complete
and well-designed — the same eat-your-own-dog-food property `2054`'s
policy-docs-as-events idea had.

**The three-way split above misses a case, and it's the one most real
clients occupy: an apprentice is both.** An **Event apprentice**
embeds a local engine *and* consumes a remote instance, so
`client-sdk` is really two tiers over one shared surface — a thin wire
client with no local log, and an apprentice with a durable one. Since
"the replicator is just a `client-sdk` consumer" holds for apprentices
too, an apprentice is `event-sorcerer-sdk` plus a replicator in the
target language. That does *not* mean an engine per language: the
engine is bound rather than ported — native Rust via FFI wherever the
host allows it, WASM only for the browser's durable tier — because
durability and ordering bugs are silent and unrecoverable and belong
in exactly one implementation. See
`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`.

**A real secondary benefit: this makes deterministic simulation
testing of the core tractable.** Separating `event-sorcerer-sdk` from `api`
means the RAFT/storage/TTL logic can be exercised via mocked clock,
disk, and network transport against plain function calls, replaying
randomized fault scenarios without real sockets or disk I/O in the
way. Given how much of this vision leans on RAFT safety and `fsync`
durability actually holding (Data storage model), that testability is
a consequence of this layering worth calling out, not an incidental
nicety.

**Open, not yet resolved by the three-layer split:**

- **Where does RAFT's own peer wire protocol live?** `rafts=` traffic
  between members of the same group (AppendEntries and checkpoint
  installs to voters and learners alike; RequestVote among voters
  only) is a different trust boundary and traffic pattern than
  `api`'s client-facing HTTP/WS surface — most
  RAFT libraries (`openraft` included) define their own network trait
  and transport. Expected to be an internal detail of `event-sorcerer-sdk`
  (or a sibling crate it depends on), never exposed through `api`'s
  port/protocol — but that's a real fork worth deciding explicitly,
  not left implicit in "three layers."
- **Sync or async at the `event-sorcerer-sdk` boundary?** `api` almost
  certainly wants async (Tokio) for server-side concurrency at scale;
  a mobile host embedding `event-sorcerer-sdk` directly may not want a full
  async runtime running inside a battery/resource-constrained process.
  Whether `event-sorcerer-sdk` exposes a sync API (`api` doing its own async
  wrapping) or an async one (pushing runtime weight into every
  embedding context, mobile included) is a real fork, not a footnote.
- **Mobile FFI/callback threading model.** "Direct calls plus
  callbacks" crossing a Rust-to-Swift/Kotlin FFI boundary has
  well-trodden but nontrivial complexity: which thread callbacks fire
  on, ownership/lifetime of callback closures across the boundary,
  error propagation across languages. Tools like `uniffi` (proven in
  production via Firefox) exist specifically for this pattern — worth
  evaluating rather than hand-rolling bindings from scratch.
- **`client-sdk` scope: Rust-only, or multi-language?** ~~`client-sdk`
  (Rust) is a convenience for Rust consumers... other languages are
  additive, not load-bearing.~~ **Superseded, while grilling
  `client-sdk-crate`: multi-language is a real, near-term requirement,
  not speculative.** The admin UI needs client-side JavaScript talking
  to the wire protocol directly, so at minimum Rust + JavaScript are
  ~~both needed now~~ expected, with more languages likely later (no
  component needs the JavaScript client yet). The wire protocol
  itself (documented, versioned HTTP/WS) remains the actual
  interoperability boundary, usable by any language's stock HTTP/WS
  libraries — that part still holds — but "official SDKs are additive"
  undersold how soon this would actually matter. ~~Approach: generate
  each language's SDK from an LLM prompt against a shared spec, with
  hand-maintained acceptance tests the generated SDK must pass.~~
  **Superseded 2026-12-25:** SDK generation is dropped. The Rust client
  is hand-written. A JavaScript client does not exist yet; whoever builds
  the first web component that needs one writes it
  (`docs/adr/0035-htmx-renders-server-html-and-components-fetch-their-own-data.md`),
  using the Rust crate as the reference, with ordinary tests.
  Also settled: the wire-format codec (the `es-*` header/`multipart`
  encode-decode logic already flagged as needing to be shared between
  `client-sdk` and `api`) becomes its own fourth crate depended on by
  both, rather than duplicated — ~~`event-sorcerer-sdk` deliberately does
  not depend on it, staying wire-agnostic per its own existing design
  principle.~~ **Superseded, while re-grilling `client-sdk-crate`
  (2026-12-04):** the codec already lived in `event-sorcerer-sdk`, whose
  log entries are bundles, so it moved out into `event-sorcerer-wire`,
  and `event-sorcerer-sdk` and `client-sdk` depend on it (`api` uses it
  through `event-sorcerer-sdk`'s re-export). The
  wire crate depends on neither turso nor openraft, so a thin client
  compiles neither. The Rust thin client is the
  `event-sorcerer-client-sdk` crate.
- **`client-sdk`/`api` wire-protocol versioning.** If `client-sdk` is
  ever distributed independently of a specific `api` version (a
  third-party integrator on an older SDK talking to a newer server),
  the two need an explicit compatibility contract — a concrete
  instance of the still-deferred schema-evolution/versioning non-goal,
  not a new concern.

## Observability

`d97d`'s answer: metrics are just events, and the admin UI is just
another `client-sdk` consumer — not a special, privileged part of the
core. All three admin-UI views map onto capabilities this vision
already has, with no new backend mechanism required:

- **Tree-based tracing** is a UI-layer visualization of the
  causal-tracing links (Core model) — the data's already modeled,
  this is presentation.
- **Linear event history** is a topic subscribed to (or paged through)
  in RAFT-log order — the most basic thing this system already does.
- **Group topology with member health/metrics graphs** is a live
  view over a metrics topic plus a "current health" projection built
  from it, exactly like any other projection. **Placement, confirmed
  while grilling `metrics-as-events-convention`: External tier, not
  Durable-Relayed** — chosen over the stronger tier specifically to
  avoid building the leader-invokes-native-projector mechanism
  Durable-Relayed would require (not yet implemented anywhere), since
  nothing about "current health" needs that guarantee: the underlying
  metrics events are already durable (ordinary events, same as
  anything else), so the projection is trivially recomputable from
  history even if a projector's own local state is lost; and no
  operator response to a health signal (scaling in a learner replica,
  say) happens on a timescale where microseconds-vs-milliseconds could
  possibly matter. ~~Composed in `api` (not `event-sorcerer-sdk` itself),~~
  **Superseded, while re-grilling `metrics-as-events-convention`: the
  projector lives in `event-sorcerer-sdk-metrics`, beside the emitter,
  as a second opt-in piece, so that an alternative `api` still gets
  it; our `api` only starts it for each group it hosts and serves the
  projection through its ordinary routes (see
  `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`).**
  It runs in-process rather than looping back over HTTP (until the SDK
  has a subscription API, it watches `last_applied` on
  `node.raft.metrics()` and pages with `read_after`). Because it lives
  in a separate crate, `event-sorcerer-sdk` embedders who don't want
  metrics collection at all (avoiding its own measurement overhead)
  never pay for it, and this becomes the reference implementation for
  external-but-embedded native projectors generally (In-process
  projectors).

e982 - **Metrics as timeseries events, per group, not one shared global
topic.** The event shape is right — `{ topic: "metrics.samples",
raft-group-id, members-up, members-down, lag, ... }` — but each RAFT
group should publish into its *own* metrics topic rather than all
groups sharing one. A single shared metrics topic needs one
authoritative group hosting it that every other group's members must
reach to report in, which both creates a fleet-wide bottleneck and
makes that one group's health a single point of failure for *all*
observability — exactly the kind of centralization this architecture
otherwise avoids. Per-group topics keep each group's health
independently reportable, with the admin UI aggregating across them
the same way a client already aggregates multi-group mirrors
(Consistency and replication) — merging many sources is UI/projector
work, not a core concern, consistent throughout this doc.

**Confirmed and extended: a central viewer subscribing across many
independent groups is the same pattern one level up — a "poor man's
Datadog."** Worth being precise about one distinction, though: this
viewer doesn't need to *be* an event-sorcerer instance in the
`remote=` sense — it isn't joining anything, doesn't need its own RAFT
group, and doesn't need to mint new identities/links entries for
what it observes. It's a plain, stateless-if-it-wants-to-be
`client-sdk` consumer subscribing to N groups' metrics topics, a
strictly lighter relationship than instance-to-instance replication.

If it wants real historical dashboards (not just "what's live right
now"), it needs its own durable rollups, since source groups will
plausibly TTL their raw per-tick metrics aggressively short (per the
low-durability-tier point above). The clean way to get that: the
viewer runs its own projector(s) over the incoming multi-group
stream, producing durable, queryable, TTL'd rollup projections (hourly
averages per group, etc.) — which means the viewer is best modeled
as *another small instance of this same architecture*, not a bespoke
dashboard backend. The pattern is recursively self-similar: the same
topics/TTL/projections primitives that model one group's data also
model a whole fleet's observability data, one level up.

This also **partially softens (not resolves) the quorum-loss blind
spot** noted below: a group that's lost quorum can't self-report its
own failure, but a central viewer will notice that group's metrics
feed has simply gone silent past its expected cadence — an absence-
of-data signal that doesn't depend on the failing group's own write
path succeeding at all. That's real and free, but weaker than it
sounds: silence alone can't distinguish "lost quorum" from "network
partition between viewer and group" from "the whole group is down."
The out-of-band, non-quorum-gated healthcheck noted below still
carries the actual diagnostic detail; this just tells you *something*
is wrong, not *what*.

Same pattern gives a genuinely distinct, useful signal for the edge
case (Edge and intermittent-connectivity deployments): the viewer
seeing "clinic-laptop-47 hasn't reported in 6 hours" is meaningfully
different information from that device's own local health (which may
be perfectly fine, just disconnected) — connectivity-from-the-viewer's-
vantage-point and a peer's own internal health are two separate
signals, both useful, neither a substitute for the other.

**~~`event-sorcerer-sdk`~~ `event-sorcerer-sdk-metrics` emits, any `client-sdk` consumer (including the
admin UI) displays.** This is exactly the Library layering split
already established — ~~metrics generation belongs where the raft/
storage state actually lives (`event-sorcerer-sdk`)~~ **superseded,
while re-grilling `metrics-as-events-convention`: `event-sorcerer-sdk`
exposes the raft/storage state through its public API, and the separate
`event-sorcerer-sdk-metrics` crate implements emission, so embedders
that don't depend on it pay nothing at run time (see
`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`)** — and the admin UI is
just an ordinary, admin-scoped consumer of the public surface, the
same way the replicator is just an ordinary consumer of it. No
backdoor into the core needed. Admin-only visibility into group
topology/health is a natural, already-covered instance of the
existing per-topic authorization model (Authentication and
authorization) — restrict the metrics/health topics to admin-scoped
identities the same way any other topic gets restricted; nothing new
required there either.

**A good, concrete use case for `Durability tiers, per topic`:**
per-tick health/metrics events are a textbook example of data wanting
the low-durability, low-latency tier — losing an occasional health
tick is inconsequential, unlike a bank transaction, and metrics are
plausibly one of the highest-volume streams in the whole system if
emitted at fine granularity. Worth using as the running example for
that tier rather than treating it as a hypothetical.

**The real gap this doesn't solve: observability during total quorum
loss.** Metrics-as-events works cleanly for a *degraded but still
quorate* group (one voting member down, lag climbing) — it fails exactly when
an operator needs it most: a group that has lost quorum outright
cannot commit *anything*, including an event describing its own
unhealthy state. Self-hosted, consensus-gated observability is
structurally blind at the moment total failure happens. Real
distributed systems generally solve this with an out-of-band,
non-quorum-gated liveness signal per node (a plain healthcheck
endpoint that doesn't depend on consensus, the way etcd/Consul/k8s
itself expose one) — separate from the main event-sourced metrics
path, specifically so a broken consensus system remains observable
while it's broken. Not addressed by "metrics are just events" alone;
needs its own answer.

## API surface

<a name="api-surface-routes"></a>
Every route is versioned (`v1`) and scoped by `{group}`, since one
instance can host multiple groups (`8245`) and every route touching a
topic or projection needs to know which group's namespace it's
addressing — extended consistently here from the group-scoping the
projection routes below were specified with. The one exception is the
client WebSocket, `GET /ws/v1`: it serves every group that the
instance holds, so each message on it names its own group instead.

<a name="publish-assigns-raft-sequence"></a>
- **`POST /events/v1/{group}`** — publish one event, or an atomic
  bundle of several (see Atomic multi-event bundles, below), into a
  topic hosted by `{group}`. Caller supplies event kind, topic (always
  required — see Carrying causal-tracing metadata over the wire),
  payload, and identity (for idempotency); the service assigns the
  RAFT-log-ordered sequence. This is also how a projection is written
  (`projection-entry.upserted` / `.deleted`, Core model > Projections).
  <a name="publish-response"></a>The response is `multipart/mixed`,
  one part per submitted part, in order, each with an empty body and
  these headers: `es-id` (the submitted part's id); `es-outcome`
  (`applied`, `duplicate` or `rejected`); `es-reason` (why, on
  `rejected` only, percent-encoded since it is free text); and
  `es-positions`, a one-element array holding the part's full position.
  An `applied` part carries its position, whose two timestamps are both
  the leader's `es-ingested-at` stamp. The exception is an applied part
  of a kind that is never stored (a TTL chunk or an evict chunk, which
  runs its action and is discarded): no read can return anything at
  its position, so it carries none. A `rejected` part never
  does, including every part of an atomic bundle that rolled back. A
  `duplicate` part carries the *stored* copy's position, which the
  server reads back by id after the commit, so that racing duplicate
  submitters converge on one answer. Dedup is by `es-id` alone, so the
  stored copy may be in a different topic from the one the duplicate
  named, and the position names the stored copy's topic. The outer
  header `es-get-duplicate-position: false` skips that read and omits
  the position, which is also absent if the stored copy was evicted
  before the read. The status is 200 whenever the entry committed and
  its response could be built, even if some parts were rejected; a
  Gate 1 refusal is a 400, and nothing reaches the log.

<a name="write-events-read-topics"></a>
**You write events and read topics.** Writes are scoped to the group,
because one bundle can span topics; every plain-HTTP read is scoped to
one topic, under `/topics/v1`, whether that topic is an ordinary event
stream or a projection type
(`docs/adr/0010-topics-and-projection-types-are-one-concept.md`).
Subscribing, and publishing alongside it, happen on the client
WebSocket below, which is not scoped to a topic or a group. A topic's
sub-resources (`entry/{id}` and `entry/{id}/links`) have fixed names
after the topic segment, so they never compete with a topic name or an
id.

<a name="client-websocket"></a>
- **`GET /ws/v1`** (upgraded to WebSocket) — one connection per client
  per instance, carrying all of that client's subscriptions and, if it
  wants, its publishes, for every group that the instance holds
  (`docs/adr/0012-one-multiplexed-websocket-per-client.md`). Each
  binary message is one MIME document in the format that checkpoints
  already use (`docs/adr/0011-checkpoints-stream-as-mime-documents.md`),
  and control travels in reserved `es-meta-` headers (see Subscribing:
  WebSocket, cursors, and filtering, below). A subscription names a
  group and either one topic or the whole group, and is cursor-based.
  A `publish` document carries the same bundle as a `POST
  /events/v1/{group}` body and is answered with the same
  `multipart/mixed` response, so ack/nack and follow-on events go back
  over the connection that delivered the event (Event handlers).
  `POST /events/v1/{group}` stays, as a second way to publish. On a
  projection type, a subscription streams the current rows and then
  each upsert, delete or `left-view` (Subscribing, below).
- **`GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}`** — point-lookup one
  event by id, plain HTTP (no WebSocket upgrade), for a client that
  just wants a single fetch — walking `es-links` one hop at a time,
  say — rather than a subscription. `GET` returns the full envelope
  (`es-*` headers plus raw body, the same shape a single-event `POST`
  or subscribe delivery already uses); `HEAD` returns the same headers
  with no body, for a caller that only needs the metadata (an
  event-stream viewer rendering summary cards before lazily fetching
  bodies on demand). `404` if the event doesn't exist, whether never
  published or already TTL-evicted.
- **`GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}/links[/{key}]`**
  — the events that link to `{id}` through `es-links`, under any key or
  under `{key}` alone, as a `multipart/mixed` bundle in position order,
  with one part per link to that event: a source that links under two
  keys appears twice, once with each `es-link-key`. Each part is the
  linking event's full envelope plus `es-link-key`, the key it matched
  under (percent-encoded, since a link key is free text). The linking
  events may be in any topic. Zero results is an
  empty bundle; `404` if `{topic}` does not hold `{id}`, as for the
  point lookup.
- **`GET`/`HEAD /topics/v1/{group}/{topic}`** (no `/entry/{id}`) — the
  topic's own path, for a bounded *range* instead of one event:
  `?since=`/`?until=`/`?length=`, the same bounds that a WebSocket
  subscription takes. Returns a `multipart/mixed` bundle (one part
  per event in range — full envelope for `GET`, headers-only for
  `HEAD`), composing three already-established mechanisms (bounding
  params, `multipart/mixed`, the `GET`/`HEAD` distinction) rather than
  adding new wire vocabulary. Plain HTTP, not a WebSocket upgrade —
  deliberately not a replacement for a bounded WebSocket subscription;
  this is for a client that wants a one-shot page and is done (a
  `curl` call from a shell script, say), where a subscription is for a
  client that wants history *then* a seamless transition into live
  tailing on one continuous connection. Both are legitimate, serving
  different intents, not redundant with each other.
- **`PUT /projections/v1/{group}/{type}/{id}`** — ~~external projectors
  write derived entity state~~ **removed: projection writes are now
  ordinary `POST /events/v1/{group}` traffic** (`es-event-kind:
  projection-entry.upserted`/`projection-entry.deleted`, Core model >
  Projections) — no separate route exists.
- c2ed - **`GET /topics/v1/{group}/{topic}[/entry/{id}]`** on a
  projection type (formerly `GET /projections/v1/{group}/{type}[/{id}]`;
  `/projections/v1` is dropped) — read projected entities. With
  `/entry/{id}`: one entry — no selector means the full denormalized
  entry, a selector (header or query param, see below) means a sparse
  fieldset instead. Without `/entry/{id}`: a *collection* of that
  type, filtered by a query in the default query language (the `q` or
  `gql` parameter, see Entry query language, below), with the same
  field-selection mechanism applying per entry returned.

Both reads support optional response shaping: a client can request a
subset of fields instead of the whole entry, selectable via either an
`Accept`-style header or a query parameter — whichever fits the
caller's tooling better (query param wins if both are given, since
it's the more visible/debuggable choice for a `curl`-and-share
workflow). No selector at all means "give me the whole entry."

This resolves `c745` (REST vs. GraphQL): the answer is both, but not
*full* GraphQL. Every projected entity is already a fully denormalized,
self-contained projection — that's the projector's whole job — so by the
time a client reads one there's no relationship graph left to
traverse. What survives of "GraphQL" here is just its selection-set
syntax, repurposed for two narrow jobs: picking a subset of fields off
one entity, and filtering a collection of one entity type. There's no
resolver graph, no cross-type joins, no N+1 problem, because there's
nothing to resolve — consistent with the existing non-goal of no
ad-hoc cross-projection querying (`3a49`). Standing up a full GraphQL
server (typed schema, resolvers, introspection) would be solving a
problem this data model doesn't have.

The caveat: this only holds if projectors actually embed everything a
consumer needs into one entity. A projector that instead stores a
reference/ID to another entity type — to avoid duplicating something
large, or something with a different TTL — reintroduces exactly the
cross-type traversal this system doesn't resolve in one request.
That's the existing non-goal (`3a49`) doing its job, not an oversight,
but it does mean "assemble one genuinely self-contained entity,
duplication and TTL-misalignment included" is a hard requirement for
projector authors, not an incidental nicety.

Collection filtering also means the storage engine needs to support
querying a type's collection by field, which folds into the
already-open storage-engine question (`fab8`) rather than being a new
concern on its own. (A narrow, trust-scoped exception to the no-joins
default exists — see In-process BFF plugins, below.)

### Entry query language: filtering and field selection

An event and a projection row are both an *entry*: one item in a topic.
The query language therefore has one root field, `entries`, for
collection filtering, field selection and subscribe filters alike.

The reference implementation is the standalone crate
`event-sorcerer-query-graphql`, which parses a query and evaluates it
against one JSON entry. It does not depend on `api`, the SDK, the
wire crate or the RAFT layer, so a fork of `api` can use another
language instead
(`docs/adr/0028-query-filter-grammar-is-a-graphql-subset.md`). The
query parameter names `q` and `gql` below are the default
implementation's, not the API's. The API's own names (`since`,
`until`, `length`, `after`) stay reserved. The `api` side is described
under **The API side**, below.

**Two forms.** `?q=` takes the text after the root field name, parsed
as `entries` followed by that text:

- `?q=(where: {status: "open"}) { id name }` filters and selects.
- `?q={ id name }` selects only.
- `?q=(where: {status: "open"})` filters only.

`?gql=` takes a full document, `{ entries(where: {status: "open"}) {
id name } }`, restricted for now to what `q` can express. A subscribe
filter uses the same two forms. A single-entry read takes a selection
set only. GraphQL names are `[_A-Za-z][_0-9A-Za-z]*`, so a query
names `es_event_kind`, never `es-event-kind` (see **What a query
sees**, below).

**Filtering.** `where:` takes an object. A bare `{status: "open"}` means
`_eq`, and several keys in one object mean AND. The operators are
`_eq`, `_neq`, `_gt`, `_gte`, `_lt`, `_lte`, `_in`, `_nin`,
`_is_null`, `_and`, `_or` and `_not`. Comparisons are against
constants only: a string, number or boolean. A nested object recurses,
for `where` and for selection alike. A key that repeats within one
object is rejected. A missing field counts as `null`. A condition is
true, false or unknown, as in SQL: a missing field under any operator
other than `_is_null`, and any type mismatch, is unknown, and `_not`
of unknown is unknown. `_and` and `_or` follow the usual rules (false
and unknown is false, true or unknown is true), and only true
matches. So `_is_null: true` matches a missing field, and
`{a: {_not: {_eq: 9}}}` does not. `_like` and `_regex` are deferred
(`issues/issue-01a27a91-746c-7637-a946-d2c2d11f2207-query-filter-like-and-regex-operators.md`),
as are field references and arithmetic
(`issues/issue-01a27ab3-5c20-7a41-9d38-0e6b1f7c4a52-query-filter-field-references-and-arithmetic.md`).

**Arrays use explicit quantifiers.** `_some`, `_every` and `_none` each
take a filter when the array holds objects, or a comparison when it
holds scalars, and `_size` takes a comparison on the length. On an
empty array `_every` and `_none` are true and `_some` is false. A
plain comparison on an array field is a type mismatch, and there is
no indexing. Selection applies its sub-selection to each element of
an array, and an array of scalars is selectable whole. A consumer
that stores simulation results may carry `samples: [{id: 1, length: 3, dx: [0, 1, 0], dy: [0,
0.25, 1]}, ...]`, and `{ samples { id dx dy } }` returns those three
fields of every sample.

**Aggregates.** `_max`, `_min`, `_sum` and `_avg` apply to an array of
numbers and take a comparison. The aggregate of an empty array is
`null`, which never matches. `(where: {absDisplacement: {_max: {_gt:
0.25}}})` finds entries whose largest displacement exceeds 0.25, which
is `length / 100` for a length of 25. The caller computes that
constant, or the producer stores a derived field such as
`absDisplacement`.

**A type mismatch is a warning, not an error.** Comparing `_gt: 2`
with a string is unknown, so it never matches (not even under `_not`),
and the response says so. The query
implementation returns a list of warnings (the field path and what
mismatched) and knows no header name. The `api` layer writes each as
an `es-query-warning` header. Every HTTP response and every WebSocket
message is a MIME document, so the same header serves both. A query
that is invalid (an unknown operator, a `where` that is not an
object, a syntax error, or a limit exceeded) is rejected before any
entry is evaluated.

**Limits on untrusted queries**, enforced when the query is parsed:
the text is at most 8 KiB, nesting is at most 8 levels deep, one
`where` has at most 64 operators, and an `_in` or `_nin` list has at
most 1,000 values.

**The API side.** `api` knows no query language. It defines a trait,
`QueryLanguage`, whose `build_query` takes a request's raw query string
(what follows `?` on a read, or the `es-meta-query` header of a
WebSocket `subscribe`) and returns no query, a compiled query, or a
refusal. The compiled query has `matches` and `select`, each of which
returns its result and a list of warning texts. The implementation
finds and decodes its own parameters, so `q` and `gql` belong to the
default one. The default implementation is a thin adapter to
`event-sorcerer-query-graphql`, behind the cargo feature `query-graphql`
(on by default). A fork that turns the feature off does not compile the
GraphQL parser, and passes its own `QueryLanguage` to
`routes::router_with_query_language`, which `main` calls with
`query::default_query_language()`. The API's own parameters are
reserved: an implementation ignores them, and the routes never reject a
parameter only because they do not know it, since it may belong to the
implementation. A bad query is a `400` before any entry is evaluated,
or an `error` with code `rejected` on a WebSocket `subscribe`, whichever
language is installed.

- A **collection read** (`GET /topics/v1/{group}/{topic}`) keeps the
  entries that match, and replaces each one's body with the selection,
  as JSON with `Content-Type: application/json`. Their other headers
  are unchanged. `length` and `after` bound what is read before the
  filter runs, so a filtered page can hold fewer than `length` entries.
- A **single-entry read** applies the selection only. A filter on it is
  a `400`.
- Each distinct warning is one `es-query-warning` header
  (percent-encoded, at most 32, then one header that counts the rest) on
  an HTTP response, and on each WebSocket document that carries an
  entry. A WebSocket subscription cannot report the warnings of an event
  that it does not deliver.

**What a query sees.** A query is evaluated against one JSON object per
entry: the entry's envelope headers, each as a string (`es-event-kind`,
`es-id`, `content-type`, and so on), and, when the body is a JSON
object, the body's fields. A body that is not a JSON object adds no
fields. GraphQL names cannot hold a hyphen, so every key at every depth
(inside arrays too) has each `-` replaced by `_` and nothing else:
`es-event-kind` is `es_event_kind` and `content-type` is
`content_type`. The mapping is the same for header names and for
projection field names, and selected output uses the mapped names.
Two keys of one object can map to the same name, such as `a-b` and
`a_b`, or a body field `es_id` and the header `es-id`. The query then
sees neither: it treats both as missing, and the response carries an
`es-query-warning` that names the keys and where they are.

### In-process BFF plugins: ad-hoc read composition, opt-in and trust-scoped

The non-goal above (`3a49`) is about the network-facing API's *default*
contract — no ad-hoc joins for arbitrary remote clients, because that
would turn the service into a general query engine and reopen the
redaction-ordering guarantees (Authentication and authorization) for
results that don't correspond to any single authz-scoped projection
type. That default holds unchanged. But it's specifically a constraint
on the client-facing wire protocol, not a claim that the projection
store itself is incapable of more — the projection store *is* a real
relational engine (`turso_core`, per Data storage model and `fab8`),
so the ability to join across projection types already exists
underneath, simply unused by the default API.

**Opt-in exception: a trusted, in-process "BFF plugin" may run
ad-hoc, read-only (`SELECT`-only) queries directly against the
projection store, joining across projection types.** This reuses the
exact execution model already established for In-process projectors,
above — native or WASM, running in-process, chosen by the same
trust/deployment-flexibility question (do you trust the plugin's
author, do you need to hot-load it without a rebuild) — just applied
to reads instead of writes. Like in-process projectors, this is opt-in
and doesn't change the default: an ordinary remote client still only
ever sees the narrow `GET`/field-selection surface described above;
the BFF plugin is something an operator deploys alongside the service,
in the same trust domain, to serve its own admin UI or internal
tooling.

**The motivation isn't only ergonomic — it's also a latency
optimization, for the same use cases In-process projectors and
Durability tiers already motivate.** A multiplayer game backend
wanting one joined read across several projection types (say, a
player's position, inventory, and match state — plausibly three
separate projection types with different durability/TTL tiers) would
otherwise need the client to fan out multiple `GET`s and join
client-side, paying the same network-hop cost In-process projectors
exists to avoid on the write side. A BFF plugin gives that same
in-process, zero-network-hop benefit on the read side, for the
minority of read shapes that specifically need it — without requiring
every projection type it touches to be pre-joined by a projector into
one denormalized entity just to serve one latency-sensitive read.

**Why `SELECT`-only, and why this doesn't reopen `3a49`/`c745` for the
general case:**

- **Front-end-driven, not general-purpose.** A BFF plugin exists to
  compose one specific presentation shape for one specific consumer —
  the same sense the acronym implies (Backend-*For*-Frontend). That's
  a narrower justification than trust alone: "trusted" answers *is
  this safe to run*, but front-end-driven answers *why doesn't this
  reopen `3a49` in principle, not merely in practice* — a BFF plugin
  is never a general cross-domain query surface available to whichever
  caller wants one; it's scoped to the one presentation need it was
  written for, structurally bounded in the same way a projection type
  is bounded to whatever one projector chose to denormalize, just
  composed at read-time instead of write-time.
- **Read-only.** A BFF plugin composes an ad-hoc, one-off response for
  whoever called it — it never produces a new persisted projection
  other consumers rely on. The "a projection must be a fully
  self-contained, denormalized entity" discipline (`3a49`, above)
  still applies to anything that becomes a *projection type* other
  clients read; a BFF plugin's joined result isn't one of those — it's
  ephemeral, request-scoped composition, closer to a stored procedure
  than to a new read API.
- **Trust-scoped, not client-facing.** Like native in-process
  projectors, a BFF plugin is code the operator wrote or explicitly
  deployed, running in the same process/trust boundary as the
  projection store — not a capability exposed to arbitrary remote
  callers. It doesn't automatically inherit the field-level
  JWT-claims redaction pipeline (Authentication and authorization) the
  standard `GET` path uses, since that pipeline is built around one
  self-contained entity from one authz-scoped projection type, not an
  arbitrary join; a BFF plugin is responsible for whatever authz story
  its own endpoint needs, the same way a native in-process projector
  is trusted not to corrupt state rather than being sandboxed against
  it.

**Open, not yet resolved:**

- What does a BFF plugin's own API surface/route look like, and how
  does an operator deploy/register one — the same "no runtime deploy
  API for native code, WASM needs its own authz gate" split as
  In-process projectors, or something new specific to reads?
- ~~Does this hold up once the projection store's engine question
  (`fab8`) is actually decided?~~ **Resolved, and it holds:** `fab8`
  landed on `turso_core` (a SQLite-compatible, genuinely relational
  engine, not an ordered-KV store like `redb`) for the log, event
  stream, and projections alike — so the real joins this section
  depends on aren't hypothetical, they're the engine actually in use.
- Whether a BFF plugin needs its own crash-isolation/observability
  story, the same open concern already named for in-process projectors
  generally.

### Carrying causal-tracing metadata over the wire

The causal-tracing links (Causal tracing) and other per-event metadata
(identity, kind, topic) need a concrete wire encoding, not just a
conceptual model. **Chosen approach: carry this as headers — HTTP
headers, and the equivalent framing on a WebSocket subscribe
connection — not as a JSON envelope wrapping the payload.** This keeps
the request/response body as the caller's raw payload bytes, with
nothing to unwrap on the way in or re-wrap on the way out — the same
header names apply whether the transport is a REST call or a
WebSocket frame.

**Header namespace: every event-sorcerer-specific header is prefixed
`es-`**, distinguishing it from standard HTTP/MIME headers appearing
in the same request or part (`Content-Type`, `Content-Length`). Not
the generic `X-` convention — RFC 6648 deprecated that specifically
for signaling "unstandardized," which isn't the goal here; this is
ordinary project-specific namespacing, chosen short over
`event-sorcerer-` given how much repeated per-header overhead a
many-part bundle on a high-volume topic could otherwise accumulate.

<a name="durations"></a>
**Durations are ISO 8601 strings, and never is an explicit `null`.**
Every user-facing duration is written the same way: topic bodies
(`ttl`, `tombstoneTtl`), the `es-ttl` and `es-governing-ttl` headers,
group configuration (`governing-ttl`, `unstored-part-retention`,
`raft-timeouts`), CLI
flags and their environment variables (`--heartbeat-interval`,
`--ws-until-grace`, `EVENT_SORCERER_HEARTBEAT_INTERVAL`), and benchmark
settings. `PT30S` is thirty seconds and `P1DT12H` is a day and a half.
The accepted subset is:

- `W` (seven days), `D` (exactly 24 hours), then `T` with `H`, `M`
  (minutes, only after the `T`) and `S`, in that order. At least one
  component is required, and there is no sign.
- Years and months (`P1Y`, `P1M`) are rejected with an error that says
  so, because their length depends on a calendar. Write `P30D` for
  roughly a month. A duration is elapsed time from a timestamp, so a
  day of exactly 24 hours has no daylight-saving ambiguity.
- A fraction is allowed on the seconds component only, with `.` as the
  separator, down to a millisecond (`PT0.5S`). A finer fraction
  (`PT0.0005S`) is an error and is never rounded, because timestamps and
  stored durations are integer milliseconds.
- "Never" is not a duration. Where a value can mean never, it is
  written as an explicit `null`: JSON `null` in a body, and the literal
  text `null` in a header, flag or environment variable. A missing
  value is an error, with two exceptions: a `topic.changed` without
  `tombstoneTtl` leaves the topic's tombstone TTL as it is, and a group
  configuration key that was never set has no value. (Relaxing this to accept an absent value
  later would break nobody; tightening it would.) A TTL is at most one
  thousand years, which in effect is never; write `null` for that.
- Group configuration `unstored-part-retention` takes a duration but
  no `null`.
- Group configuration `raft-timeouts` takes `null` or an object of
  three durations. Its `null` does not mean never: it means "use the
  host's flags".

`docs/adr/0026-durations-are-iso-8601-and-never-is-null.md` records the
decision. Timestamps are not durations and stay integer milliseconds
since the Unix epoch.

<a name="publish-header-set"></a>
**Concrete header set, as settled by grilling `events-api`:**

- `es-event-kind` — e.g. `topic.created`, or an application-defined
  kind.

<a name="es-id-is-created-entity-id"></a>
- `es-id` — the event's own opaque identity (idempotency/dedup key);
  for a `{entity}.created`-kind event, also the created entity's own id
  (see Causal tracing).

<a name="group-topic-closes-bootstrap-loop"></a>
- `es-topic` — which topic this event publishes into. **Always
  required, never absent.** A group's own id is its own topic (the
  group-topic), which trivially exists the moment the group does —
  that's what control-plane events (`topic.created`, `topic.renamed`,
  and their projection-type equivalents) publish into, closing what
  would otherwise be a chicken-and-egg bootstrapping problem for
  creating the very first topic.
- `es-links` — **one header, JSON-object-valued**, not one header per
  link name: `es-links: {"physical": "...", "logical": "...", "actor":
  "..."}`, each key independently optional
  (omit the key, or omit the whole header, if there are no links at
  all). Chosen over one-header-per-link-name specifically because
  link names are open-ended/application-definable (the
  `audit`/`billing` examples in Causal tracing), and HTTP header
  *names* only tolerate a narrow token charset — an arbitrary link
  name can't safely become part of a header name without its own
  escaping scheme. A JSON object's keys don't have that problem:
  arbitrary Unicode travels natively via `\uXXXX` escaping, and
  serializing with non-ASCII escaped keeps the whole header value pure
  ASCII, so `es-links` needs no separate percent-encoding pass.
- `es-positions` — **one header, JSON-array-valued**: the provenance
  set (see Event provenance). Each element is `{group, index, part,
  topic, observed-at, group-observed-at}`, all fields required; Gate 1
  rejects a part with an element that lacks one, or has one of the
  wrong type. `index` and `part` are non-negative integers, and both
  timestamps are integer milliseconds. A copy's own
  entry is server-appended at publication, never supplied by the
  caller — the log index does not exist until the entry is appended.
- `es-hop-count` — integer, counting forwards from `0`; makes
  provenance stripping detectable (see Event provenance).
- `es-ttl` — the requested retention, from this event's ingestion, as
  an ISO 8601 duration (see [Durations](#durations)) such as `PT1H`, or
  the text `null` for "no request". It is **required** on every event
  part except a projection write, which must not carry it. A missing
  `es-ttl` is an error, not a default, so that a caller says what it
  means. `null` counts as *infinity* rather than as zero, so an event
  that asks for nothing takes the group's
  governing ceiling. The stored `delete_after` is
  `ingestion_time + min(requested, governing)`; shorter per-event
  retentions are honoured and only longer ones are clamped, so a
  metrics topic wanting an hour under a 90-day ceiling gets an hour.
- `body` — the caller's raw payload bytes, untouched by any of the
  above.

Two caller-set headers are accepted on the **outer message only**,
each `true` or `false`. Gate 1 rejects either one on a part, or with
any other value, so that a caller who thinks they set it finds out:

- `es-atomic` (default `true`) — whether one rejected part rolls back
  the whole bundle (see Atomic multi-event bundles).
- `es-get-duplicate-position` (default `true`) — whether the publish
  response looks up and reports the stored copy's position for a
  `duplicate` part (see the publish route under API surface). It
  shapes only the response; `apply()` ignores it.

Two further headers exist on the **outer message only**, and are
server-assigned rather than caller-supplied — a caller sending either
is rejected at Gate 1 rather than having it silently overwritten:

- `es-ingested-at` — the leader's single clock reading, stamped after
  Gate 1 and before the bundle is re-encoded, so the replicated bytes
  carry it. (Gate 1 runs against exactly what the caller sent, which is
  why the stamp lands after it rather than before.) Every member
  derives `delete_after` from this rather than reading its own clock,
  and an eviction chunk reads its cutoff from it for the same reason
  (`docs/adr/0005-log-driven-ttl-eviction.md`).
- `es-governing-ttl` — the group's governing TTL ceiling as an ISO 8601
  duration, or the text `null` for no ceiling. The leader always stamps
  it, and a bundle that arrives without it is rejected: a missing value
  is an error, not "unlimited". The leader reads it from the
  `governing-ttl` key of the group configuration (an ISO 8601 duration
  or `null`; a group that has not set the key has no ceiling and gets
  `null`) (set by a
  `group.configured` event) and stamps it, rather than each member
  reading it at apply time, because the clamp above happens at apply
  time and members consulting their own copy could compute different
  retentions for the same event.

**One concrete pitfall to guard against from day one: header values
must be percent-encoded whenever they carry arbitrary free text.** Any
free-text field allowed to travel as a header (an event's
human-readable description, say) can contain non-ASCII characters —
emoji, accented characters, non-Latin scripts — and raw UTF-8 bytes in
an HTTP header are either rejected outright or silently mangled by
common HTTP client libraries. Every producer of such headers needs to
percent-encode the value before sending, and every consumer needs to
decode it on receipt; this needs to be a shared encode/decode helper
used on both sides of the wire (`client-sdk` and `api`), not left to
each caller to remember individually. Notably, none of the headers
above actually need this today — `es-event-kind`/`es-id`/`es-topic`
are always structurally simple ASCII values, and `es-links` gets its
escaping for free from JSON's `\uXXXX` handling — so this pitfall
matters the moment a *future* header carries genuine free text, not
for anything currently in this list.

### Subscribing: WebSocket, cursors, and filtering

**WebSocket, not Server-Sent Events, despite subscribe traffic being
mostly one-directional.** SSE was seriously considered — it's simpler
than WS and a natural fit for a server-to-client-only stream — but two
requirements it structurally can't meet ruled it out: ack/nack (Event
handlers) needs to travel the *same* connection as delivery, not a
separate call, and SSE has no client-to-server channel at all; and SSE
is UTF-8-text-only, with no binary frame type, so payloads would need
base64 encoding (~33% overhead, plus encode/decode cost) purely to fit
the transport — an asymmetry against `POST`'s raw-bytes body that
WebSocket's binary frames avoid entirely.

<a name="one-websocket-per-client"></a>
**One WebSocket per client carries every subscription**, not one
connection per topic: `GET /ws/v1` (upgraded to WebSocket). The
connection is scoped to the instance, and each subscription on it is
tagged with an id that the client chooses and names a group and either
one topic or the whole group. In order of weight, the reasons are:
fewer connections for proxies and firewalls at customer sites to
throttle or drop; delivery across topics in group-log order from one
cursor; fewer handshakes and authorization checks; and the `client-sdk`
shape of one `Connection` with many `Subscription`s. Leaving room under
the browser's cap on WebSockets is a supporting reason
(`docs/adr/0012-one-multiplexed-websocket-per-client.md`). Ordering and
cursors stay per group; nothing promises an order between groups. A
request naming a group that the instance does not hold gets an `error`
for that request alone, and the connection stays open. Forwarding to
another instance is not part of this.

**Subscriptions are opt-in.** Connecting delivers nothing. A client
receives only events from the subscriptions it opened, after each one's
cursor, and only after the event commits and is applied. A publisher
sees its own events only if it is subscribed to them.

**Cursor-based, not push-only: `es-meta-since={log_index}`.** A
subscription streams everything after `since` first, then moves to live
delivery, all over the same connection. The cursor is a position in the
group log, not in the topic, so a topic subscriber's cursor moves past
events of other topics too. History is read lazily, a page at a time,
only as fast as the socket takes it, and a `caught-up` document marks
where history ends and the live tail begins. The live tail is driven by
`last_applied` moving in openraft's metrics: openraft only orders and
applies log entries, so the server then reads the store from each
subscription's cursor. This is what "catch-up on reconnect" (Fog of
war) actually is: a client remembers the `es-meta-log-index` and
`es-meta-part` of the last event it saw, and subscribes again with them
as `es-meta-since` and `es-meta-since-part`. `since` alone skips the
rest of that entry. Every `events` subscription also names its
**consumer** in `es-meta-consumer`, and without `es-meta-since` it
starts after the position that the consumer's acks have set in
`es.consumers`, or at the start of the log when it has none. So a
client that acks what it handles resumes where it left off without
storing its own position. Delivery is at least once.

**Optional bounding: `es-meta-until={log_index}`,
`es-meta-until={iso-timestamp}`, `es-meta-length={n}`.** Without any of
these, a subscription stays open indefinitely (history, then live).
With one or more, the server sends `end` for that subscription once the
bound is reached — useful for a one-shot bounded read (the admin UI's
Linear event history view paging through a fixed window). If more than
one bound is given, whichever is reached first ends the subscription.
`length` counts delivered events, and an index `until` is inclusive. The
connection stays open after `end`, and a client can end a subscription
early with `unsubscribe`, which is also answered with `end`.

<a name="time-until-ends"></a>
**A time `until` ends at the first event past it, or at a deadline.**
The subscription ends at the first event ingested after `until`, or
when the clock of the server that holds the subscription passes `until`
plus a grace period (`--ws-until-grace`, `PT5S` by default),
whichever comes first. At the deadline, the server reads once more, at
least up to the `last_applied` of that moment, sends the events
ingested at or before `until`, and then sends `end`. Without the
deadline, a subscription on a quiet topic would never end. The grace
period exists because `es-ingested-at` is the leader's clock reading,
taken before the entry commits: a timer at `until` itself would drop an
entry that is still going through consensus, or one stamped by a leader
whose clock runs behind the clock of the server that holds the
subscription. An entry that takes longer than the grace period, or a
larger clock difference, can still be missed. `PT0S` turns the grace
period off
(`docs/adr/0012-one-multiplexed-websocket-per-client.md#time-until-deadline`).

**A slow subscriber is dropped, not buffered without bound.** Beyond
TCP there is no flow control. A subscription that falls more than a
configured number of events behind (`--subscription-lag-limit`) after
`caught-up` gets an `error` with code `lagged`, and only that
subscription is dropped. The error carries a position
(`es-meta-log-index` and `es-meta-part`): that of the last event
delivered or, if none was, where the subscription started. The client
subscribes again with those values as `es-meta-since` and
`es-meta-since-part`, because the last event delivered can be partway
through a multi-part entry. The position is absent only when the
subscription started at the start of the log and delivered nothing; the
client then subscribes again without a `since`. Lag is measured only
when a read returns a full page of 64 events, so a subscription fewer
than 64 events behind
is never dropped, whatever the limit. A shared read-ahead
for many subscribers to one topic is left out, because turso's page
cache and the OS file cache already absorb repeated reads.

**Which events a subscription delivers is decided by a delivery stage
that belongs to that subscription.** A stage sees committed events in
log order, with the clock, and may pass, drop or hold them, moving the
cursor past every event it is offered, so an event that it holds or
drops is not read again. It never reorders or invents events:
inventing events is a projector's job. Two stages exist: one delivers a
single topic, the other the whole group. A third batches, as below.
Stages are internal, not a public plugin interface.

<a name="batched-delivery"></a>
**Batched delivery: a subscriber can ask for fewer events.** A
publisher may put `es-compaction-key` on an event, and a newer event with
the same topic, `es-event-kind` and key supersedes an older one
(`docs/adr/0036-publishers-name-what-supersedes-with-es-compaction-key.md`).
An `events` subscription with `es-meta-interval: <ISO duration>`, for a
topic or a whole group, gets batches: the server collects events for the
interval, drops the superseded ones, sends the rest in log order, and
starts again
(`docs/adr/0037-superseded-events-are-dropped-from-batches.md`). The log
keeps every event, and this has no connection to Compact. An event
without a key is never superseded. An event that the subscription's query
leaves out supersedes nothing, and an event that is due to expire before
an older one does not supersede it.

`es-meta-history` is `compacted` (the default) or `full`. `compacted`
treats the whole history as one batch that is sent before `caught-up`.
`full` sends the history as it is, and batching starts after `caught-up`.
The server bounds the size of a batch and sends a full one early, so even
a compacted history can carry a key more than once. While one batch is
being sent, the next is collected. A slow batching subscriber is dropped
with `lagged` only when the next batch is full, the last is still being
sent, and the subscriber is more than `--subscription-lag-limit` events
behind after `caught-up`. An interval too long to add to the clock never comes due, so
such a batch is sent only when it is full, or at `caught-up` or `until`.
`es-meta-length` counts the events sent, and an `until` sends
the held batch before `end`. A client that resubscribes from the last
position that it received loses no key. A `projections` subscription
cannot be batched.

`es-meta-since` also takes an ISO timestamp (from the first event
ingested at or after it), an ISO duration (that far back from now) or
`now` (no history), with or without batching.

**Filtering reuses the Projections API's selection-set syntax
(`c745`), not a new grammar**: a subscription's filter is the same
GraphQL-selection-set-derived expression (`entries(where:
{es_event_kind: "foo"})`) that the default query language's `q` and
`gql` parameters take for collection filtering on `GET
/topics/v1/{group}/{topic}`. One filter-expression implementation
serves both read paths; the grammar is specified in Entry query
language, above, and not duplicated here.

A `subscribe` carries its query in `es-meta-query`: the same raw query
string that follows `?` on a read (`q=%28where%3A%20...`), which the
installed query language reads its own parameters from. The header name
mentions no language. It applies to the history and to the live stream,
for events and for projection types. A query that the language refuses
ends the request with an `error` of code `rejected`. On an events
subscription, an event that does not match is not sent. It moves the
cursor, and does not count against `es-meta-length`. A selection
replaces each delivered body with JSON. Each delivered document carries
an `es-query-warning` header for each warning from evaluating it.

<a name="expiry-notices"></a>
**An events subscription can ask to hear of expiry.** With
`es-meta-expiries: true`, the server sends an `event-expired` document
for each event of the subscription's topic, or group, that a TTL chunk
expires: the event's `es-id`, `es-topic`, `es-meta-log-index` and
`es-meta-part`. The notice is never recorded. Each member sends it to
its own subscribers when it applies the chunk, and nothing is replayed
to a subscriber that was away, so it is best-effort. It ignores
`es-meta-query` and the subscription's bounds
(`docs/adr/0034-event-expiry-notices-are-ephemeral.md`).

<a name="projection-type-subscription"></a>
**Subscribing to a projection type delivers current state, not
history.** A projection type is a topic, so a `subscribe` that names
it works the same way, with two differences: it says
`es-meta-kind: projections`
(`docs/adr/0017-a-subscribe-states-its-kind.md`), and what flows is
different. An applied `projection-entry.upserted` replaces a row in
`{type}_projections` and leaves no `es_events` row
(Core model > Projections), so there is no upsert history to page
through with `since`. The subscriber first receives the type's
current rows, then `projection-entry.upserted` and
`projection-entry.deleted` from the live apply tail. A subscriber that
falls behind receives the current rows again, not every intermediate
upsert. A `current-rows` document starts every pass of the current
rows, the first one included, and `caught-up` ends it. The rows in
between replace the subscriber's copy by mark and sweep: on
`current-rows` the client marks every row it holds as unconfirmed but
keeps showing them, every upsert confirms its row, including one that
the client skips because its `es-source-index` is lower; a delete
removes its row; and on `caught-up` the client drops every row still
unconfirmed. So a row deleted while the subscriber was behind is gone
after the resend. If the subscriber falls behind during a pass, the
server starts a new pass with another `current-rows`, and the pass
that was cut short gets no `caught-up`.

<a name="left-view"></a>
**A filter on a projection subscription is compared before and after
each write.** It applies to the initial rows and to the live stream.
For each upsert, the server checks the stored row before the write and
the new row after it against the filter:

- the new row matches — the server sends `projection-entry.upserted`,
  whether or not the old row matched (there is no `.entered-view`);
- the old row matched and the new row does not — the server sends
  `projection-entry.left-view`;
- neither matches — the server sends nothing.

A delete has no new row, so the server checks only the old row: if it
matched, the server sends `projection-entry.deleted`; if it did not,
the server sends nothing.

The live feed of writes carries the new row only, so the server does
not read the old row back. Each filtered subscription instead keeps
the ids of the rows that it has sent as upserts and not since sent as
`left-view` or `deleted`, and "the old row matched" means that the id
is in that set. A pass of current rows that starts again empties the
set, because that pass sends only the rows that match.

`projection-entry.left-view` is a **delivery-only** kind: the server
creates it for each subscriber it applies to, it is never written to
the log, and `apply()` never sees it. It is not a synthetic `.deleted`,
because the entity still exists, and it is not called `.hidden`,
because that reads as redaction or an authorization denial. Filtering
is never a security boundary: which rows an identity may see at all is
row-level read authorization, which runs before filtering
(`issue-01a22ae3-...-row-level-projection-read-authz.md`).

<a name="websocket-wire-format"></a>
**Wire shape: one MIME document per binary WebSocket message, in both
directions, not JSON.** Each message is byte-for-byte a document of the
format that checkpoints stream in
(`docs/adr/0011-checkpoints-stream-as-mime-documents.md`), with its
`Content-Length`, so one parser reads checkpoints, socket traffic, and
`POST` and `GET` bodies. There are no text messages, because a text
message must be valid UTF-8 and event bodies can be arbitrary bytes;
browser dev tools can still show the headers by displaying a binary
message as UTF-8. Control travels in headers under the reserved
`es-meta-` prefix, which published parts may not carry: `es-meta-op`
names the operation, `es-meta-sub` and `es-meta-req` carry the
subscription id and publish request id that the client chose,
`es-meta-group` and `es-meta-topic` say what a request is for,
`es-meta-kind` (`events` or `projections`, required on every
`subscribe`) says whether a subscription wants events or a projection
type's rows, `es-meta-consumer` (required on every `events`
subscription) names the consumer it reads as, and `es-meta-since`
(with `es-meta-since-part` to start partway through an entry),
`es-meta-until` and `es-meta-length` bound a subscription, and
`es-meta-query` carries its filter and selection.

- **The client sends** `subscribe` (no `es-meta-topic` means the whole
  group, and needs `es-meta-kind: events`), `unsubscribe`, and
  `publish`, whose headers and body are what a
  `POST /events/v1/{group}` request carries, limited to
  `--max-bundle-bytes` or, when that flag is not given, to the largest
  of the groups' default limits.
- **The server sends** one document per delivered event: the event's
  envelope headers (`es-event-kind`, `es-id`, `es-topic`, `es-links`,
  `es-positions` ending in the event's own position, and
  `es-hop-count`), the bookkeeping that a checkpoint carries
  (`es-meta-log-index`, `es-meta-part`, `es-meta-ingested-at`,
  `es-meta-delete-after`), and `es-meta-sub`, then the raw, untouched
  payload as the body. It also sends `published` (the `POST` response
  body, for one `es-meta-req`), `caught-up`, `end`, and `error`, which
  carries `es-meta-code` and a text message and ends only the
  subscription or request it names. On a projection subscription it
  also sends `current-rows` before each pass of the current rows,
  `subscribed` when a subscription opens after its consistency check,
  `redirect` when another member should serve the subscription, and
  `event-expired` to an events subscription that asked for it.

### Atomic multi-event bundles: `multipart/mixed`, ack/nack as an event

**Publishing more than one event atomically — and acking an event with
follow-ons attached (Event handlers) — are the same primitive: a
bundle of one or more event parts, submitted as `Content-Type:
multipart/mixed`.** This holds over both transports identically: the
exact same bytes are valid as a `POST` request body or as the body of a
`publish` document on the WebSocket, so one parser/generator
implementation serves both, with no divergence between "the `POST`
format" and "the WebSocket format." A single event never needs the `multipart` wrapper at all —
that's purely additive once there's more than one part to bundle, so
the common case (one event) stays exactly as already specified.

**Each event's own headers (`es-event-kind`, `es-id`, `es-topic`,
`es-links`) become that part's MIME headers**, and each part's body is
its raw payload, untouched — MIME parts carry binary content natively,
so this doesn't reopen the base64 problem SSE would have caused.

<a name="bundle-is-itself-an-event"></a>
~~**A bundle is itself an event, referable from its own parts' `es-links`
— which is what lets a delivered event be traced back to physically
arriving as part of a bundle, with no new link type needed.** The
bundle gets its own `es-id` (via headers on the outer, non-part
message), publishes into the group-topic (matching how `topic.created`
and other control-plane events already live there), and each nested
part's `physical` link (Causal tracing) points at the bundle's own id
— the bundle *is* "this exact request/response pair," which is
precisely what `physical` was already defined to mean. The bundle's
own id also serves as a query/audit handle independent of any single
part — "what happened to bundle X" — separate from each part's own
`es-id`, which already makes every part independently idempotent/
retry-safe on its own (resending an entire bundle after a timeout is
safe without a separate bundle-level dedup key, since each part's own
`ON CONFLICT DO NOTHING` handles it).~~

**Superseded, while grilling `event-bundle-mechanism`: a bundle is not
an event and has no identity of its own.** It has an *address* —
`(group, index)` — and an address is all that is needed to say "what
arrived together," so the own-`es-id`-published-into-the-group-topic
step is retired: it briefly existed and the address makes it
unnecessary. Each part's `physical` link points at that address, and
the audit handle ("what happened to bundle X") is the address too.
Recorded in `CONTEXT.md`'s **Bundle** entry (`CONTEXT.md#bundle-has-address-not-identity`),
which is now the definition of record.

**Ack/nack is just a part with `es-event-kind: ack` or `nack` — not a
separate message shape.** A bare ack/nack with no follow-ons is a
single event (no `multipart` wrapper needed); an ack/nack with
follow-ons is a bundle whose first part is the ack/nack event and
whose remaining parts are the follow-on events, referencing the acked
event via an `es-links` entry (e.g. `acks`) rather than a dedicated
field. Whether an ack/nack this simple (no follow-ons) needs to be
durably published at all, or can update a subscription's cursor
projection directly, is a **tunable, per-subscription durability-tier
choice** (Durability tiers) — an ack bundled with follow-ons has no
such choice, since the follow-ons are real domain events that must be
durable and ordered regardless.

**Acks live on the reserved per-group topic `es.acks`, not on the
acked event's topic** (`docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`).
`ack` and `nack` are system kinds. Gate 1 accepts them only on
`es.acks` and accepts nothing else there, so a subscriber to the acked
event's topic never receives the ack, and a handler that acks
everything it receives cannot ack its own acks. The follow-ons in the
bundle stay on their own topics. An ack names the event it acks in
its required `acks` link, and the **consumer** that sent it in the
required header `es-consumer`.
`apply()` raises that consumer's row in the reserved projection type
`es.consumers` to the acked event's position; a nack does not move it
(`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`).

**Demuxing a bundle is governed by two independent, orthogonal knobs —
not one combined policy** (matching this vision's existing practice of
decomposing tradeoffs into orthogonal axes rather than one conflated
choice, e.g. Durability tiers' four axes):

<a name="bundle-atomicity-atomic-or-lenient"></a>
- **Atomicity: `atomic` or `lenient` (default).** `lenient` demuxes
  each part independently — a dedup conflict on one part (it already
  landed from an earlier partial attempt) just no-ops that part while
  the rest of the bundle proceeds, the same behavior a lone duplicate
  event already gets. `atomic` wraps the whole bundle's demux in one
  transaction, committed only if every part succeeds — for callers
  with a genuine cross-event invariant (a paired debit/credit, say)
  where landing only some of the events is worse than landing none.
  Because an atomic commit is genuinely all-or-nothing, a bundle can
  never end up half-landed after one `apply()` pass — a retry after a
  rollback starts clean, with nothing to dedup-conflict against.
- **Failure routing: `drop`, `dlq`, or a synthetic failure event.**
  What happens to whatever doesn't land — silently nothing beyond
  `raft_events` itself; routed into a dead-letter topic (needing no
  new mechanism at all, since a DLQ is just a different demux
  destination than originally intended); or a synthetic event (e.g.
  `bundle.rejected`) carrying diagnostic detail, published wherever the
  caller's own monitoring watches.

## Client model

Three ways to consume projected state, and all three should stay
supported:

- **Pull**: `GET` a projection directly when a client just needs
  current state and doesn't care about staying live.
- **Push + local projection**: `GET` an initial projection, then
  subscribe over the client's WebSocket and run the same kind of
  projector logic locally to stay continuously up to date — the same
  subscription mechanism external projectors use, just consumed
  client-side.
- **Projection subscription**: subscribe to the projection type
  itself and receive its current rows, then each upsert, delete or
  `left-view` as the server applies writes (Subscribing, above). The
  client runs no projector. Push + local projection stays the choice
  when a client needs the source events or the projector logic itself
  — working offline, optimistic updates, or a projection the server
  does not keep.

<a name="client-holds-one-connection"></a>
**A client holds one WebSocket per instance, whatever it consumes.**
Every subscription that a client opens, for any topic or projection
type in any group that the instance holds, shares that one connection,
and the client can publish on it too
(`docs/adr/0012-one-multiplexed-websocket-per-client.md`). A browser tab
that follows four topics therefore uses one socket, not four. Plain
`GET` reads and `POST` publishes stay available beside it for a client
that does not want a connection at all.

<a name="publishes-run-in-order"></a>
**Publishes on one connection run one at a time, so they commit in the
order sent.** A client that needs more throughput can bundle events
into one publish (one round trip, and atomic), open another connection
(with no ordering between connections), or use `POST
/events/v1/{group}`, which runs requests in parallel and does not order
them. Network round-trip time bounds the throughput in every case. A
possible later optimization is to hand publishes to raft in order
without waiting for each one to commit
(`docs/adr/0012-one-multiplexed-websocket-per-client.md`).

## Event handlers: ack, nack, and atomic follow-on events

Subscribers don't just read the event stream — many of them need to
react to a delivered event by publishing more events, and that
reaction needs to be atomic with acknowledging the event that
triggered it, not a separate follow-up call that could succeed or fail
independently. (The concrete wire realization — ack/nack as an
ordinary event, follow-ons as a `multipart/mixed` bundle, sent back
over the same WebSocket connection that delivered the original event —
is in Atomic multi-event bundles, above; this section is the
conceptual contract that wire shape exists to serve.)

**Both ack and nack may carry follow-on events, appended atomically
with the acknowledgment itself.** When a subscriber processes an event
and acks it, it can attach zero or more events to publish as part of
that same ack — committed together, not as an ack followed by a
separate publish call. The same holds for nack: a handler that can't
process an event as-is can still atomically emit compensating or
diagnostic events alongside the nack (a rejection event, a
retry-scheduling event), rather than choosing between "nack silently"
and "nack, then hope a follow-up publish also lands."

This is what lets an event handler be written as a pure function —
`event -> (ack | nack, [follow-on events])` — with no external
transaction coordination needed to keep "I handled this" and "here's
what handling it produced" consistent. Two consequences fall out:

- **State machines become ordinary handlers.** A subscriber needs no
  bespoke sequencing logic to move a state machine forward; each step
  is just "on this event, ack it and emit the event(s) representing
  the next state," using the same atomic ack-plus-emit primitive
  throughout.
- **Fork/join composition needs no separate mechanism.** A handler can
  react to one event by emitting a "join" event representing work
  that's now pending, and — separately, potentially much later — a
  different event's handler can emit a "finished" event for that same
  join. The join is satisfied once both exist, linked by nothing more
  than ordinary events and the causal-tracing links (Causal
  tracing). No dedicated saga/process-manager primitive is needed in
  the core; this composes entirely out of atomic ack-plus-emit plus
  existing lineage tracking.

This is a property of the subscribe/ack contract itself (API surface),
not of projections specifically — it applies equally to an external
projector, a replicator (Consistency and replication), or a plain
client running Client model's push-consumer pattern. It also doesn't
reopen the no-in-core-business-logic non-goal: the core's job is only
to make ack/nack-plus-emit atomic, not to decide what any handler
emits.

<a name="nack-redelivery-follow-on-idempotency"></a>
**Open, not yet resolved:** if a nack triggers redelivery (the
subscriber sees the same event again later), and the handler emitted
follow-on events atomically with that earlier nack, does the retry
risk re-emitting those same follow-on events? A handler that emits on
both ack and nack needs some idempotency discipline on the follow-on
side too — likely the same event-identity/dedup mechanism the core
already uses for ordinary publishes (Deterministic ordering: UUID as
opaque identity, decoupled from order), letting a retried handler
safely re-emit an event under the same UUID it used on the first,
failed attempt — but this hasn't been worked through in detail.

## Authentication and authorization

<a name="authn-authz-design"></a>
`3b25` bundled three concerns of very different urgency. Auth/authz
can't stay deferred the way the other two can — every enterprise-grade
claim implicitly promises "and only the right identities can do
things," even for a single-tenant deployment. Splitting it: auth/authz
is addressed here; multi-tenancy is addressed separately below, since
its urgency depends on a deployment-model decision this vision hasn't
made yet; schema evolution/versioning stays deferred as a data-model
concern, not a security one.

**Identity classes.** The API surface and the `rafts=`/`remote=` model
produce several distinct kinds of caller, each needing to be
identified differently: human/application clients (publish, subscribe,
read projections); external projectors (publishing projection writes — a
malicious or buggy one corrupts derived state everyone else reads as
truth); peer instances within a RAFT group (`rafts=` — an unauthorized
joiner is an availability/quorum risk, not just a data risk); and
remote consumers/pushers (`remote=`, both directions per `e961`).

**Authenticate outside, authorize inside.** Verifying *who* someone is
(validating a token, cert, or signature) is commodity work, best
delegated rather than reimplemented: mTLS for peer/RAFT/remote
traffic, OIDC/API-key/bearer tokens via a fronting proxy for
clients — the core doesn't own credential storage or signature
verification, it trusts a verified identity handed to it. Deciding
*what* a verified identity may do stays in the core, because it's tied
to concepts a generic proxy can't know about (a "topic," a "projection
type"), and it stops at the granularity the architecture already has,
not finer:

- **Publish**: identity X may publish event type T into topic Y.
- **Subscribe**: identity X may subscribe to topic Y — checked again
  for pushed foreign-replica writes into a mirror topic, not just
  pulls (`e961`).
- **Projection write**: identity X may publish
  `projection-entry.upserted` / `.deleted` into projection type P. The
  same single-authoritative-writer invariant topics already have, one
  layer up — a small, defined set of authorized identities per
  projection type (not necessarily one physical process; horizontally
  scaled projector replicas can share a role), not "anyone who can
  reach the endpoint."
- **RAFT membership**: identity X may join group G as a voting member.
  This is what has to actually gate the runtime membership-change
  operation `7048` needed — an unauthorized joiner isn't just a data
  problem, it's a quorum problem. Learners need their own authz gate
  too, once designed, for a different reason: a learner gets a full
  replica of the group's data without touching quorum at all, so the
  risk there is data exposure, not availability — worth not
  overlooking just because learners can't disrupt consensus.

**Minimal implementation, confirmed while grilling
`minimal-admin-scoped-authz`.** "Authenticate outside, authorize
inside" is realized concretely as: `event-sorcerer-sdk` defines a
`SecurityContext` type (a flat set of opaque role strings, for now) and
depends on an injected trait, `fn(bearer_token) -> SecurityContext`,
that it calls itself — resolving once per request and threading the
single resolved value through the whole call stack, not re-resolving
partway through (re-resolving mid-stack risks two calls to the same
function disagreeing if the underlying mapping changes between them,
a real correctness hazard, not just redundant work). `api` supplies the
concrete implementation — today, a dumb, literal `bearer-token ->
roles` map loaded from a YAML file for development purposes; a real
implementation (JWT signature verification, a signer-key-rotation
protocol talking to an actual authz provider) is a future evolution of
the *same* trait, not a new mechanism or a separate issue, since the
core never needs to change when the implementation does. This is a
third instance of the pluggable, embedder-supplied native-callback
pattern already used for in-process projectors and `api`'s own
current-health projector (Observability).

Per-topic RBAC (per the entity data already established in Data
storage model) is a flat, opaque set of accepted role strings per
action (read/write/delete) — not the structured, wildcard-matching
`{topic}:{entity}:{perms}`-shaped scheme considered and set aside for
now, since nothing needs entity-level scoping yet and localizing RBAC
to the topic's own metadata (rather than encoding it into every issued
role) keeps "who currently has access to topic X" answerable by
reading one place. The check itself is a plain set-intersection
between the caller's `SecurityContext` roles and the topic's
accepted-role list for the requested action — no live revocation
lookup needed for this minimal pass (a request's roles are already
freshly resolved every time, since resolution isn't cached across
requests); genuinely revoking a compromised identity mid-session, not
just waiting for natural token expiry, is the larger, already-deferred
anomaly-detection/revocation concern (Publish-path abuse mitigation).
This mechanism is general — any topic can carry an accepted-role list,
checked the same way for any publish/subscribe/projection-write —
"admin-scoped" is just this same mechanism exercised for the
metrics/health topics specifically, not a special-cased bolt-on.

**Correction: field-level read authorization is feasible, and the
"no field-level ACLs" line above was too broad.** That claim conflated
two different things: `c2ed`/`c745`'s "no graph to traverse" point is
about not resolving relationships *between* entities, which has
nothing to do with whether individual fields *within* one entity can
have differential visibility; and `3a49`'s no-ad-hoc-querying non-goal
is about not becoming a general query engine, which a fixed
declarative per-token mask isn't. Neither actually rules this out.

**Field-level read masks, carried in the bearer token.** A signed JWT
(from a signer event-sorcerer trusts) carries `deny`/`allow` glob or
regex patterns over field paths; allow overrides deny for anything
matched by both (`deny: *, allow: user-name` expresses "only
user-name," `deny: address.*, allow: address.country` expresses
"the whole address except country is hidden"). event-sorcerer redacts
per deny, then restores per allow, before returning data — purely
structural key-path matching over whatever shape a projector wrote, no
schema registry required, keeping the core stateless with respect to
authorization *policy* (the signer decides and encodes it; the core
just mechanically applies it). This composes with, rather than
replaces, the topic/projection/group-level authorization above.

Real edges that need resolving before this is actually a security
boundary, not just a filter on the happy path:

- d374 - ~~Must apply to the event subscription stream, not just
  projection reads.~~ **Resolved: one shared security layer, not two
  implementations.** A single field-mask component — takes a payload
  plus a caller's JWT claims, returns the redacted payload — sits in
  front of both the projection read path (`GET /topics/v1/...`) and
  the subscribe path and applies the identical rules to both. Two independent
  redaction implementations would drift, which is exactly the kind of
  inconsistency that turns into a bypass; one shared enforcement point
  can't drift from itself.
- a9b5 - ~~Precedence with client-requested field selection.~~ **Resolved:
  security runs first, in pipeline order.** Redaction happens before
  `c2ed`'s opt-in field selection is applied, so there's nothing
  denied left for the selector to expand into — an ordering guarantee
  rather than a "compute both sets and intersect them" reconciliation,
  which is simpler to reason about and harder to get wrong.
- df4b - ~~Filtering is a side channel around redaction.~~ **Resolved: same
  ordering — filtering runs after the security layer too**, over the
  already-redacted view, so a filter predicate can't reference a field
  that isn't there anymore. Refinement on both `a9b5` and `df4b`: an
  implementation *may* run security partially before **and** after in
  practice — e.g. a coarse pre-check when a filter is expected to
  reject most candidates, to avoid fully redacting entities that will
  just be discarded — but whatever internal order is used, the result
  must be opaque to the caller: indistinguishable from strict
  security-then-filter semantics. Worth a flag for whoever eventually
  implements this: reordering for efficiency should be checked for
  timing side-channels too, not just content leaks — a filter whose
  latency varies with how many candidates had a denied field matching
  the predicate is itself a (weaker, but real) oracle.
- 5a7c - ~~"Allow wins" needs a precise rule.~~ **Resolved: mark-then-apply,
  two strict phases.** (1) Deny patterns mark matching fields
  excluded. (2) Allow patterns then mark matching fields included,
  unconditionally overriding any exclusion from step 1. (3) Excluded
  fields are physically removed. This is allow-always-wins, full stop
  — not most-specific-pattern-wins — which sidesteps having to define
  "specificity" for arbitrary globs/regexes at all (unlike gitignore's
  later-rule-wins, there's no ordering dependency within a phase, only
  between the two phases). One precision needed to make the flagship
  example actually work: marks must resolve to concrete leaf field
  paths, not whole subtrees — `deny: address.*, allow: address.country`
  requires reconstructing `address` as a container holding the
  surviving `country` leaf, not deleting the `address` subtree wholesale
  because it matched a deny pattern. **Addendum: a 4th step, recursive
  empty-container pruning.** After physical removal, any object that's
  now empty as a result gets pruned too, bottom-up (so emptying a
  nested object can cascade into emptying its parent) — `deny:
  address.*` with nothing allowed should leave no `address` key at
  all, not a leftover `address: {}`, which is pure noise and a mild
  leak in its own right (it confirms an address field exists at all).
  This scoping question is object-specific and doesn't obviously
  transfer to arrays: does an array whose elements were all redacted
  collapse to `[]`, get pruned entirely (same as an object), or does
  that erase real information a caller needs — `[]` legitimately means
  "zero orders," which is a different fact than "orders exist but
  you can't see them," and collapsing both to the same shape could
  mislead a caller either way. Left open, untagged. Also worth a
  boundary note: the top-level entity envelope itself shouldn't be
  subject to this pruning — a fully-redacted entity (`deny: *`, no
  allow) should still come back as an existing, empty-ish object,
  since existence itself is a projection-level authz decision made
  before field-level redaction ever runs, not something field claims
  should be able to erase.
- c20b - ~~Default behavior needs pinning down.~~ **Resolved: an explicit
  policy selection at startup, not an environment guess.** Rather than
  the service inferring "must be dev" from the absence of a JWT
  verifier, the anonymous-access behavior is a named policy chosen on
  purpose when the instance starts — e.g. two presets to begin with,
  `dev-open` (no token: wide open, so getting started doesn't require
  standing up a JWT issuer first) and `locked-down` (no token:
  connection dropped). That's a direct, minimal fix for the earlier
  concern about this silently defaulting to wide-open in a
  misconfigured production deployment — there's no unconfigured state
  that reads as "dev," only a deliberate choice between two named
  modes (more presets, or a fully general anonymous-policy expression,
  can wait until something actually needs them). This is scoped
  strictly to the *unauthenticated* case and is orthogonal to the
  separate, mode-independent rule already established: an
  authenticated token with no field claims still means no additional
  narrowing beyond whatever topic/projection-level authz already
  granted, regardless of which anonymous policy is active.
- a676 - ~~Silent regression on field rename.~~ **Resolved: explicitly out of
  scope for event-sorcerer itself, left to ecosystem tooling.**
  Detecting that a projector renamed a field some role's policy
  references needs something aware of both event-sorcerer and whatever
  IAM/JWT provider encodes the policy — that's a broader-ecosystem
  tool, not a core concern, consistent with keeping schema/versioning
  out of scope generally.
- 2054 - Agreed on live-redaction cost and token size. Also surfaces a
  concrete way to shrink `a676`: if role policy documents are
  themselves published as events into event-sorcerer (its own
  primitives, applied to its own security policy), then "did a field
  rename outrun a policy that references it" stops needing an external
  cross-system tool — it collapses to an application-level CI check
  diffing a proposed schema change against the *current* policy
  projection. This is a clean fit with the existing two-tier TTL model:
  individual policy-change events are ordinary events with their own
  (likely long) TTL, while "the current effective policy per role" is
  exactly what a projection already is — no new mechanism, just this
  system's own primitives applied to its own IAM data. Still an
  application/ecosystem pattern, not a core feature — a676 stands as
  written — but a good illustration that event-sorcerer can host its
  own policy data using nothing but what's already in this vision.

**Replication topology *is* the isolation boundary — and that's a real
limit, not a solved problem.** Fine-grained per-event ACLs that travel
with a foreign-replicated event and get re-checked on read would be a
much bigger feature than anything else in this doc, which has already
ruled against per-event mechanisms generally. So isolation between
data that shouldn't mix is enforced mostly by *not replicating it
there in the first place* — which topic gets mirrored to which remote
is a deliberate operator decision, not something the core polices.
A misconfigured `remote=` relationship is a genuine data-leak vector;
nothing here makes replication automatically tenant-safe.

**Open: is provenance itself authenticated?** `e961`'s push case and
Event provenance (used for lineage, fog-of-war reasoning, replication
lag, and audit) both depend on an event's claimed origin being true.
Nothing currently stops a compromised or malicious remote from pushing
an event with forged `es-positions` entries, attributing fabricated
data to a legitimate source. If provenance needs to be trustworthy
enough to reason about — which Fog of war and any audit/ledger use
case both assume — origin claims likely need cryptographic signing by
the originating group, not just self-asserted metadata. Unresolved,
flagged rather than decided.

**This got sharper, not easier, with two later decisions.** Event
provenance settles that entries are governed by ordinary per-topic
publish authorization and are otherwise unverifiable — but that
conclusion only rules out verification *by querying the originating
group*, which group-discovery scope forbids. Signing needs no dial-out
and so remains genuinely open, not foreclosed. Meanwhile **Event
apprentice** widens the forgeable surface considerably: provenance
entries now routinely originate from client-minted group ids and
client clocks, the least trustworthy inputs in the system, and an
apprentice's position is never dereferenceable by anyone who might
otherwise cross-check it.

**Scope assumption, stated so the provenance design isn't contorted.**
The security surface here is broadly unsettled — authorization,
input validation, signing, transport interception, revocation — and
none of it is resolved by the provenance work. What the provenance
design does presume is that at least the group-to-group half
(mutual authentication and authorization between replicating groups)
will be settled before this is adopted anywhere real. So provenance
should not be designed to be trustworthy in a world where any
anonymous peer can push into a mirror topic; that world is not the
target. Its own open question is the narrower one above: whether an
authenticated group's *claims about other groups' positions* need
signing on top of that.

**Multi-tenancy is narrower than it looked bundled with auth/authz —
and resolved as "both" (`97ad`), not a product decision left open.**
Auth/authz is needed by every deployment, even a single-tenant one.
Multi-tenancy specifically — isolating *unrelated* customers sharing
*one* deployment — is only forced by a particular deployment model: a
hosted/shared service one operator runs for many customers, as opposed
to each enterprise running its own dedicated instance (or fleet of
instances). Both are supported by the same architecture, with
self-hosted as the degenerate single-tenant case, not a separate code
path. Tenancy is an identity concern, not a new core mechanism: a
tenant is "a group of accounts with access to these groups/topics,"
and an identity provider whose issuance policy only mints claims
scoped to that tenant's groups/topics *is* the tenancy boundary,
enforced by the per-topic/per-group authz model already described.
This means "authenticate outside" needs to trust a *list* of issuers,
not one hardcoded IDP — a single shared IDP for all tenants and
per-tenant bring-your-own-IDP are the same capability at different
list sizes. Tenant isolation itself is another instance of the `8245`
topic-to-raft-group assignment flexibility (strong isolation = a
dedicated group per tenant; cheaper isolation = a shared group with
authz-enforced topic boundaries), composing with, not replacing, the
IDP-as-boundary mechanism above. Worth being precise about what this
doesn't solve: it gives the tenancy boundary exactly one line of
defense — correctly-scoped IDP claims plus correctly-enforced core
authz checks — with no independent structural layer underneath unless
an operator chooses the dedicated-group isolation option, the same
caveat already stated for replication topology ("nothing here makes
replication automatically tenant-safe").

## Non-goals (for this vision)

- 3a49 - Arbitrary ad-hoc querying (SQL-like joins/filters across
  projections) — projections are expected to be purpose-shaped by
  their projector, not queried generically. **Refined, not reversed:**
  see In-process BFF plugins — a narrow, opt-in, read-only exception
  for trusted in-process code, not a general reopening of this
  non-goal for remote clients.
- ce14 - Unbounded/eternal event retention — explicitly windowed.
- 7610 - Running projection business logic inside the service itself.
  **Under live tension**, not settled: see In-process projectors,
  which proposes a generic execution capability (not hardcoded logic),
  available as native or WASM, inside or outside consensus, as an
  opt-in path for projection types that need in-process latency or
  strong consistency. The tension is sharpest for the two placements
  that need real new core mechanism (in-consensus execution, whether
  every-replica-re-executes or leader-computes-once); an
  outside-consensus projector, native or WASM, is just an application
  using a public callback API, no different in kind from any external
  consumer. Whether the in-consensus distinction holds up in practice,
  rather than eroding into the core absorbing business-logic concerns
  after all, is an open discipline risk, not resolved by drawing the
  distinction once.
- 3b25 - ~~Multi-tenancy, auth/authz, and schema evolution/versioning.~~
  **Split: auth/authz addressed in Authentication and authorization,
  above; multi-tenancy addressed there too but left as an open
  deployment-model question; schema evolution/versioning remains
  deferred** — a real need, but a data-model concern rather than a
  security one, and not addressed by this vision yet.
- b07b - A *required* or default single RAFT (or other consensus) group
  spanning physical locations, and core-enforced global total order as
  baseline behavior. Multi-region deployment defaults to federation
  (replicators subscribing across groups) — see Consistency and
  replication. This doesn't mean a geography-spanning RAFT group is
  unsupported: nothing prevents configuring one topic's group
  voting membership to span physical locations for genuine total order, at
  the cost of synchronous-consensus latency and availability. That
  option itself stops being viable once
  required round-trip time or expected disconnection length makes
  waiting on a distant quorum incompatible with local write
  availability (the generation-ship case, `e974`) — federation is the
  only answer there, not merely the cheaper one.
- Detecting or resolving "fog of war" conflicts — deciding whether a
  locally-made decision was invalidated by information that arrived
  later. The core provides provenance (the causal-tracing links)
  and delivery (catch-up on reconnect); interpreting that provenance
  and deciding what to do about a conflict is application work — see
  Fog of war, and `fea8`.

## Open questions / tradeoffs

- 5b6a - ~~How does an instance actually join a group as a learner?~~
  **Mostly resolved: a CLI flag for the server, a config param for the
  SDK.** For `api`, `learn-from={url},{url},{url}` alongside `rafts=`
  and `remote=` (naming still open on the exact spelling — matching
  the bare `key=value` style of `rafts=`/`remote=` rather than a
  `--flag` would be more consistent, unless the verb-like form is
  deliberate). For `event-sorcerer-sdk`, the equivalent as a direct config
  parameter rather than a CLI string, since the SDK isn't CLI-invoked
  at all (Library layering).

  One sub-question this resurfaces rather than introduces fresh:
  `rafts=`'s entries were already established to mean "join *these
  different groups*," one entry per group, not multiple redundant
  addresses for the same group (`8245`). Consistency suggests
  `learn-from=` should follow the same convention — but that leaves
  unresolved what happens when a listed peer is unreachable at join
  time while the group itself is healthy. A flat comma-separated list
  can't cleanly express "multiple candidate bootstrap addresses for
  one group" once that's also a thing you might want. Not new to
  `learn-from=` specifically — latent in `rafts=` already — just
  sharper now.

  Still unresolved, as before: whether adding/removing a learner needs
  the same joint-consensus protocol `7048` requires for voting
  members, or can be unilateral/administrative since learners don't
  affect quorum (most RAFT-with-learners systems don't require it, but
  this project hasn't decided).
- 4b4a - ~~Do WASM projectors run inside RAFT's replicated state machine or
  outside it?~~ **Broadened and mostly resolved: three placement
  options, not two, and it's a per-projection-type choice, not a
  system-wide one.** See In-process projectors. (1) Every replica
  re-executes — full cross-replica determinism required, only viable
  for multi-voting-member server-side groups (trivially moot for a
  raft-of-one edge instance). (2) Leader computes once, replicates the
  result as an ordinary log entry — full RAFT-level consistency for
  the projection without cross-replica determinism, at the cost of
  leader commit-path latency and a failover-retry story. (3) Outside
  consensus entirely — simplest, matches ordinary external-projector
  eventual consistency, needs no new core mechanism at all. Default
  should be (3) for most projection types, with (1)/(2) available for
  the ones that specifically need stronger guarantees. Still open:
  whether (2)'s failover-retry bookkeeping (redoing a projection
  computation whose result never got logged before the old leader
  died) needs a dedicated mechanism or falls out of ordinary
  log-replay.
- 3101 - ~~Which WASM runtime, given iOS's runtime-codegen restriction?~~
  **Dissolved by the server-only scoping.** WASM projectors never run
  on an iOS device under the corrected scope (In-process projectors) —
  edge devices use native projectors instead, per the trust/deployment-
  flexibility argument there, not a platform-specific carve-out. A
  JIT-based runtime (`wasmtime`'s default backend) is entirely fine on
  server deployment targets; no interpreter-only fallback needed.
- 105b - ~~Authz for deploying/updating a WASM projector module.~~
  **Resolved: WASM-specific, not a general projector-deployment
  concern.** See In-process projectors. Native projectors are compiled
  into the binary at build time — there's no runtime "deploy" API
  surface for them at all, so nothing for event-sorcerer to authorize;
  that's ordinary release engineering, outside this system's scope.
  Only WASM's dynamic-loading capability creates an actual API surface
  needing its own authz gate, still not yet designed (uploading
  executable code is a meaningfully higher-stakes operation than an
  ordinary projection write; probably needs its own gate beyond the
  existing single-authorized-writer-per-projection-type rule,
  Authentication and authorization).
- 97ad - ~~Self-hosted-per-enterprise or shared multi-tenant service?~~
  **Resolved: both, same architecture, no fork.** See Authentication
  and authorization. Self-hosted is the degenerate single-tenant case
  of the same mechanism, not a different one. Tenancy is implemented
  as an identity concern, not a new core concept: a tenant is "a group
  of accounts with access to these groups/topics," and an identity
  provider whose issuance policy only ever mints claims scoped to that
  tenant's groups/topics *is* the tenancy boundary — enforced by the
  per-topic/per-group authz model already described, no new mechanism
  needed there. Technical implication worth pinning down: this means
  "authenticate outside" needs to trust a *list* of issuers, not one
  hardcoded IDP, so both a single shared IDP for all tenants and
  per-tenant bring-your-own-IDP are the same capability at different
  list sizes.

  **Revised: this can be a genuine second independent layer, not one
  line of defense, given a deny-by-default core-maintained group ACL.**
  Two different designs for "the core enforces authz" were being
  conflated: (A) the core as a pure claims-validator, trusting
  whatever the token asserts once the signature checks out — genuinely
  one layer, since a compromised or buggy IDP has no independent check
  against it; versus (B) the core maintaining its *own* authoritative,
  deny-by-default registry of which identities may touch which
  group-id, populated through a separate administrative act rather
  than derived from the token's own content — the token answers "who
  is this," the core's own registry answers "what are they allowed to
  touch." (B) is a real second layer, and it's strongest against
  exactly the threat that matters most: IDP signing-key compromise. A
  forged token minted with a stolen key passes signature verification
  but was never granted anything in the core's own registry, so (B)
  rejects it while (A) wouldn't. One condition: (B) only *additionally*
  catches admin misconfiguration (a fat-fingered tenant scope) if the
  core's registry is maintained through a truly separate administrative
  process from the IDP's own tenant/claims config, rather than synced
  from the same upstream decision — a deployment/organizational choice
  the architecture can enable but can't force.

  Clean implementation path: this registry doesn't need a new
  mechanism — it's another instance of `2054`'s policy-as-events
  pattern, a `group-grants` topic admin-scoped identities publish
  grant/revoke events into, with a projection maintaining "current
  effective ACL per group" that the core's authz check queries. This
  also cleanly separates by granularity from the field-level JWT-claims
  mechanism (`5a7c`) rather than conflicting with it: this is the
  coarse can-you-touch-this-group-at-all boundary (core-maintained,
  stateful); field-level redaction is the fine-grained refinement
  *within* an already-authorized scope (token-carried, stateless) —
  they stack, they don't compete. Composes with, rather than replaces,
  the dedicated-vs-shared-group isolation dial already described:
  claims-plus-registry checking is the access-control mechanism,
  always present; dedicated-group-per-tenant vs. shared-group remains
  the orthogonal physical-isolation-strength choice for tenants wanting
  defense-in-depth beyond even that.
- 4d36 - **Is provenance (`es-positions`) authenticated, or just
  trusted?** See Authentication and authorization. A forged origin
  claim from a compromised or malicious remote would poison fog-of-war
  and audit reasoning, both of which assume provenance is true. Likely
  needs cryptographic signing by the originating group; **still
  unresolved, and now sharper** — Event provenance's "unverifiable
  claims" conclusion only ruled out verification by querying the
  originating group (which scope forbids), never signing, which needs
  no dial-out; and **Event apprentice** means entries now routinely
  come from client-minted ids and client clocks.

- 8245 - ~~RAFT group granularity: per-topic, per-instance, or
  per-shard?~~ **Resolved: operator-declared groups, not either
  extreme.** A group is a named collection of topics and their
  projections; a process joins the groups it's told to via `rafts=`
  at startup and can be a full voting member of several unrelated
  groups at once (ordinary multi-raft). Group voting membership is a
  manual,
  operator-time decision rather than something the software places or
  rebalances on its own — sidestepping the placement-driver machinery
  that makes unbounded per-topic multi-raft expensive, while still
  allowing one topic to sit in a continent-spanning group and
  everything else in small local ones. See Consistency and
  replication for the CLI shape. This resolves *who decides group
  membership*; it doesn't by itself remove the multi-raft
  heartbeat-overhead concern if the number of distinct groups on one
  process grows very large — realistic deployments (a handful of
  shard-groups) are unlikely to hit that, but it isn't structurally
  ruled out.
- e610 - **Topic-to-group assignment.** `8245`'s design says a group owns a
  collection of topics, but not yet *how* a given topic ends up in a
  particular group — implied by which group's endpoint a publisher
  targets, an explicit mapping config, or something else? Needs
  pinning down.
- 7048 - ~~Static or dynamic group membership?~~ **Resolved: dynamic.**
  Requiring downtime or a coordinated restart of existing voting
  members just to add one new voting member to a group isn't
  acceptable. Voting membership changes go through RAFT's dynamic
  (joint-consensus) process instead — existing voting members keep
  serving writes throughout. Two things fall out of this: (1) `rafts=`
  can only describe the group(s) to join *at startup*; there needs to
  be a separate runtime admin operation to add/remove voting members
  from a live group afterward, since a launch flag alone can't drive a
  change to an already-running group. (2) a newly added voting member
  still needs a catch-up period (checkpoint plus recent log replay)
  before it's a fully caught-up participant — "no downtime for
  existing voting members" isn't the same as "the new voting member is
  instantly useful," and that's fine, not a problem to solve away.
  This also makes dynamic membership-change support a hard
  requirement on whichever RAFT library gets picked, not a
  nice-to-have — fold into `fab8`.

  This also implies eviction — removing a now-dead or decommissioned
  voting member — which needs the same care but splits cleanly into a
  solved half and an unsolved half. The *mechanism* is identical to
  adding a voting member: RAFT's membership-change machinery removes
  exactly like it adds, no new protocol needed. The *policy* —
  deciding a voting member is dead enough to remove, rather than just
  disconnected and expected back — is genuinely outside RAFT's scope,
  and every RAFT-based system either leaves it fully manual (an
  operator explicitly removes a node) or layers a failure-detector-
  driven auto-eviction on top after some configurable timeout
  (Consul's/Nomad's "dead server cleanup" is the standard precedent —
  real design/build work, not invention from scratch). Scoping that
  matters here: eviction only applies to `rafts=` voting membership
  among peers expected to stay reliably reachable to each other — it
  has nothing to do with `remote=`/federation, which has no quorum or
  membership to evict from; dropping a remote is just "stop
  subscribing." An intermittently-connected edge peer (a clinic
  laptop) was never a candidate for auto-eviction in the first place,
  since it's never a voting member of some other group alongside
  reliably-connected peers — it runs its own local group and relates
  to everything else via federation. Auto-eviction *would* matter for
  a group deliberately built from less-reliable voting members anyway
  (the continent-spanning global-order group from earlier) — there the
  timeout is a real per-group tunable: long enough to survive ordinary
  link hiccups, short enough to actually shed a genuinely dead voting
  member. Worth naming so it isn't mistaken for solved by the above:
  graceful eviction only works while the surviving voting members
  still hold quorum. A group that loses quorum outright has no
  protocol-safe way to evict the unreachable voting members and
  recover — that needs a separate, inherently unsafe manual
  disaster-recovery override, a harder and different problem than
  ordinary eviction. None of this addresses learner lifecycle
  (join/leave/eviction) at all — that's a separate, still-undesigned
  question, since it's not yet decided whether learners even need the
  same joint-consensus protocol voting membership changes require.
- e961 - ~~Outbound-only remotes for NATted/mobile peers.~~ **Resolved:
  replication is a role, not a side.** `remote=` stays exactly as
  narrow as it sounds — "I'm a client, subscribing/pulling from this
  url" — it doesn't need to be bidirectional itself. What actually
  resolves the NAT/outbound-only problem is that a replicator
  (subscribe to a source, publish to a target under a foreign
  identity) can run on *either* side of a relationship — nothing ties
  it to the consuming side. For an asymmetric-connectivity pair, run
  it on whichever side can actually dial out — always the clinic here.
  The clinic pulls the upstream's topics via `remote=` (ordinary
  subscribe), and separately pushes its own topic's events to the
  upstream by running its own replicator against its own local topic
  and publishing the results into an upstream-hosted mirror — an
  ordinary outbound publish call, not a new mechanism, and never
  requiring the upstream to dial the clinic. No single connection
  needs to carry both directions; they're just two independent, both
  clinic-initiated, relationships (they *can* share one physical
  WebSocket connection as an implementation detail, but nothing
  requires it). One genuinely new wrinkle this surfaces: accepting a
  *push* of foreign-replica events means the upstream has to
  authenticate/authorize an inbound publisher it didn't choose to dial
  itself — a sharper version of the already-deferred auth/authz
  non-goal (`3b25`), worth naming precisely even though it isn't
  resolved here.
- fea8 - ~~Fog-of-war / stale-decision detection.~~ **Resolved: handed to the
  application layer, on purpose.** The core's job stops at provenance
  (the links) and delivery (catch-up on reconnect); detecting
  that a local decision was based on since-superseded state, and
  deciding what to do about it, is domain-specific and belongs
  entirely to the application. No dedicated "as-of watermark" or other
  core primitive is needed — see Fog of war, and the corresponding
  non-goal.
- e974 - ~~Is core-guaranteed cross-group ordering actually
  required?~~ **Resolved: no — and it's not merely unneeded, it's
  impossible in general**, not just a hard engineering problem. Past
  enough distance/relative velocity, simultaneity itself is
  frame-dependent, so there's no global order left to guarantee (see
  Consistency and replication for the full argument). The only thing
  any peer can ever honestly assert is receipt order relative to its
  own local timeline, which is exactly what this architecture already
  produces. Use cases needing strict cross-entity sequencing need an
  after-the-fact reconciliation policy (see Fog of war, and `fea8`),
  not a stronger ordering primitive.
- 2752 - ~~Resumable subscription cursors.~~ **Resolved: the cursor is just
  the committed per-topic RAFT log index, scoped as `(group, topic,
  index)`.** Cross-group replication is now just a subscriber, which
  makes this load-bearing infrastructure rather than a nice-to-have,
  but it doesn't need new design: RAFT's core safety guarantee is that
  the *committed* prefix of a log is permanent, gap-free, and identical
  forever across every voting member, regardless of how many leader
  elections happen afterward — a new leader's log tail beyond the last
  committed entry can differ from what other members have (uncommitted
  entries from a deposed leader can get discarded/reconciled during
  the normal AppendEntries consistency check), but a subscriber should
  never be handed anything but committed entries in the first place, so
  this never surfaces to a cursor. Resume means "give me committed
  entries with index greater than N, for this group/topic." No term
  needs to travel with the index — that's purely an internal
  replication concern between voting members, irrelevant to an external
  subscriber that never sees uncommitted entries. Falling out for free:
  a cursor that's aged past the retention window (evicted by TTL, or
  past where the group's own checkpoint has truncated the log) isn't a
  new failure mode for this question — it's exactly `7a0d`'s
  already-tracked "projector lag exceeding event-window TTL" case.
- dfe3 - **Replication topology for N groups.** Full mesh (every group
  mirrors every other group's topics) vs. hub-and-spoke or
  hierarchical replication is a deployment/config choice this vision
  doesn't resolve. Worth deciding before N gets large, since mesh
  replication multiplies both replicator count and storage by roughly
  N per topic.
- 30ee - ~~Idempotency for replicators specifically.~~ **Resolved: dissolves
  entirely into `d989`, no replicator-specific mechanism needed.** A
  replica keeps the source event's original UUID rather than getting a
  new one (Consistency and replication, Causal tracing) — identity and
  position are different things, and only position changes on
  replication. A replicator that crashes and retries republishes the
  identical UUID, which the target's dedup index (scoped per-topic, so
  no collision risk with the source's own dedup bookkeeping) catches
  as an ordinary duplicate. No deterministic-derivation scheme, no
  special case — whatever `d989` decides for publish-idempotency
  generally already covers this.
- c745 - ~~REST vs. GraphQL for projection reads.~~ **Resolved: both,**
  but GraphQL narrowed to its selection-set syntax only (field
  selection on one entity, filtering within one entity type's
  collection) — no resolver graph, no cross-type traversal, because
  fully-denormalized projections leave nothing to traverse. See the
  `c2ed` API surface entry for the full design and its embedding
  caveat.
- 7a0d - **Projector lag exceeding event-window TTL.** If a projector is down
  longer than an event type's TTL, some events are unrecoverable and
  that projection is now permanently missing data unless it has its
  own reconciliation path. Needs an explicit policy: reject/flag stale
  projectors, widen TTL for types with flaky projectors, or accept the
  gap.
- 6924 - **Projection TTL semantics.** Absolute expiry vs. sliding/refresh-on-
  read/write changes behavior a lot (e.g., "hot" entities never
  expiring vs. deterministic cleanup). ~~Not yet decided.~~
  **Partially resolved: refresh-on-read is ruled out.** A `GET
  /topics/v1/...` of a projection is served by any member
  independently, outside consensus, so a read that refreshes
  `delete_after` would mutate
  replicated state from unreplicated, member-local traffic — each
  member's copy drifting by which reads it happened to serve. That is
  strictly worse than the wall-clock eviction defect
  `docs/adr/0005-log-driven-ttl-eviction.md` fixes, which at least
  converged. Refresh-on-**write** remains available (a projection
  write is an ordinary event, already in the log), as does absolute
  expiry. Refresh-on-read could only be made safe by making the read
  itself an event, which defeats the point of a cheap read. Still
  open: absolute vs. refresh-on-write, per-type configuration, and
  what "valid/served" means for a projection that expires while its
  source events live on.
- fab8 - **RAFT library and storage engine.** ~~Rust points toward something
  like `openraft` for consensus and an embedded engine (e.g. `redb`,
  `rocksdb`) for the log and checkpoint store, but this hasn't been
  evaluated against the windowed-TTL-eviction access pattern
  specifically.~~ **Resolved: `openraft` (pinned to the stable `0.9.x`
  line, not the `0.10` alpha) for consensus, `turso_core` for storage —
  for the RAFT log, the event stream, and projections alike, not a
  split-engine outcome.** `openraft` is pure Rust, integrates via the
  `RaftLogStorage`/`RaftStateMachine` traits (with its own compliance
  test suite to validate a `turso_core`-backed implementation against),
  and has first-class learner support (`add_learner()`) matching
  `CONTEXT.md`'s Learner concept directly. One accepted, deferred risk:
  `openraft`, like `raft-rs`, is a single-group library with no built-in
  cross-group multiplexing — N groups in one process means N independent
  sets of background tasks, with none of TiKV's "3 goroutines regardless
  of range count" efficiency for free (TiKV built that themselves, on top
  of a single-group library). Immaterial at the "several groups per
  instance" scale `rafts=` describes; would only bite at a multitenant,
  thousands-of-groups-per-node scale this project isn't at. Not a
  blocker — RAFT is well-understood enough to swap or extend `openraft`
  later if that scale is ever reached. Sharpened by Data storage model:
  cross-compilation to iOS/Android is a hard filter, not a preference,
  which weighs toward a pure-Rust engine (e.g. `redb`) over a heavy C/C++
  dependency (e.g. `rocksdb`) — and whichever engine wins still needs
  event-sorcerer to build its own secondary indexing above it for
  `c2ed`'s collection queries, since ordered-KV engines don't provide
  that for free.

  **SQLite (or Turso, formerly Limbo) as a serious candidate — and the
  one actually chosen, for all three of the log, event stream, and
  projection store, not just the projection store as first floated
  here.** Not a novel pairing — `rqlite` and `dqlite` are
  both real, shipping systems that replicate SQLite through a Raft log
  (`dqlite` specifically underlies Canonical's LXD/MicroK8s clustering
  in production), so "Raft + SQLite" is proven, not speculative.
  SQLite is plausibly the best-tested database engine in existence
  (its own TH3 suite targets 100% branch coverage), is the native,
  ubiquitous local-storage engine on both iOS and Android already, and
  its VFS layer *already solves* what the `ddab` PAL addendum proposed
  building — including its own `F_FULLFSYNC` handling on macOS/iOS and
  its own Windows-specific durability workarounds, hardened for two
  decades. It also gives `c2ed`'s collection-query indexing for free
  (real `CREATE INDEX`, a real query planner) and turns TTL eviction
  into a literal indexed `DELETE FROM events WHERE type = ? AND
  published_at < ?` instead of hand-built sweep logic.

  <a name="one-file-per-group-matches-8245"></a>
  Two things kept this from being a clean "yes" when first raised here,
  both accepted as known, deferred risk rather than blockers on the
  decision actually made: (1) **"very performant" needs an actual number
  before this is fully decidable.** SQLite is single-writer-per-file even
  in WAL mode — not obviously a problem since RAFT already serializes
  writes through one leader per group (one file per group matches `8245`
  cleanly), but raw per-transaction overhead may lose to a purpose-built
  append-only log for high-volume sequential event ingestion at the high
  end, even with RAFT-style batched commits. Still needs prototyping
  against a real target (events/sec/topic, p99 publish latency) — chosen
  ahead of that number existing, on the reasoning that RAFT/storage
  choices are swappable later if it doesn't hold up, and getting a real
  3-member group running matters more right now than derisking
  performance in the abstract. (2) The event log versus projection store
  pull-in-different-directions concern (SQLite's fit being stronger for
  query/filter-shaped, TTL-swept projection reads than pure sequential
  event-log append) is explicitly **not** taken — one engine for both,
  overriding the "may need different engines" instinct floated here,
  is the actual decision. **Turso** (`tursodatabase/turso` on GitHub;
  published as the `turso`/`turso_core` crates — the project was
  originally called Limbo, and the `limbo`/`limbo_core` crate names are
  dead, last published June 2025; `turso`/`turso_core` are the actively
  maintained successors, last published the day before this was written)
  is attractive for the same pure-Rust mobile-cross-compilation reason
  already favoring `redb` over `rocksdb`, and is better-credentialed
  than "new and unproven" suggests: pure Rust, async I/O with `io_uring`
  on Linux, claims SQLite file-format/C-API/SQL-dialect compatibility,
  tested via both deterministic simulation and Antithesis fuzzing, 22.7k
  GitHub stars, MIT licensed (no compatibility concern there), and real
  (if caveated) production users. Its own README still self-labels
  **BETA** with an explicit caution against mission-critical use without
  independent backups — that's the project's own assessment, not just
  outside caution, and it still stands; adopted anyway for this project's
  current pre-product stage, not a judgment that the BETA caution no
  longer applies. Its stated platform support (Linux/macOS/Windows/
  browser-WASM, with Go/JS/Java/.NET/Python/Rust bindings) doesn't
  explicitly confirm native iOS/Android compiled-library targets, which
  matters directly for this vision's mobile-embedding requirement — still
  needs verifying directly, not assumed from "pure Rust" alone, and
  remains open. **Concretely: this project depends on
  `github.com/earlye-forks/turso`'s `turso_core` crate** — a preemptive
  fork of upstream (no divergent patches yet; forked ahead of need rather
  than in response to a current gap) — as the persistent store for the
  RAFT log, the event stream, and projections, all three.
- 18a8 - **RAFT log-compaction and TTL eviction: same mechanism, different
  triggers?** See Data storage model. RAFT already needs
  checkpoint-based log compaction; TTL eviction produces a similarly
  compacted, smaller state on a different (wall-clock, per-event-type)
  trigger. Worth prototyping whether these can share machinery rather
  than being built as two separate systems — not yet decided.
- ddab - ~~`fsync` durability needs per-target validation, not an
  assumption.~~ **Resolved: two different verification problems, not
  one, plus concrete per-platform specifics that make this urgent
  rather than theoretical.**

  Known, documented ways `fsync` doesn't mean what it sounds like it
  means: on **macOS/iOS**, `fsync` doesn't flush the drive's hardware
  cache at all — it only pushes data to the OS, and durability across
  real power loss requires `fcntl` with `F_FULLFSYNC` instead. That's
  not a minor platform footnote here — iOS is an explicit target
  platform in this vision, so this isn't optional, it's a baseline
  requirement for the storage engine on that target. On **Linux**,
  2018's real "fsyncgate": if writeback fails, the kernel can drop the
  dirty pages and report success on a *subsequent* fsync call, so a
  naive retry-on-error path can believe data is durable when it's
  gone — PostgreSQL's fix was to treat any `fsync` I/O error as fatal
  (panic/crash the process) rather than retry, and whatever engine
  gets picked here needs the same discipline. **Hardware write
  caches/RAID controllers** can report success while data still sits
  in volatile on-device RAM — battery/capacitor-backed cache is what
  makes that trustworthy on enterprise hardware, and consumer
  hardware often has no such guarantee. **Network/cloud storage**
  (NFS, cloud block volumes) can honor `fsync` at the OS level while
  the remote/virtual backend still holds the write in volatile memory
  — the durability contract silently changes once a filesystem is
  network-backed.

  Two different verification problems follow from this:

  1. **Is our own code robust to a lying disk?** Fully answerable in
     ordinary per-commit CI, deterministically, no real hardware
     needed — the `event-sorcerer-sdk`/`api` split already enables this
     (Library layering). A deterministic simulation harness (mocked
     disk) injects torn writes, writes silently dropped after
     acknowledgment, and reordered writes — documented real failure
     modes, not hypotheticals (see "All File Systems Are Not Created
     Equal," OSDI 2014, which built exactly this kind of systematic
     crash-point injection) — and asserts the system either detects
     corruption via checksums or never loses anything it acknowledged
     as committed. This is the same category of testing TigerBeetle's
     deterministic simulation and FoundationDB's simulation testing
     are known for.
  2. **Does a specific real target's storage actually honor `fsync`?**
     Not answerable by simulation — requires interrupting real
     hardware/storage at the right moment and checking what survived.
     `SIGKILL`-ing your own process right after `fsync()` returns is
     cheap and fully automatable, but only tests process-level
     crash-safety (fsync'd the right fd, in the right order) — it
     doesn't touch the OS page cache, so it would pass even on
     genuinely lying storage. Proving the OS/device layer itself is
     honest needs a harder interruption: a real VM hard-stop (some
     cloud providers expose a non-graceful stop API for this), or, in
     storage research, literal power-cut rigs. Not something to run in
     a shared per-commit CI runner — this is a pre-flight validation
     step an operator runs once (or periodically) against a *specific*
     storage class/volume/device before trusting it with RAFT data.
     Concrete deliverable worth building: a small, focused tool in the
     spirit of the old Ceph-community `diskchecker.pl` — write a
     pattern with `fsync`, force (or instruct the operator to force) a
     hard interruption, verify on restart what actually survived. What
     per-target CI *can* legitimately do short of that: verify the
     build/link/round-trip works correctly per platform (does the
     iOS/Android cross-compiled binary even call `F_FULLFSYNC`
     correctly, does write-then-read work at all) — a correctness
     check, not a durability proof.

  **Addendum: a Platform Abstraction Layer (PAL) for exactly these
  primitives.** The storage engine should never call raw OS durability
  primitives directly — it calls a small PAL (`pal_fsync`, and its
  siblings `pal_fsync_dir` and `pal_atomic_rename`, since Data storage
  model already named directory-durability and atomic rename as the
  other platform-variance points, not just `fsync` itself). Per
  platform: iOS/macOS calls `fsync()` then `fcntl(F_FULLFSYNC)`; Linux
  calls `fsync()`; Windows likely wants `FlushFileBuffers()` as the
  durability primitive (generally understood to flush hardware cache,
  unlike bare `fsync` on macOS — but that claim needs the same
  empirical verification via the tool above before being trusted, not
  assumed from documentation), and directory-durability specifically
  is murkier and more platform-idiosyncratic on Windows historically —
  SQLite's own source carries extensive, well-documented
  Windows-specific workarounds for exactly this, real evidence this is
  a nontrivial concern, not a throwaway line. (Whether Windows is
  actually a committed target here, versus implied-but-unprioritized
  under "laptop," is itself a small open scoping question.) This whole
  pattern is exactly SQLite's VFS abstraction — a decades-proven
  precedent for a portable engine needing pluggable, per-platform
  durability primitives, including its own macOS `F_FULLFSYNC` and
  Windows special-casing. Good validation this is sound practice, not
  novel risk.

  **Resolved: panic-everywhere.** "Treat a failed fsync/flush as fatal"
  is a universal caller-side policy, not scoped to Linux — the PAL
  itself stays a thin, honest `Result`-returning reporter per platform;
  the storage engine panics on any durability-primitive failure on any
  platform, since there's no equally confident evidence macOS/Windows
  are immune to an analogous silently-lying-retry failure, and the
  cost asymmetry (crash-and-restart vs. silent data loss) favors it.

  This also sharpens the two verification problems above rather than
  just adding a third: the PAL's trait boundary is exactly the
  fault-injection point for problem 1's deterministic simulation (mock
  the PAL trait itself — inject torn/dropped/reordered writes there —
  rather than needing to intercept real OS syscalls), and problem 2's
  verification tool should call the *same* PAL implementation the
  production storage engine calls, not reimplement its own
  fsync-calling logic, or it risks validating a path production code
  doesn't actually use. Scope discipline: this PAL is specifically for
  the durability primitives already named in Data storage model — the
  separate open question about sync-vs-async and mobile FFI threading
  (Library layering) is a distinct, already-tracked concern, not
  something to fold in here.

  One sharpening point worth keeping in view: **groups with multiple
  voting members get partial, free protection against a single lying
  disk via quorum** — a write isn't lost unless enough
  independently-lying voting members drop the *same* entry
  simultaneously, a much rarer,
  less-correlated failure than one disk lying. A raft-of-one group
  (exactly the mobile/edge shape this vision leans on hardest) has
  none of that redundancy — it's fully exposed to its own local
  storage's honesty, with the least real-world track record of any
  target here. The case that needs this tool most is the case least
  likely to get it validated by anyone else first.
- d989 - **Idempotency/dedup on publish.** RAFT leader failover can cause
  publisher retries; needs a defined dedup key and window, not just
  "UUID happens to repeat."
- d97d - ~~Observability without Grafana.~~ **Resolved in direction: see
  Observability.** Metrics are events, per RAFT group, with the admin
  UI as an ordinary admin-scoped `client-sdk` consumer — no new core
  mechanism needed for tracing, event history, or health dashboards.
  One real gap carried forward, not resolved: self-hosted,
  consensus-gated metrics are structurally blind at exactly the moment
  a group loses quorum outright, which is when an operator needs
  visibility most. Needs an out-of-band, non-quorum-gated per-node
  liveness signal as a separate mechanism from the event-sourced
  metrics path.
