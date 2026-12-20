# Causal-tracing links

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's "Core model >
Causal tracing: physical and logical links" section describes a **map
of `link name -> target event id`**: each projection/view a downstream
write participates in records its own link independently, producing a
per-view lineage graph. This is also the mechanism that ties a
cross-group replica back to its source (`replica-origin` entry
recording `{group, index}`).

The admin UI's "tree-based causal tracing" view is explicitly a
UI-layer visualization of these links (per vision.md's Observability
section: "the data's already modeled, this is presentation").

Originally titled "Causal-tracing parent map" — renamed to match
`vision.md`'s own rename (`4b7f`, resolved: "parent map" → `links`,
since entries span both causation and attribution, e.g. `actor`).

**Reopened 2026-09-02 with a widened scope.** The links half is
finished; what reopened it is that `replica-origin` was never a link at
all. A link references *another event*; `replica-origin` records a
*position* of the same event elsewhere — and that category error breaks
`link_edges`' schema (`issue-019f6bef-...-global-per-group-event-store.md`),
which FK-CASCADEs both of its id columns against the local event store.
Pulling positions out of `es-links` into their own `es-positions`
header resolves it, and cascaded into a design substantially larger
than the original issue: a 1:n timestamped provenance set, replication
lag measurement, and the recognition that a client keeping a local log
is just a raft-of-one group. See "Resolved design" below.

## Relevant files

- `vision.md` (Core model > Causal tracing: physical and logical
  links) — the links model, the `{entity}.created`-id convention,
  actors-as-entities.
- `vision.md` (Carrying causal-tracing metadata over the wire) — wire
  encoding (`es-links`, one JSON-valued header).
- `issues/issue-019f6760-...-events-api.md` — where almost all of the
  *links* design work happened (see Grill Log), plus the header set and
  the `ON CONFLICT (id) DO NOTHING` dedup that `es-positions` merging
  composes with.
- `vision.md` (`vision.md#raft-of-one-is-a-local-log`) — the raft-of-one/embedded-library model
  that turns out to already describe a client-as-apprentice.
- `vision.md` (`vision.md#no-global-order-across-peers`,
  `vision.md#clinic-ttls-must-span-disconnection`) — the no-cross-group-ordering
  argument, and the open replication-lag-vs-TTL question the lag
  measurement serves.
- `issues/resolved/resolved-019f6bef-...-global-per-group-event-store.md` —
  `link_edges` (`resolved-019f6bef-...-global-per-group-event-store.md#link-edges-fk-cascade`), whose FK claim this corrects, and
  `ingestion_time` (`resolved-019f6bef-...-global-per-group-event-store.md#delete-after-from-ingestion-time`), which shares the leader-assignment
  requirement.
- `issues/issue-019f6762-...-minimal-admin-scoped-authz.md` — the
  `replicate` scope that gates position entries.
- `issues/issue-019f6761-...-metrics-as-events-convention.md` — the
  aggregate-lag counterpart to per-event lag.
- `CONTEXT.md` — **Event provenance** and **Link** entries, both added
  by this grill; `replica-origin` retired.

## Resolved design: `es-positions`

Summarized as `docs/adr/0001-event-positions-are-not-links.md`.

**Concept (`CONTEXT.md`: Event provenance).** The 1:n set of positions a
specific copy of an event has travelled through. Forward-accumulated
only: a copy knows every position upstream of itself and none
downstream, because a group's replicated state must be derivable from
that group's own log.

**Wire.** One header, JSON-array-valued, mirroring `es-links`'
one-JSON-header precedent:

```
es-positions: [
  {"group": "...", "topic": "...", "index": 91,
   "observed-at": "...", "group-observed-at": "..."},
  ...
]
```

**Per-entry semantics.**

- `group`/`topic`/`index` — an **Event position**, the full triple, not
  the `{group, index}` pair `replica-origin` used.
- `observed-at` — the *observing* group's own leader-assigned reading,
  uniform across every entry a single arrival inserts (so entries land
  in cohorts, one per arrival).
- `group-observed-at` — the *owning* group's own reading for that
  position, set once and forwarded immutably. **Required, not
  nullable** (revised 2026-09-03): an entry travels complete or does
  not travel. Equal to `observed-at` on a copy's own entry.
- `observed-at - group-observed-at` is replication lag from that group
  to here. **A lag metric only, never an ordering key** — the clocks
  are unsynchronized, so values are non-monotonic along a chain and a
  lag can be negative. Surface a negative as evidence of skew.

**Storage and merge.** Its own table, `event_id` FK-CASCADE'd to the
global per-group event store. Duplicate arrivals of the same event id
merge non-destructively via `ON CONFLICT (event_id, group, topic,
index) DO NOTHING`, which makes the union idempotent and
"first-observed" true by construction. The event row still dedups
exactly as `events-api` designed; only the provenance write is
additionally non-deduped.

**Who may set it.** Any authenticated publisher, gated only by the
per-topic publish authz that already exists. The `replicate`-scope gate
first recorded here **collapsed** once clients turned out to be
apprentices: an apprentice pushing its own copy upstream and a
replicator forwarding someone else's are structurally the same
operation — `vision.md#upstream-never-dials` says so directly ("both are just the
clinic acting as an ordinary outbound client of the upstream") — so
there is no publisher class left to gate on. Entries are unverifiable
claims either way. A copy's own entry is server-appended at publication
rather than supplied — a publisher cannot supply it, since the index
does not exist until the log appends the entry — except under store
policy `none`, where it is derived on read instead of stored (see
"Policy" below).

**Policy: two knobs, at every hop.** Settled 2026-09-03. Provenance is
not one sender-side setting but a pair, configured independently by
each hop's operator:

- **Send policy** — what an outbound publisher/replicator forwards of
  what it holds: `all` / **`origin-only` (default)** / `mine-only` /
  `none`. Entry selection is the *only* dimension — entries carry their
  timestamps unconditionally, so there is no separate
  disclose-timestamps knob. A hop may *strip* entries it received, not merely decline to
  add its own; stripping is lossy and irrecoverable downstream, which
  is the point. `origin-only` is the default on efficiency grounds: the
  origin entry is the load-bearing one, it is identical across every
  path anyway, and it keeps per-event size flat instead of growing with
  chain depth. `all` is the opt-in for when per-hop lag data is
  actually wanted.
- **Store policy** — what a receiving group records, configured
  **per topic** so it is replicated metadata every member agrees on
  (necessary, since provenance writing happens in `apply()` and must be
  deterministic): `full` / `origin-only` / `none`.

Under store policy **`none`** a topic writes **zero** provenance rows,
and the local position is derived on read from the event row's own
`topic` and `log_index` columns — so reads keep an identical shape,
assembled rather than stored, and a high-volume topic pays nothing at
ingest. This is the one case where a copy's own entry is not stored
data.

**Hop count.** A separate scalar, `es-hop-count`, carried on the wire
and stored as a **column on the event row** rather than per provenance
entry. It counts forwards, so a locally-originated event is `0`, and
the un-stripped entry set length is always `hop-count + 1`.

- It needs no new conflict mechanism: the event row's existing
  `INSERT ... ON CONFLICT (id) DO NOTHING` already makes the **first
  arrival's value stick**, so in a diamond the hop count is the one
  along whichever path landed first — path-dependent and best-effort,
  like everything else here.
- It increments **regardless of store policy, including `none`**. Being
  one integer with no rows attached, it survives full provenance
  elision — so even an MMO hub relaying with provenance off retains a
  minimal signal.
- Its purpose is to make **stripping detectable**: without it, a group
  holding one entry cannot distinguish "this event only ever had one
  hop" from "four entries were stripped."
- Comparing entry count against hop count is **diagnostic, not a
  simple test** — the two distort in opposite directions. Merging
  alternate paths *inflates* entries above one path's length (a diamond
  can hold 4 entries at hop count 2), while stripping *deflates* them
  below it. So `entries < hop-count + 1` implies stripping,
  `entries > hop-count + 1` implies merged alternate paths, and
  equality suggests a clean single path. Worth stating because an alert
  built on a naive inequality would misfire on both.
- Forgeable in the same way and to the same degree as the entries
  themselves: sender-supplied, incremented by the receiver, never
  verified.

**Determinism.** Every timestamp a group assigns must be
leader-assigned pre-commit and carried inside the log entry, never
`now()` in `apply()`, or members diverge.

**Apprentices.** A client keeping a local log is a single-voter group
(`vision.md#raft-of-one-is-a-local-log`), so its entries are ordinary triples under
its own self-minted UUIDv7 group id. Hard invariant: an apprentice may
reuse its group id across restarts **only if** its index is durably
monotonic across restarts; otherwise it must mint a fresh id at every
start.

## Resolution

**Resolved 2026-09-03.** Both halves are now settled and propagated.

The *links* half was already finished in July: the model, its wire
encoding, the `{entity}.created`-id convention, actors-as-entities, and
the rejection of server-side recursive graph-walking.

The *positions* half — reopened 2026-09-02 when `replica-origin` turned
out never to have been a link — is designed above and recorded as
`docs/adr/0001-event-positions-are-not-links.md`. Everything it implied
elsewhere has been written into the affected documents rather than left
as follow-up:

- `vision.md` — `replica-origin` retired as a links key; new "Event
  provenance: where a copy has been" section; `es-positions` and
  `es-hop-count` added to the concrete header set and the
  subscribe-delivery metadata frame; the no-global-order argument now
  led by ordinary clock skew rather than the generation ship; Library
  layering annotated with the apprentice case it missed; new
  "Anticipated common topology" section; open question `4d36` sharpened
  and an authz scope assumption stated.
- `CONTEXT.md` — **Event provenance**, **Link** and **Event
  apprentice** added; `replica-origin` retired; **sorcerer group**
  recorded as an acceptable synonym for **Group**, preferable wherever
  bare "group" is ambiguous.
- `issue-019f6bef-...-global-per-group-event-store.md` — why
  `link_edges`' FK claim survives, and `ingestion_time`'s unstated
  leader-assignment requirement.
- `issue-019f6760-...-events-api.md` — the two new headers, the
  subscribe frame change, and the new pre-commit validation case.
- `issue-019f8008-...-admin-ui-events-tab.md` — needs a provenance
  affordance separate from its link-key mode selector.
- `issue-019f6762-...-minimal-admin-scoped-authz.md` — the narrowed
  authz thread.
- `issue-019f6761-...-client-sdk-crate.md` and
  `issue-019f6ce8-...-cross-language-sdk-generation.md` — the
  two-tier/apprentice consequences and
  `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`.

**Not resolved here, deliberately:** `vision.md`'s open question `4d36`
(does an authenticated group's claim about another group's position need
cryptographic signing?). This session's "unverifiable claims" conclusion
only disposed of verification-by-querying-the-origin-group, never
signing. It lives with the wider security work, which is explicitly out
of scope.

## Grill Log

### 2026-07-16

- Q: What's actually left to design here, given how much of "causal
  tracing" got resolved while grilling `events-api`? — A: The links
  model itself, its wire encoding (`es-links`), the entity-creation-id
  convention, and actors-as-entities are all fully resolved there —
  nothing left to add on that front. What hadn't been addressed: how a
  *consumer* (e.g. the admin UI's tree-tracing view) actually uses
  links to walk the graph.
- Q: Does event-sorcerer need to provide server-side graph-walking
  (e.g. "stream events following chain {link-name} starting at
  {id}")? — A: No — rejected. Recursive link-following has no natural
  stopping point (unbounded once the server auto-follows chains), and
  that's exactly the kind of presentation/business-logic decision that
  belongs in a consumer, not the core. A client fetches one event,
  reads its `es-links`, and decides what to fetch next itself — no new
  core capability needed for *that* part.
- Q: Does a bare `es-id` in a link tell a client where to actually
  fetch it? — A: No, and this was a real, previously-unnoticed gap —
  bare ids are only resolvable *within* the event's own group (matching
  why `replica-origin` already carries a full `{group, index}` position
  instead of a bare id for the cross-group case). Resolving "which
  topic is this id in" needs a system-level index. Spun out as
  `issue-019f6bef-...-event-topic-index.md`.
- Q: Is there a way to actually fetch one event once you know its
  topic and id? — A: Not yet designed — everything so far is the
  cursor-based subscribe stream (a range read), not a point lookup.
  Spun out as `issue-019f6bef-...-event-point-lookup-api.md`, modeled
  on the Projections API's existing `GET .../{type}/{id}` point-lookup
  precedent.

That closed out the issue's original scope; its threads at the time
moved to the two spun-out issues above. Reopened 2026-09-02, below.

### 2026-09-02

- Q: `link_edges`
  (`resolved-019f6bef-...-global-per-group-event-store.md#link-edges-fk-cascade`)
  gives every `es-links` entry two `FOREIGN KEY ... ON DELETE CASCADE`
  columns into the group's own event store, and leans on both columns
  targeting that one table as the reason no custom cleanup trigger is
  needed anywhere. How does that hold for `replica-origin`, whose value
  is a `{group, index}` position in a *foreign* group? — A: It doesn't,
  and it can't be patched by pointing at an id instead: a replica keeps
  its source's identity (the same UUID), so `target_id` would equal
  `source_id` — a self-link carrying no information. That's precisely
  why the key records a position rather than an id in the first place.
  As designed, every replicated event would FK-violate on insert.
- Q: Fix it with a per-key exception inside `link_edges`, a second table
  for position-valued keys, a uniform string encoding of positions, or
  by pulling positions out of `es-links` altogether? — A: Pull them
  out. A link references *another event*; a position locates *this*
  event — they only ever shared a map for the convenience
  `vision.md` brags about ("no separate replication metadata concept is
  needed"), and that convenience is exactly what breaks the schema.
  With positions gone, `es-links` is uniformly `name -> local event
  id`, string-valued, and `link_edges`' two-FK-CASCADE design holds
  with no exceptions.
- Q: Locally-produced events have positions too — is this really a
  replica-only concept? — A: No, and framing it as one was the original
  mistake. `log_index` is already server-emitted read-side metadata on
  subscribe delivery (`vision.md`) and deliberately absent
  from the publish header set (`vision.md#publish-header-set`): a publisher can't
  supply it, since the index doesn't exist until the log appends the
  entry. So a local position already exists in the model — just
  unnamed, and under-specified next to `CONTEXT.md`'s canonical Event
  position triple `(group, topic, log-index)`. The replacement concept
  covers local and upstream positions uniformly, and carries the full
  triple rather than `{group, index}`.
- Q: If the provenance list is 1:n, which positions can a group actually
  know — the ones an event came *through*, the ones it was replicated
  *to*, or everything the local instance happens to hold across the
  groups it joined? — A: Forward-accumulated provenance only. Each copy
  carries the positions it came through, appended one hop at a time by
  the replicator, plus its own: A→B→C leaves C's copy holding A's, B's
  and C's positions, while A's copy never learns that B or C exist.
  This is the only one of the three derivable from a group's own log,
  which replicated state has to be — every member of a group must
  compute an identical set. Rejected: a **downstream replica registry**
  (needs a replica→source back-channel, mutates rows post-commit, is
  never authoritative since a replica may exist without having
  reported, and couples groups in exactly the way `vision.md` avoids by
  putting group placement/discovery out of scope); and an
  **instance-local index across joined groups** (exploits `rafts=`
  multi-group membership so it needs no back-channel, but it isn't
  replicated state — two members of the same group would disagree about
  its contents — and it needs a new instance-level store outside
  `per-group-storage-layout`'s per-group model).
- Q: Does the stored list include the copy's own position, or only the
  upstream hops it was forwarded from? — A: The full list, own position
  included — but the own entry is **server-appended at publication**,
  never sender-supplied. The sender contributes only the upstream hops
  it chose to pass along; the receiving group appends
  `(this-group, topic, log-index)` once the log assigns the index. That
  dissolves the chicken-and-egg (a publisher genuinely cannot know its
  own index) without splitting the concept into a stored half and a
  derived half. The append is deterministic in `apply()` — the entry's
  own index, the topic from the event, the group ambient — so every
  member of the group computes an identical list, which is what makes
  it legal replicated state.
- Q: Who decides what upstream provenance travels with a published
  event? — A: The sender, by a policy local to the sender. The
  receiving group does not curate it, and importantly *cannot* verify
  it: validating a claimed upstream position would mean querying the
  foreign group, and `vision.md` puts group discovery/placement out of
  scope. Two consequences to carry forward: provenance entries are
  **claims by the publisher**, advisory rather than authoritative
  (consistent with the "best-effort ordering" framing at
  `vision.md`), so an ordinary client can forge them and authz may want
  the header restricted to replicator-class identities; and
  sender-local truncation is what caps per-event provenance size.
  (**Corrected 2026-09-03** — this originally claimed truncation was
  the only bound on otherwise-unbounded growth, which is wrong; see the
  2026-09-03 entry below.)
- Q: When the same event id reaches a group twice by different
  replication paths (a diamond: `A→B→D` and `A→C→D`), dedup's
  `ON CONFLICT (id) DO NOTHING` drops the second arrival — does its
  provenance go with it? — A: No, merge it: dropping it is
  destructive for no good reason. Provenance becomes an unordered
  **set** of position entries unioned across arrivals, with each entry
  carrying a **first-observed timestamp**, which recovers the ordering
  information a bare set would have lost. Merge is the same conflict
  idiom dedup already uses — `ON CONFLICT (event_id, group, topic,
  log-index) DO NOTHING` — which makes the union idempotent and
  "first-observed" true by construction, since an entry already present
  is never overwritten. The event row still dedups exactly as designed;
  only the provenance write is additionally non-deduped.
- Q: Whose clock stamps a given entry — the group observing the event,
  or the group that owns the position? — A: **Both, as two distinct
  fields**, because they answer different questions:
  - **`observed-at`** — the *observing* group's own wall-clock reading
    when it inserted the entry, applied uniformly to every entry that
    arrival brings in. So entries arrive in **cohorts**, one per
    arrival, and the cohort is what distinguishes a diamond's paths:
    `A`, `B` and `D`'s entries all carry the first arrival's stamp,
    while the late duplicate through `C` inserts `C`'s entry
    considerably later. Reading a single entry's `observed-at` as "when
    that group published it" is wrong.
  - **`group-observed-at`** — the *owning* group's own observation time
    for that position, set once by that group and travelling immutably
    thereafter. If `A` observed at 5:00 and `B` at 5:01, then the `A`
    entry's `group-observed-at` stays 5:00 in every copy downstream,
    forever. For a copy's own entry the two fields are equal by
    construction.
  Determinism constraint on `observed-at` (and on a copy's own
  `group-observed-at`, being the same reading): it must be
  **leader-assigned pre-commit and carried inside the log entry**,
  never `now()` read in `apply()` — otherwise every member computes a
  different value and replicated state diverges. The same latent
  requirement applies to `ingestion_time` in
  `resolved-019f6bef-...-global-per-group-event-store.md#delete-after-from-ingestion-time`,
  which that issue never states; a copy's own-entry stamp and its
  ingestion time should be one leader-assigned reading, not two.
  Note this does mean a group stores *other* groups' clock readings, in
  `group-observed-at`. That is reconciled with `vision.md#no-global-order-across-peers`
  not by avoiding foreign clocks but by what the field may be used for
  — see the next entry.
- Q: Should an entry carry a second, upstream-claimed timestamp for
  latency tracking, or stay a single local stamp? — A: Two stamps.
  `observed-at` is this group's own leader-assigned reading
  (authoritative-local); `group-observed-at` is the owning group's own
  reading for that position, forwarded immutably and unverifiable by
  any downstream group. (Originally specced as nullable, per sender
  policy — **revised 2026-09-03** to required; see the 2026-09-03
  entry below.)
  `observed-at - group-observed-at` on any entry is the replication lag
  from *that* group to here, which is
  precisely the measurement `vision.md`'s open replication-lag-vs-TTL
  question needs (`vision.md#clinic-ttls-must-span-disconnection`: upstream topics a clinic depends on "need
  TTLs wide enough to survive realistic field connectivity gaps — days,
  not minutes") and which nothing in the design currently produces.
  Per-event rather than aggregate, so one stuck event stays diagnosable
  instead of being smoothed away.
  **Hard rule: a lag metric only, never an ordering key** — the two
  stamps come from unsynchronized clocks, so a difference can be
  negative, and treating it as an order would be the cross-group
  ordering primitive `vision.md#no-global-order-across-peers` rejects outright.
  Considered and not chosen: dropping the second stamp and having
  replicators publish aggregate lag into their group's metrics topic
  (`issue-019f6761-...-metrics-as-events-convention.md`), since a
  replicator is an ordinary subscriber and lag is really a per-stream
  property. That remains worth doing *as well* — it gives an alertable
  time-series the per-event column doesn't — but it can't answer
  "why is this specific event three days stale."
- Q: What is the header called, and how is it encoded? — A:
  **`es-positions`**, one header with a JSON **array** value, mirroring
  `es-links`' one-JSON-valued-header precedent (array rather than
  object, since this is a list, not a name-keyed map). Each element is
  `{group, topic, index, observed-at, group-observed-at}`. Rejected
  `stream-position`: `stream` already carries two loads in `vision.md`
  (37 uses — "the event stream" as the subscribe feed at
  `vision.md:238,851,938@840631dfed67`, and "upstream/downstream" as replication
  direction at `vision.md`), so `stream-position` most naturally reads as "position
  within the subscribe feed," i.e. bare `log_index` — narrower than the
  `(group, topic, log-index)` triple this holds. `CONTEXT.md` also has
  no **Stream** entry to disambiguate, while **Event position** is
  already canonical there. The domain term stays **Event provenance**
  (what the field is for); `es-positions` is its wire encoding, the
  same way **Projection**'s glossary entry cites its own routes.
- Q: What does clock skew do to `group-observed-at` along a chain? —
  A: It produces apparent time-travel, and that is **accepted, not a
  bug to engineer around**: `A` may stamp 5:00 while its downstream `B`
  stamps 4:59 and `B`'s downstream `C` stamps 4:58, so the values need
  not be monotonic along a replication chain and a computed lag can
  come out negative. Ordinary NTP skew is enough to produce this; the
  relativistic case (`vision.md#no-global-order-across-peers`) is the same phenomenon
  with no fix available even in principle. This is precisely why the
  field is barred from being an ordering key.
  Rules that follow for consumers: never sort by `group-observed-at`,
  never assume monotonicity along a chain, and treat a negative lag as
  **evidence of skew, surfaced as such** — not clamped silently to
  zero, which would hide a real operational problem (a badly-skewed
  member is worth knowing about), and not treated as corruption.
  Worth noting for `vision.md`: its no-cross-group-ordering argument is
  currently made entirely through the generation-ship thought
  experiment, which reads as exotic. Skewed clocks between two ordinary
  cloud groups are the mundane instance of the same structural fact,
  and are what operators will actually hit — a better lead example.
- Q: Who may supply `es-positions` on publish, given nothing can verify
  a claimed foreign position? — A: Position entries require a
  `replicate`-scoped identity on the target topic (a thread for
  `issue-019f6762-...-minimal-admin-scoped-authz.md`; until authz
  exists, accept and treat as claims). But the *timestamp* claim is
  accepted from anyone, because a publisher's own observation time is
  genuinely useful: "I noticed this at 5:00" against a commit at 6:00
  localizes the problem to client-side queueing, network trouble, or
  skew — none of which any server-side measurement can see. A scoped
  replicator can still forge entries; accepted, since verifying would
  mean querying the foreign group.
- Q: A client has no position to hang its timestamp on — so is the
  client's claim a scalar header, a position-less list entry, or folded
  into the first entry? — A: None of those. **The client gets a real
  position, because a client keeping a local log is a
  single-voter group** — already in `vision.md` (`vision.md#raft-of-one-is-a-local-log`): a
  raft-of-one "degenerates to a durable, ordered local log with a
  trivial, permanent self-leader," embedded as a library, syncing via
  the same `remote=` push/pull already designed for it. So the `group`
  slot legitimately holds the client's own group id (a self-minted
  UUIDv7, generated before login), and its entries are ordinary
  `(group, topic, log-index)` triples. No nullable position columns, no
  position-less entries, no glossary violation — a single-voter group
  is a **Group**, and `CONTEXT.md`'s **Instance** already permits
  joining "zero, one, or many groups."
  Consequence worth stating plainly: **the client/server distinction
  softens into a gradient.** A publisher is either a degenerate
  instance with its own id, log and positions, or a genuinely dumb
  caller with none — and the wire protocol treats the first as an
  ordinary upstream hop rather than a special case. Candidate name
  floated: **event-apprentice** (which would also give the open mascot
  issue, `issue-019f66ea-...-mascot-sorcerers-apprentice.md`, something
  to actually depict). Deliberately **not** added to `CONTEXT.md` yet:
  it would currently be a synonym for an existing raft-of-one
  **Instance**, and the glossary's job is to prevent exactly that kind
  of fragmentation. It earns an entry only if it names something the
  existing terms don't — most likely the *deployment topology* rather
  than the runtime object.
- Q: What must an apprentice persist for its positions to be safe under
  the merge key? — A: An **apprentice policy governed by a hard
  invariant**, not a single fixed choice:

  > An apprentice may reuse its group id across restarts **only if**
  > its index is durably monotonic across restarts. Lacking durable
  > monotonic indexing, it **must** mint a fresh group id at every
  > start.

  This makes the unsafe middle case structurally impossible rather than
  merely discouraged — a stable id with a resetting counter would
  re-emit index 0 after every restart, and `ON CONFLICT DO NOTHING`
  would swallow the collision silently instead of failing loudly.
  A single-voter JavaScript client with no persistent autoincrement is
  the motivating instance of the ephemeral branch. Worth sharpening,
  though: this is a **capability** question, not a language one — a
  browser can persist (IndexedDB/`localStorage`), so a JS apprentice
  takes the durable branch when it has verified durable state, and the
  ephemeral branch otherwise (private window, cleared storage, storage
  denied). The safe default is ephemeral until durability is confirmed.
  Consequences to carry: a client group id is **not** guaranteed stable
  or long-lived, so no consumer may treat one as a durable device
  identity; and ephemeral ids appear in downstream groups' stored
  provenance for as long as those events live, which is expected
  retention, not a leak.
### 2026-09-03

- Q: What does clients-are-raft-of-one-groups imply for `client-sdk`? —
  A: More than this issue can hold; written up in
  `issue-019f6761-...-client-sdk-crate.md` under "Two tiers" and
  "Engine strategy," with the scope narrowing recorded in
  `issue-019f6ce8-...-cross-language-sdk-generation.md`. In brief: an
  apprentice embeds a local engine *and* consumes a remote instance,
  which is the third case `vision.md`'s Library layering
  (`vision.md#library-layering-three-crates`) does not contemplate — so `client-sdk` becomes two tiers
  (thin wire client; apprentice), durability is an application property
  rather than a platform one (a web game vs. a PWA in the same
  browser), the two tiers must share one API surface with the durable
  backend separately loadable, and the engine is **bound, not ported**
  — UniFFI/FFI for mobile and server languages, WASM only for the
  browser's durable tier.
- Q: Does the `replicate`-scope gate recorded above survive? — A: No,
  it **collapses**, and the entry above is corrected. It rested on
  "only replicators forward copies," but an apprentice pushing its own
  copy upstream and a replicator forwarding a third party's are the
  same operation — `vision.md#upstream-never-dials` states it outright ("both are
  just the clinic acting as an ordinary outbound client of the
  upstream"). There is no publisher class to gate on, so position
  entries are governed by ordinary per-topic publish authz and remain
  unverifiable claims. What survives for the authz issue is narrower:
  whether a topic may be configured to refuse client-supplied
  provenance entirely.
- Q: Does the dumb-client tier survive the apprentice finding? — A:
  Yes, and it does real work. A caller with no durable log supplies no
  position entry and publishes fine, so apprentice-hood is a capability
  tier rather than a requirement — which is what makes the per-language
  question "N thin clients plus however many apprentices" instead of
  "N apprentices." It is also the same continuum as the id-stability
  invariant: no durable monotonic index → no stable group id → no
  positions.
- Q: Can the position set grow unbounded across repeated
  re-replication? — A: **No — corrected.** Merge idempotency bounds it:
  the key is `(event_id, group, topic, index)` with `ON CONFLICT DO
  NOTHING`, so re-arrivals converge rather than accumulate. A cycle
  `A→B→A` shows the mechanism — the event dedups on id, provenance
  merges, `B`'s entry is added once, and a second lap adds nothing
  because every entry is already present. The set is bounded by the
  number of distinct copies the event occupies, i.e. by (groups ×
  topics mirrored into), and nothing leaks over time since provenance
  rows FK-CASCADE off the event row.
  The real costs are different, and neither is runaway growth:
  - **Per-event overhead disproportionate to payload** — an event
    landing in 50 groups carries ~50 entries (group id, topic, index,
    two timestamps each), potentially multiple KB riding on a 200-byte
    payload.
  - **Quadratic cumulative wire bytes with chain depth** — each hop
    forwards everything it holds plus its own entry, so a chain of
    depth `d` transmits `1 + 2 + ... + d` entries in total, O(d²),
    even though no single copy's set is large.
  So sender-local policy is overhead control. That also strengthens the
  case for an **origin-only** default on efficiency grounds alone: the
  origin entry is the load-bearing one for provenance, and it is the
  single entry identical across every path anyway.
- Q: Where does forwarding policy live, given a realistic topology? —
  A: **Two knobs, at every hop**, not one sender-side setting — see
  "Policy" in Resolved design. The reference topology that forced this:
  many apprentices → one group per region → regions replicating to each
  other for DR. Each hop wants something different:
  - **apprentice → regional group**: `mine-only`. The client's own
    entry is the one thing only the client can observe (client→server
    lag), and it has nothing upstream to forward anyway.
  - **regional group → another region (DR)**: strip apprentice entries,
    keep the origin region's. Cross-region lag matters for DR; which
    individual client originated an event does not, and forwarding
    thousands of ephemeral apprentice ids between regions is pure
    overhead.
  - **MMO hub relaying for near-realtime player updates**: provenance
    off entirely.
- Q: Does "off entirely" reach the own-entry append, which we had made
  unconditional? — A: Yes — store policy `none` writes zero provenance
  rows and derives the local position on read from the event row's
  `topic` and `log_index`. The MMO case forced it: eliding on *forward*
  does not help, because the cost is local — a per-tick movement stream
  would still write a row plus two timestamps per event at ingest,
  exactly where such a topic is most sensitive. Reads keep an identical
  shape, assembled rather than stored. This partially reinstates the
  derive-the-local-entry option considered and rejected at the start of
  this session; it now applies to `none` specifically, while `full`
  stores the own entry as specced.
- Q: What are the send-policy modes, and which is the default? — A:
  `all` / `origin-only` / `mine-only` / `none`, defaulting to
  **`origin-only`**. Once growth turned out to be bounded by merge
  idempotency rather than unbounded, the policy became pure overhead
  control — and on those grounds `origin-only` wins by default: the
  origin entry is the load-bearing one for provenance, it is identical
  across every path, and it holds per-event size flat rather than
  growing with chain depth. In the reference topology (apprentices →
  regional group → cross-region DR) that also means most hops forward
  exactly one entry, which is what makes the O(d²) cumulative-wire
  concern largely evaporate in practice.
- Q: Should stripping be detectable, given it is lossy and silent? —
  A: Yes — `es-hop-count`, a scalar on the event row. See "Hop count"
  in Resolved design for the full shape. Three things make it cheap:
  the event row's existing `ON CONFLICT (id) DO NOTHING` already gives
  first-arrival-wins with no new mechanism; being one integer it
  survives store policy `none`, so provenance-off topics keep a minimal
  signal; and it counts forwards from `0`, so the un-stripped entry
  count is always `hop-count + 1`.
  The trap recorded alongside it: entry count versus hop count is
  diagnostic but not a simple inequality, because merging inflates and
  stripping deflates in opposite directions.
- Q: Does `group-observed-at` travel independently of the send policy,
  or is it implied by it? — A: Neither — **the nullability itself was
  wrong and is removed.** An entry travels complete or does not travel;
  `group-observed-at` is required. Spending an entry's bytes and then
  withholding the one field that makes it answer a question is a bad
  trade: a timestamp is a few bytes against ~40+ for group id, topic
  and index, so nullability bought almost no size saving while creating
  a configuration where provenance is present but timelessly useless —
  and under the `origin-only` default that would have been the *common*
  configuration, stranding the end-to-end lag measurement
  (`observed-at − origin's group-observed-at`) that
  `vision.md#clinic-ttls-must-span-disconnection`'s TTL-sizing question actually needs.
  The privacy argument, the only real case for it, dissolves:
  - *Cross-org leakage* — stripping B's timestamp while keeping B's
    entry still discloses that B touched the event, the more sensitive
    fact. Dropping B's entry (`origin-only`) covers it properly, so
    entry-level stripping strictly dominates field-level stripping.
  - *Unverified apprentice clocks* — a client with its clock set to
    1999 yields a nonsense timestamp, but that is **diagnostic, not
    harmful**, and matches the posture already committed to when a
    negative lag was made evidence of skew rather than something to
    clamp.
  Consequences: the policy model collapses back to one dimension (entry
  selection only); the column is `NOT NULL`; a timestamp-less entry is
  malformed and rejected in the pre-commit structural validation
  `events-api` already performs. The invariant also holds where nothing
  is stored — under store policy `none` the derived local entry's
  timestamp is the ingestion time already on the event row, the same
  single leader-assigned reading.
- Q (raised while propagating to `vision.md`, not yet answered): is
  "provenance is unverifiable" actually right? — A: **Not established.**
  This session concluded entries are unverifiable claims governed by
  ordinary publish authz, but that reasoning only considered
  verification *by querying the originating group*, which group-
  discovery scope forbids. `vision.md`'s pre-existing open question
  `4d36` proposes a third path never considered here: **cryptographic
  signing by the originating group**, which requires no dial-out and is
  therefore not foreclosed by anything decided this session.
  It also got more urgent rather than less, for two reasons that both
  arrived this session: **Event apprentice** means provenance entries
  now routinely originate from client-minted group ids and client
  clocks — the least trustworthy inputs in the system — and an
  apprentice position is never dereferenceable, so nothing can
  cross-check it even in principle. Fog of war and audit reasoning both
  assume provenance is true.
  Left as `4d36`'s problem rather than resolved here; `vision.md`'s
  section and open-question entry are both annotated with the
  sharpening.
- Q: How much of the security model does provenance have to solve? —
  A: **None of it, and it should not be designed as if it did.** The
  wider surface — authorization, input validation, signing, transport
  interception, revocation — is unsettled and stays out of scope here.
  The working assumption is that at least group-to-group mutual
  authentication and authorization will be settled before adoption
  anywhere real, so provenance must not be contorted to remain
  trustworthy in a world where an anonymous peer can push into a mirror
  topic; that world is not the target. Recorded in `vision.md`'s
  Authentication and authorization section as an explicit scope
  assumption, which also narrows `4d36` usefully: the live question is
  not "can anyone forge provenance" but "does an *authenticated*
  group's claim about *another* group's position need signing on top of
  that."
- Q: Where should terminology land for a collection of apprentices? —
  A: `CONTEXT.md`'s **Group** now records **sorcerer group** as an
  acceptable synonym rather than something to avoid, and as actively
  preferable where bare "group" is ambiguous. The motivating case: a
  collection of **Event apprentices** is naturally "a group of
  apprentices," which is a plain-English collection and not a consensus
  unit — the `sorcerer` prefix disambiguates the consensus unit without
  adding a second concept.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
