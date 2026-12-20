# Event/bundle mechanism (real Event type + atomic bundles)

> **Resolved 2026-09-17 — both increments this issue owns are
> implemented, and increment three was never its work.** A bundle is
> one RAFT entry carrying 1+ events, validated at two gates and demuxed
> into a global per-group event store. Increment one built the wire
> format, the codec and Gate 1 (`event-sorcerer-sdk/src/bundle/`);
> increment two built Gate 2 and the store it writes into
> (`storage/demux.rs`, `storage/event_store.rs`), log-anchored TTL
> eviction and its driver (`ttl.rs`), and removed the `applied`
> scaffolding table so a **Checkpoint** carries the event store rather
> than the entries it came from.
>
> What remains under this issue's name is increment three — the
> `POST /events/v1/{group}` routes, the WebSocket path, and the
> multipart response — and it belongs to
> `issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` and
> `issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
> rather than here, as the Next steps section has said since the grill.
> `/client/write` remains the toy harness, now speaking the real wire
> format. `multi-group-instantiation-routing` is unblocked: it can
> submit a real `group.created` + `topic.created` atomic bundle.
>
> Two things are deliberately left open and are recorded rather than
> resolved: **chunk size** (`DEFAULT_MAX_EVENTS`, reasoned about and
> unmeasured, since the benchmark that would settle it is the
> applier-throughput benchmark that does not exist), and **where event
> bodies physically live**
> (`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`,
> which would change the demux's write target without changing its
> semantics).

**Status (2026-09-17):** design settled for the wire format and the
validation gates. **Increments one and two are implemented** (see Next
steps); increment three remains, and belongs to `events-api` and
`multi-group-instantiation-routing` rather than here. **The
eviction-determinism block is lifted.**
`resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`
is resolved: routine TTL eviction is no longer a local wall-clock
sweep but an ordinary log-anchored event carrying a leader-stamped
cutoff (`docs/adr/0005-log-driven-ttl-eviction.md`), so the event
store is a deterministic function of the log prefix and Gate 2's
dedup reads a substrate every member agrees on at a given log index.
Increment two inherits that mechanism's implementation along with the
dedup path, because it builds the two things the handlers need: the
event-store schema carrying `delete_after`, and the event-kind demux
they dispatch from. `global-per-group-event-store` settles the shape
of both but files no implementation step, so there is nowhere else for
them to land. The chunk's SQL shape needs no further design — it is
pinned by `turso-conformance/tests/claim_bounded_eviction_chunk.rs`.
Where event bodies physically live remains open — see
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`,
itself still exploratory — but it **does not gate this increment**:
it would change the demux's write target without changing its
semantics, so the demux can be written now and retargeted later.

The wire and storage model below supersedes several things
`vision.md` still states — in particular the
`atomic`/`lenient` demux policy (replaced by one `es-atomic` header
defaulting to atomic), "a bundle is itself an event" (a bundle has an
address, not an identity), and the three-component event position
(now four). Plugin lifecycle was spun out to
`issue-01a08744-...-plugin-lifecycle.md`.

## Context

Nothing in the codebase implements a real event type or the `atomic`
bundle policy vision.md's Consistency and replication section
describes. `EventSorcererNode::submit` today only takes a raw
`Vec<u8>` — `api/src/routes/client.rs`'s own doc comment calls it "this
milestone's toy state machine," with no event-kind, topic, or
bundling concept at all. Grepping the codebase for `group.created`,
`topic.created`, `atomic bundle`, or any `Event` type turns up nothing
outside vision.md's prose.

This surfaced while grilling
`issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
("Multi-group instantiation & routing"). That issue's group-bootstrap
step wants to submit a real `group.created {id: group-id, name, rbac}`
followed by `topic.created` for a group's standard topics (e.g. its
metrics topic), atomically — vision.md's "Group bootstrap is an atomic
event bundle" (Consistency and replication section, `vision.md#group-bootstrap-metadata-projections`).
That requires:

- A real `Event` type: kind (`es-event-kind`, e.g. `topic.created`),
  topic, payload — replacing the current raw-bytes toy state machine.
- All-or-nothing bundling — vision.md describes this as a
  `multipart/mixed` demux mechanism (`vision.md#bundle-atomicity-atomic-or-lenient`) governed by an
  `atomic`/`lenient` policy. That axis is retired below in favour of a
  single `es-atomic` header defaulting to atomic; bootstrap needs the
  atomic behaviour, which is now the default rather than an opt-in.
- A state machine that actually interprets these events (today's just
  appends bytes) — likely overlapping with `per-group-storage-layout`
  and `events-api`'s scope.

This is squarely `events-api`'s and `per-group-storage-layout`'s
territory, not `multi-group-instantiation-routing`'s — which is why it
was spun out as its own issue rather than absorbed there.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::submit` takes
  raw `Vec<u8>`; this is what needs to grow into (or be wrapped by) a
  real event/bundle submission API.
- `api/src/routes/client.rs` — the current toy `/client/write`,
  `/client/read` harness; its doc comment already flags the state
  machine as a placeholder.
- `vision.md` (Consistency and replication section, `vision.md#group-bootstrap-metadata-projections`) —
  the `group.created`/`topic.created` atomic-bundle bootstrap model.
- `vision.md` (`vision.md#publish-header-set` through
  `vision.md#bundle-atomicity-atomic-or-lenient`) — `es-event-kind`, `atomic` bundle
  policy, `multipart/mixed` demux mechanism.
- `event-sorcerer-sdk/src/types.rs` — `AppRequest { payload: Vec<u8> }`
  (openraft's `D`) and `AppResponse { log_index: u64 }`, the two types
  this issue actually changes.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — today's trivial
  identity `apply()`, which must become the demux + two-gate validator.
- `CONTEXT.md` — **Bundle**, **Event position**, **Event provenance**,
  all touched by this grill.
- `issues/issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md` —
  owns the route handlers, header set, and subscribe semantics.
- `issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
- `issues/issue-019f6bef-...-global-per-group-event-store.md` — the
  shared-table design this grill leans on, and now owns the topic
  questions raised here.
- `issues/issue-01a08744-...-plugin-lifecycle.md` — spun out of this
  grill; owns everything about plugins except their bundle-facing
  contract.
- `~/c3/crates/hub/src/batch_events.rs`,
  `~/c3/crates/hub-client/src/batch.rs`,
  `~/c3/crates/hub-proto/src/webhook.rs`, and
  `~/c3/issues/resolved/resolved-019f5bf0-...-bundled-event-delivery.md`
  — the shipped implementation of this wire shape (see Prior art).

## Blocking

- ~~`issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`~~
  — **unblocked as of increment two (2026-09-17).** That issue's
  group-bootstrap step wanted to submit a real
  `group.created`+`topic.created` atomic bundle, and can: parts demux
  in order inside one transaction, a part may publish into a topic an
  earlier part created (topics are labels, so that costs nothing), and
  a rejected part rolls the whole bundle back under the default
  `es-atomic: true`. No placeholder raw-byte marker is needed. What
  that issue still owns is `{group}` scoping — this mechanism is
  single-group, and nothing here routes by group.

## Prior art: `~/c3`'s shipped `multipart/mixed` batch endpoint

This design's wire shape already shipped somewhere — in `~/c3`, whose
own issue
(`issues/resolved/resolved-019f5bf0-...-bundled-event-delivery.md`)
records the shape as **"modeled on `github.com/earlye/event-sorcerer`."**
The idea originated here, was implemented there first, and comes back
with lessons this repo's prose hasn't absorbed. Three implementations
to read:

- `crates/hub/src/batch_events.rs` — `POST /events/v1/batch`, the
  `multipart/mixed` ingest side (per-part MIME headers carry each
  event's chain fields; `parse_mixed_boundary` hand-rolled because
  `multer::parse_boundary` hardcodes `multipart/form-data`).
- `crates/hub-client/src/batch.rs` — the client encoder.
- `crates/hub-proto/src/webhook.rs` — a *second*, independent use of
  the same 1-part/N-part convention, and the one that surfaced the
  nesting ambiguity below.

Transferable lessons:

1. **The 1-part/N-part convention is ambiguous if the N-part envelope
   uses `multipart/mixed` itself.** A lone part whose own
   `Content-Type` is `multipart/mixed` (a forwarded MIME document) is
   indistinguishable from an N-part envelope on decode. c3 reserved a
   distinct media type (`multipart/x-webhook-mixed`) for the envelope
   only. vision.md currently specifies bare `multipart/mixed`, so the
   same latent bug is in this design.
2. **Validate every part before opening the transaction.**
   Content/validation failures are permanent — reject the whole batch,
   name the bad parts, never retry. Infra failures *even mid-
   transaction* stay transient and blindly retryable, precisely
   because atomicity leaves no partial state to duplicate.
3. **Per-part diagnostics must aggregate.** A large batch failing
   validation must emit at most one diagnostic event, not one per
   part — relevant to this design's `bundle.rejected` failure-routing
   option.
4. **Bundles need an explicit size cap.** c3's bound was broker
   transaction/message-size limits; ours is RAFT entry size.

One empirical gotcha that does *not* transfer: `multer` fails to parse
a part with a completely empty header section. Moot here — `es-topic`
is required on every part, so no part is ever headerless.

## Decided design (grill 2026-09-03..11)

**A bundle is exactly one RAFT log entry carrying N sorcerer events.**
Not N entries committed together: RAFT has no cross-entry transaction,
so appending N entries and hoping all commit is precisely the
half-landed state `atomic` exists to prevent. One entry gets atomicity
structurally — a single deterministic `apply()` demuxes N parts into
their per-topic tables (`per-group-storage-layout`) inside one
`turso_core` transaction, identically on every replica.

Consequences:

- **`atomic` vs `lenient` is not a log-shape difference.** Both are one
  entry; the knob is purely a demux-time policy inside one `apply()`
  (`lenient` = per-part `ON CONFLICT DO NOTHING`, each part
  independent; `atomic` = the whole demux rolls back together). This is
  a considerably smaller mechanism than vision.md's prose implies.
- **Bundle size is bounded by one RAFT entry and one `apply()` pass.**
  event-sorcerer imposes no cap of its own; it is configurable. Note
  this is purely a **Gate 1** admission-control knob, never a Gate 2
  one — a size limit consulted at apply time could make replicas
  disagree, whereas one consulted before the entry is proposed cannot.
  It therefore doesn't have to be a replicated, group-scoped fact the
  way plugin optionality does; a leader-local setting is sufficient,
  with the ordinary consequence that the effective cap can change with
  leadership, exactly as a rate limit would.

<a name="bodies-copied-at-demux"></a>
**Bodies are copied into event rows at demux; the bundle is not a
storage location.** `apply()` splits the multipart message into parts
and inserts them into the global per-group event store
(`global-per-group-event-store`) inside one transaction — split =>
`parts[]` => `BEGIN` => `INSERT`xN => `COMMIT`. Nothing retains the raw
multipart message past that point.

<a name="pointer-design-rejected"></a>
Considered and rejected: **a `bundles` table holding the raw message,
with event rows as `(bundle-id, offset)` pointers into it.** Genuinely
attractive — zero-copy demux, verbatim bytes retained for future
signature verification, and bundle membership becomes a *column*
rather than a link, which is the categorically correct framing
(membership locates an event; it does not reference another event —
exactly ADR-0001's distinction). Rejected on retention grounds: an
event row would then be an *index entry*, so evicting it deletes a
pointer and leaves the body live inside the bundle blob until every
part of that bundle expires. That breaks the stated compliance
motivation behind `events-evict-immediately`, per-event `delete_after`,
and `topic.changed { recalculateExisting }` — all three would delete
the index and leave the secret readable. TTL alignment can't rescue it
either, since bundles are inherently cross-topic (group bootstrap
bundles `group.created` + `topic.created`; an ack bundles follow-ons
bound for arbitrary topics), so one never-TTL part pins every
short-TTL part's body in the same blob.

<a name="bundles-table-recouples-compaction"></a>
Also noted while rejecting it: a separate `bundles` table would
substantially re-propose the `sorcery_events` pre-routing table that
`per-group-storage-layout` already rejected, on that issue's own
grounds — the RAFT log *is* the durable ordered landing zone for the
raw entry. And sourcing bodies from it past `apply()` would re-couple
RAFT compaction to TTL, the precise coupling that issue's central
decision exists to break.

**The retention objection has an answer, so that rejection is no longer
final** — see
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
What made the pointer design fail was that evicting an event deleted
only the pointer and left the body readable. Two shapes remove that.
Where each part is its own file, eviction is a real `unlink` and the
bytes are gone with the row. Where parts share a file, the part is
encrypted under its own key held in the event row, so deleting the row
destroys the key and the bytes become unreadable without any mutation —
which also keeps the stored bundle immutable, the property that lets a
**Checkpoint** over a file set be taken by hardlinking rather than by
copying under a lock. The key must be assigned by the leader and
carried in the entry, the way `es-ingested-at` is: a key that can be
re-derived is not destroyed by deleting the row.

The second objection above — that a bundles table re-proposes a
pre-routing table and re-couples compaction to TTL — has a separate
answer, and it is the load-bearing one. The coupling only arises if the
log and the store are the same bytes with one lifetime. Given one
physical copy per member referenced by two names, TTL unlinks the
store's name and compaction unlinks the log's, the blocks are freed when
the last name goes, and neither cadence constrains the other.

**This pushes the global event store over the per-topic-table split.**
`per-group-storage-layout` and `global-per-group-event-store` are
openly in tension over which layout wins; a single atomic
multi-row insert across parts bound for different topics is
considerably more natural against one shared table than across N
dynamically-named ones.

**An event's position is `(group, index, part, topic)`** —
`index` the RAFT entry the bundle arrived in, `part` the event's
ordinal within that bundle. Forced by the one-entry decision: group
bootstrap puts `group.created` and `topic.created` in one bundle, both
bound for the group-topic, so the old three-tuple gave them identical
positions. The tuple is ordered identifying-prefix-first: `(group,
index, part)` is what makes a copy unique, and `topic` trails
because it does not participate in identity at all.

Rejected: **making `index` an ordinal within the topic.** Topic
ordinals aren't recoverable — they'd be derived from `MAX()`, but TTL
eviction can empty a topic completely, restarting the counter at zero
and silently reusing positions on exactly the low-traffic topics most
likely to fully evict. Avoiding that needs a durable per-topic
high-water mark, which is then a hot row every append must
read-modify-write, contending with the `BEGIN CONCURRENT` throughput
`per-group-storage-layout` is counting on. The RAFT index is given
rather than derived, monotonic forever, never renumbered by
compaction, and identical on every replica by construction.

**This also settles bundle membership with no new mechanism.** Every
event sharing a `(group, index)` arrived in the same bundle — so
membership is a property of position, needing no `bundle_id` column,
no bundle event in the group-topic, and no `physical` link. It reaches
the same conclusion the rejected pointer design was groping toward
(membership *locates* an event, it doesn't *reference* another one —
ADR-0001's distinction), without the retention leak. vision.md's "a
bundle is itself an event, referable from its own parts' `es-links`"
(`vision.md#bundle-is-itself-an-event`) is superseded.

**Taxonomy, aligned across the two levels:** a **bundle** is a RAFT
message — one multipart MIME message carrying 1+ events, one RAFT log
entry — addressed `(group, index)`. An **event** is a single MIME
message, addressed `(group, index, part)`. A bundle therefore has an
*address* but no *identity*: it is not an event and needs no UUID,
which is why the earlier "the bundle gets its own `es-id`" idea felt
forced. An event has both. "1+ events" also removes vision.md's
1-vs-N special case — a one-event bundle may skip the multipart
wrapper on the wire but is still a bundle, still part 0.

Rejected spelling: `raft-id`. It is an ordinal, per-copy, and changes
on replication — precisely what `CONTEXT.md`'s **Event identity** (a
permanent UUID shared across every copy) is not, and that glossary
flags conflating the two as a real bug in earlier drafts. `index` it
is. `vision.md`'s `es-positions` element becomes `{group, index, part,
topic, observed-at, group-observed-at}`.

**Consequence to propagate:** a subscriber's cursor now lives in
group-log space, not topic space — a topic subscriber's cursor
advances when unrelated topics commit, and it can't count how many
events in its own topic it skipped. `events-api`'s
`?since=`/`?until=`/`?length=` semantics need to say so.

<a name="apply-must-be-total"></a>
**Validation happens at two gates with different jobs, because
`apply()` must be total.** Once an entry commits, every replica must
apply it forever, including replicas that join later and replay it —
so `apply()` must map every possible input to a defined outcome.
Crucially, *reject* is a fine outcome: a deterministic rejection is
not a poison pill, since every replica independently decides "no" and
moves on. The poison pill is only an `apply()` that errors or panics.

- **Gate 1 — before the entry is proposed, on the leader's request
  path.** Everything decidable from the bytes alone: the MIME body
  parses, every part carries `es-topic`/`es-id`/`es-event-kind`,
  `es-links` is a JSON object of ids, `es-positions` parses,
  percent-decoding succeeds, the size cap holds. Failure is a 400
  naming the bad parts and nothing enters the log. This applies
  regardless of the atomicity knob: **`lenient` never means "tolerate
  a malformed part,"** only "tolerate a dedup conflict."

<a name="gate-2-is-deterministic"></a>
- **Gate 2 — at apply time, on every replica.** Dedup conflicts, plus
  topic and authz concerns. These can't be settled at Gate 1 because
  another entry can commit between the leader's check and the apply,
  but they are perfectly deterministic at Gate 2 since the state they
  read is an Atomic-tier projection maintained by the same `apply()` —
  every replica sees identical state at that exact log index. This is
  the payoff of `per-group-storage-layout`'s argument that routing and
  authz need Atomic tier specifically.

Gate 2 failures are what the atomicity and failure-routing knobs
govern; Gate 1 failures need no routing at all, since the caller is
still on the connection. The invariant tying them together: **Gate 2
must never fail for anything Gate 1 could have caught.** Gate 1 keeps
the log clean; Gate 2 stays deterministic. The leader may *also* run
an optimistic topic/authz check at Gate 1 for a fast, friendly
rejection, but it has no correctness role and can produce false
rejections, so it can never be the only check.

**A part may publish into a topic created by an earlier part of the
same bundle.** Parts apply in order inside one transaction, so this
costs nothing, and "create a topic and seed it, atomically" is a
genuinely useful primitive. Consequence: **Gate 1 does not check topic
existence at all** — not "auto-create so the check passes," but no
check, since it could never be authoritative anyway and would have to
simulate the bundle's own creations.

**`AppRequest` carries the multipart bundle as raw bytes.** Today
`event-sorcerer-sdk/src/types.rs` has `AppRequest { payload: Vec<u8> }`
as openraft's `D` — the replicated log entry payload — and `submit()`
wraps a bare `Vec<u8>`. Since a log entry *is* a bundle, this is the
one concrete code change the issue implies, and the only part buildable
against today's tree.

<a name="entry-payload-is-raw-bytes"></a>
Rejected: **a parsed `AppRequest { parts: Vec<EventPart> }`**, headers
and body split out on the leader and replicated as a structure.
Replication correctness would then depend on serde round-tripping
identically across every build in the group — a new way for members to
disagree — and the original bytes are lost, which forecloses signature
verification later. Raw bytes give the strongest determinism story
available ("the log holds exactly what the client sent"), and they
satisfy the verbatim instinct behind the rejected pointer design
*without* its retention leak, because the bytes live in the RAFT log
where compaction bounds them rather than in the event store where
`delete_after` would have to reach them.

The re-parse cost is not a new category of work: a replica
deserializing a struct is parsing too. And the leader need not discard
its Gate 1 parse — it can proceed straight to its own local apply with
it.

**Constraint on reusing that parse: it must be the parse of the bytes
actually replicated, not of the client's request.** The leader *does*
mutate the bundle before proposing —
`global-per-group-event-store` requires `ingestion_time` to be
"leader-assigned pre-commit and carried inside the log entry, never
`now()` read in `apply()`," or members compute different
`delete_after` values and diverge, and it must be the same reading as
the event's provenance `observed-at` rather than a second clock read.
So the ordering is **stamp, then parse once, then replicate the
stamped bytes** — parse-then-stamp would leave the cache describing
bytes that no longer exist.

**This splits the own-position provenance entry across two moments.**
Its timestamp half is leader-stamped pre-commit (above); its `(index,
part)` half cannot be, since the log index does not exist until the
entry commits — so every replica fills that at apply, deterministically,
the index being known by then and `part` being the ordinal. Not a
contradiction of `CONTEXT.md`'s "an entry travels complete or does not
travel": that rule governs an entry crossing a group boundary on the
wire, not how the local entry is assembled before it first exists.

**`AppResponse` changes too.** `log_index: u64` cannot describe a
bundle; it becomes per-part outcomes and addresses — the server side of
the `multipart/mixed` response, roughly `Vec<{ part, index, outcome }>`.

**`atomic`/`lenient` is replaced by one header, `es-atomic:
true|false`, defaulting to `true`.** vision.md's version has `lenient`
as the *default*, which quietly gives callers partial landings unless
they opt out; the default flips. The framing also changes from a demux
policy to a validation granularity: `true` validates bundle-at-a-time,
`false` event-at-a-time. It is always one SQL transaction either way —
the header decides whether a part's rejection is fatal to that
transaction or merely omits that part.

**The header governs exactly one of the three failure classes — and,
within that one, only *part-scoped* verdicts (see below):**

- **Gate 1, malformed input** — always fatal to the whole submission,
  both modes, 400. A malformed part means the caller has a bug, and
  dropping it while committing the rest hides that bug permanently.
- **Gate 2, dedup conflict** — always a no-op, both modes
  (`ON CONFLICT DO NOTHING`), transaction commits intact. Not a
  failure.
- **Gate 2, policy/plugin/topic rejection** — the header's actual
  scope. `true` rolls the bundle back; `false` omits the part and
  commits the rest.

This is also why the original `atomic`/`lenient` axis was
over-specified: vision.md treats the two behaviours as conflicting,
but a dedup conflict handled as a no-op *is* lenient's behaviour
inside a fully atomic commit — 99 inserts and one no-op, one
transaction. vision.md nearly says so itself ("a retry after a
rollback starts clean, with nothing to dedup-conflict against"). What
genuinely needs a knob is only policy rejection, and only for callers
batching for throughput rather than atomicity (c3's watchdog case,
whose own issue says it "only needs the round-trip reduction, not
atomicity").

**The response is `multipart/mixed` in both modes** — one part per
submitted part, carrying outcome plus assigned position. Non-atomic
needs it to report which parts landed; atomic needs it too, since the
caller wants each event's position. Composes with the range-read route
that already returns multipart.

**The outer message still carries headers even though the bundle is no
longer an event.** `es-atomic` is a property of the submission,
not of any part, and lives on the HTTP request or WS frame. For a
lone event with no multipart wrapper it is moot rather than an error.
**Accepted only on the outer message** (the multipart wrapper), never
on a part — a part carrying it is a Gate 1 rejection rather than a
silently-ignored header, so a caller who believes they set per-part
atomicity finds out rather than getting surprising behaviour.


**A plugin verdict has a scope, and `es-atomic` governs only one of
them.** The header was first recorded as though every rejection were
part-scoped. It isn't — an actor with no publish rights does not get 99
of 100 events through by setting `es-atomic: false`. Three scopes:

- **Part-scoped** — "part 3 targets a topic you may not write." What
  the header governs: roll the bundle back, or omit the part and commit
  the rest.
- **Bundle-scoped** — a cross-part invariant, e.g. "this bundle
  disables rbac without replacing it." Rejects the whole bundle
  *regardless of the header*: the plugin is asserting a coupling
  between parts that `es-atomic: false` claimed did not exist.
- **Submission-scoped** — "you may not create events at all," actor
  suspended, group read-only. Rejects everything, header irrelevant,
  and it never needed to inspect the parts at all.

**Plugins therefore need an optional, side-effect-free validation entry
point callable at Gate 1.** Otherwise plugins run only in `apply()` —
Gate 2, *after* the entry has committed — so an unauthorized publisher
burns a full quorum round-trip and a durable log entry before being
told no, and that entry sits in the log until compaction. That is
`publish-path-abuse-mitigation`'s complaint applied to authz, where it
is worse than for dedup: spam from an actor with *no* rights should be
the cheapest rejection in the system, not the most expensive.

Explicitly **not** a correctness mechanism — it is speculative,
evaluated against leader-local state outside any transaction, and may
be wrong in both directions (a false reject is safe, the caller
retries; a false accept merely costs a commit), the same standing
already given the optimistic topic/authz check above. Two constraints:
it must be side-effect-free, so a plugin that *produces* state cannot
expose one and simply forgoes fast-rejection; and plugins then run
twice per bundle on the happy path, which adds no determinism surface,
because Gate 1's verdict is never trusted — only Gate 2's.

**Per-part verdicts are diagnostics, not partial-commit instructions**
(in atomic mode). Any rejection rolls everything back, so the verdict's
job is to name which part failed and why for the 400 or the
`bundle.rejected` event — and per c3's lesson 3, a large bundle must
aggregate those into one diagnostic rather than N.

**What the plugin contract owes to bundles** (the rest lives in
`issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`):

- **The plugin set is frozen for the duration of one entry's apply** —
  lifecycle events take effect at the entry boundary, never mid-bundle.
  Without this, `[disable{rbac}, ...]` makes disabling authz
  self-authorizing: anyone who can publish a bundle turns rbac off in
  part 0 and sails through the rest. Note this is a deliberate
  *exception* to "parts apply in order," sitting next to the exception
  in the other direction — a part may publish into a topic an earlier
  part created. Topic creation takes effect immediately within the
  bundle; plugin changes take effect at the boundary. Defensible (one
  is data, the other is the machine doing the applying) but it must be
  written down as a deliberate split rather than discovered later.
- **Plugins are invoked per-part, with the whole bundle as context** —
  what came before (already applied), what comes after (not yet), and
  the resulting plugin set. The alternative, one up-front call
  returning all verdicts, forces plugins to *simulate* intra-bundle
  effects, which is deterministic but a rich source of subtle bugs.
  Under event-at-a-time validation the context must report what
  actually applied, not what was submitted, or a plugin authorizes a
  later part against a state that never existed.

<a name="plugin-effects-inside-transaction"></a>
- **A plugin's effects must live entirely inside the transaction.**
  Anything outside SQL survives a rollback and breaks all-or-nothing.

**Plugin upgrade is a second atomic-by-necessity bundle**, alongside
group bootstrap — both control-plane lifecycle bundles.
`[plugin_disable{v1}, plugin_enable{v2}]` is one entry, so no index
exists at which neither is active. Under event-at-a-time validation the
enable failing would leave the group open, persisted. Details in
`issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`.

## Exploratory material, propagated out (2026-09-11)

Nothing from this grill is left parked here. Where it landed:

- **Topics as labels; one shared table vs. per-topic tables; the
  registry as an optimization rather than a source of truth; whether an
  unknown topic auto-declares; the group-level governing TTL** ->
  `issue-019f6bef-...-global-per-group-event-store.md`, which owns
  `delete_after` and the shared-table design, with a back-reference in
  `resolved-019f67cd-...-per-group-storage-layout.md`.
- **Whether RBAC/TTL/registry are plugins or core, and the constraint
  that optionality must be group-scoped rather than per-instance** ->
  `issue-01a08744-...-plugin-lifecycle.md` (open questions).
- **MVCC verification becoming load-bearing** ->
  `resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`,
  **since resolved on main**: both claims verified green against turso
  `4b59a37`, and per-topic tables are retired outright rather than kept
  as a fallback (ADR 0004). The `(group, index, part)` address, which
  avoids a per-topic counter precisely because it would have been the
  one genuinely contended row, is settled by that result.
- **Topic-name flooding as a quota dimension** ->
  `issue-019f68f4-...-publish-path-abuse-mitigation.md`.
- **Group-log-space subscribe cursors, the multipart response shape,
  `es-atomic`, and the two validation gates as route behaviour** ->
  `issue-019f6760-...-events-api.md`.

## Next steps

### Increment one — **done** (2026-09-11)

1. ~~**`AppRequest`/`AppResponse`**~~ — `AppRequest { message: Vec<u8> }`
   carries the encoded bundle; `AppResponse` is `index` plus per-part
   outcomes, matching the `(group, index, part)` address.
2. ~~**A shared MIME encode/decode helper**~~ —
   `event-sorcerer-sdk/src/bundle/`, with the percent-encode/decode pass
   for free-text header values. Hand-rolled: `multer` copies the whole
   body into its own `BytesMut` regardless of input and copies again in
   `Field::bytes()`, and none of the surveyed crates parse a *complete*
   message without email semantics that would break byte-exactness (see
   `zero-copy-event-payload-path`).
3. ~~**Gate 1**~~ — `bundle/validate.rs`, called from
   `EventSorcererNode::submit_bundle`, including the side-effect-free
   `BundleValidator` hook and the three verdict scopes.
5. ~~**Aggregated diagnostics**~~ — `RejectionReport` is one aggregate,
   never one report per part.

Two decisions taken during implementation that the design had left
implicit:

- **The envelope's media type is `multipart/x-es-bundle`, not
  `multipart/mixed`.** The prior-art section flagged the nesting
  ambiguity as a latent bug in this design; this is the fix. A reserved
  token means a lone event whose own payload is a MIME document cannot
  be mistaken for an N-part envelope.
- **`es-ingested-at` is the outer header carrying the leader's single
  clock reading**, and Gate 1 rejects a caller-supplied one rather than
  overwriting it silently.

### Increment two — **done** (2026-09-17)

4. ~~**Gate 2 in `apply()`**~~ — `storage/demux.rs`: ordered demux of
   parts into the event store in one transaction, own-position
   `(index, part)` fill, dedup as `ON CONFLICT DO NOTHING`,
   rollback-or-omit per `es-atomic`, and per-part outcomes that mean
   something. The schema is `storage/event_store.rs`; the per-entry
   rollback is a savepoint named `entry_{index}`, so an atomic
   rejection unwinds its own entry without discarding its batch-mates.

   The two questions that blocked it are now resolved in
   `global-per-group-event-store`: an unknown topic is **created on
   publish unless a plugin objects** (so Gate 2 creates it in the same
   ordered transaction as the part referencing it — the same mechanism
   that already lets a part publish into a topic an earlier part
   created), and the group-level **governing TTL is a ceiling**,
   `effective = min(requested, governing)` with `NULL` counting as
   infinity, settable to unlimited.

   It was blocked instead on
   `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`,
   now resolved. Dedup is `ON CONFLICT DO NOTHING` against live event
   rows, so the verdict depends on whether an expired row is still
   present — and a self-paced local sweep made that a function of each
   member's own clock rather than of the log, so two members applying
   the same entry could reach different verdicts and diverge. Routine
   eviction is now an ordinary log-anchored event carrying a
   leader-stamped cutoff (`docs/adr/0005-log-driven-ttl-eviction.md`),
   applied at a known log index on every member. As that issue
   forecast, nothing else in increment two moved; only the trigger for
   the delete changed.

   That resolution also hands increment two the mechanism itself, since
   this is the increment that builds the schema and the demux it needs.
   Increment two therefore adds two more handlers, `events.ttl_chunk`
   and `projection-entry.ttl_chunk`, each executing a bounded chunk
   against the carried cutoff, plus the `ttl-manager` client loop that
   proposes them and closes on the `AppResponse`. The projection
   demux's conditional-ordering guard
   (`vision.md#conditional-ordering-guard`) is the second apply-time
   reader that makes the second handler necessary.

   The chunk is the subselect spelling rather than
   `DELETE ... ORDER BY ... LIMIT`, which turso rejects in the
   translator, and its `ORDER BY delete_after, id` is load-bearing
   rather than cosmetic — see `docs/adr/0005-log-driven-ttl-eviction.md`
   for why, which is that members may legitimately differ in physical
   storage shape, so an unordered `LIMIT n` is not a group-wide
   constant. Both the spelling and the ordering are pinned by
   `turso-conformance/tests/claim_bounded_eviction_chunk.rs`, so no
   design question about the chunk's SQL remains.

   **Chunk size is the one open number**, and it lands here rather than
   in a separate issue because it measures per-chunk stall against log
   traffic on this increment's own schema, which nothing earlier has.
   It is reasoned about but unmeasured
   (`issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md`,
   Open questions), as is applier throughput — the two wanted
   benchmarks are the same benchmark.

5. ~~**Remove the `applied` table.**~~ Gone, along with
   `read_applied()`. `build_snapshot`/`install_snapshot` now carry
   `Vec<StoredEvent>` — the event store, which is the state machine's
   actual state — rather than a set of raw bundles a member would have
   had to re-run `apply()` over at install time. `/client/read` and
   `api/tests/cluster.rs` observe the event store instead, which also
   made the test's unit of observation one *event* rather than one
   entry: a two-part bundle is two rows sharing a log index.

Decisions taken during implementation that the design had left
implicit, recorded the way increment one's were:

- **The requested and governing TTLs needed carriers, and they are
  `es-ttl` and `es-governing-ttl`.** The design settled
  `delete_after = ingestion_time + min(requested, governing)` without
  saying how either reaches `apply()`. `es-ttl` is per-event
  milliseconds, absent counting as infinity so it clamps to the
  ceiling. `es-governing-ttl` is **outer-only and leader-stamped beside
  `es-ingested-at`**, not read from each member's configuration: the
  clamp happens at apply time, so a member consulting its own config
  computes a different `delete_after` — exactly the divergence the
  `ingestion_time` rule exists to prevent. The ordinary consequence is
  that the ceiling in force is whichever leader accepted the bundle,
  the same property the size cap has, and it dissolves once group
  configuration is itself replicated state: the leader then stamps from
  there and members are unaffected.
- **A chunk carries no `cutoff` field — the cutoff is the entry's own
  `es-ingested-at`.**
  `issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md#ttl-chunk-event-kinds`
  spells the payload `{ cutoff, max_events }`, but a cutoff in the body
  arrives from the client, while ADR 0005's requirement is that it be
  *leader-stamped*. The entry
  already carries exactly one leader-stamped clock reading, and a
  second would have no defined relationship to the first. So the body
  is `{ max_events, projection_type? }` and the cutoff is read from the
  header. This also makes the chunk's determinism the same fact as the
  ingestion stamp's, rather than a second thing to maintain.
- **A `ttl_chunk` event is not itself stored.** Retaining the evictor
  would subject it to its own eviction, and nothing needs to replay it:
  a chunk is convergent, not idempotent. Its handler fires and the
  entry leaves no row.
- **`projection-entry.ttl_chunk` carries its projection type** and
  resolves `{type}_projections`, rejecting deterministically when no
  such table exists. Table existence is apply-visible — every table
  comes from `INIT_SQL`, identical on every member, or from `apply()`
  itself — so the rejection is identical everywhere rather than a
  member-local accident. Nothing builds those tables yet, so in
  production this handler currently always rejects; it goes live
  unchanged when the projections API lands. The alternative,
  enumerating projection tables from the schema, would have been
  `apply()` reading storage shape.
- **Dedup is a read followed by an insert**, with `ON CONFLICT (id) DO
  NOTHING` kept on the insert. The read decides the outcome from
  apply-visible state rather than from an engine rows-changed
  statistic; the clause keeps a conflict from being able to abort the
  transaction its bundle-mates are landing in.
- **An atomic rollback restates every part's outcome as
  `Rejected`**, the offending part keeping its own reason and the rest
  naming it, rather than widening `Outcome`. Nothing landed, so no part
  may still report `Applied`.

Three more came out of self-review, each closing a way `apply()` could
stop being total or deterministic:

- **Both client-supplied numbers that reach `apply()` are bounded
  there, not only where they are produced.** `es-ttl` has a Gate 1
  ceiling (`MAX_TTL_MILLIS`, a thousand years) *and* Gate 2 adds it
  with `saturating_add`, because `i64::MAX` cleared the old
  non-negative check and `ingested_at + ttl` would then panic under
  `overflow-checks` — an `apply()` panic — or wrap without them, which
  would have a debug member and a release member disagree about
  whether the entry applies at all. `max_events` is clamped into
  `1..=MAX_MAX_EVENTS` when the chunk body is decoded: the client-side
  default enforced nothing, so any publisher could have asked for an
  effectively unbounded `DELETE` on the serial applier, which is the
  stall "bounded" exists to prevent. The floor of 1 matters too — a
  zero bound makes the driver loop propose no-op chunks forever,
  because the probe can never go quiet if nothing is removed.
- **The `ttl-manager` probe reports three states, not two.** "No
  expired rows" and "no such table" are different answers, and
  collapsing them made a misconfigured projection type indistinguishable
  from an idle one: the sweep stops, the pass reports success, and that
  table is never evicted with every signal saying the system is
  healthy. The guards stay two-valued inside `chunk`, where a
  deterministic verdict is the only option.
- **Every eviction target owes an `id` and a nullable `delete_after`.**
  The event store satisfies this by construction; `{type}_projections`
  is the projections API's to create, and a table missing either column
  makes the chunk statement fail *deterministically on every member* —
  a poison pill rather than a local fault. Recorded in
  `event_store::chunk`'s doc and here rather than enforced, since
  nothing builds those tables yet.

**Chunk size is still the one open number.** `DEFAULT_MAX_EVENTS` is
512 and `DEFAULT_MAX_CHUNKS_PER_PASS` is 16; both are reasoned about
and unmeasured, exactly as this increment predicted, since the
benchmark that would settle them is the applier-throughput benchmark
that still does not exist. `MAX_MAX_EVENTS` is a safety ceiling rather
than a tuned value and does not answer the same question.

The api binary wires both halves: `--governing-ttl-millis` sets the
ceiling this node stamps, and `--ttl-interval-secs` (default 30) spawns
the loop. Every member runs the loop and only the leader gets anywhere,
a follower's `ForwardToLeader` being classified as routine rather than
logged as a fault — without that, every non-leader would report an
error every interval and teach operators to ignore the one signal that
says eviction has stopped.

### Increment three — out of scope here

Routes (`POST /events/v1/{group}`, the WebSocket path, the
`multipart/mixed` response) belong to `events-api`, and `{group}`
scoping to `multi-group-instantiation-routing`. `/client/write` remains
the toy harness, now speaking the real wire format.

Deferred, tracked separately:
`issue-01a08ebe-...-zero-copy-event-payload-path.md` — the codec and the
`turso_core::Value::Blob` bind both copy today.

## Grill Log

### 2026-09-03

- Q: Is an N-part bundle one RAFT log entry whose `apply()` demuxes N
  parts, or N entries committed together? — A: one entry containing N
  sorcerer events. Posting a multipart message and having it be
  all-or-nothing is the useful primitive; N entries would need a
  cross-entry transaction RAFT doesn't have.
- Q: Should event bodies live in the event rows, or should rows be
  `(bundle-id, offset)` pointers into a retained raw-multipart
  `bundles` table? — A: neither pointer nor a bundles table — split the
  multipart message into parts and insert them as rows in the global
  event table in one transaction. The pointer design's retention leak
  (evicting a row deletes an index entry, not the body) defeats the
  compliance mechanisms already designed around per-event
  `delete_after`.
- Q: With N events per RAFT entry, what is the log index in an event
  position — the group bootstrap bundle puts two group-topic events in
  one entry, colliding under the old `(group, topic, index)`
  three-tuple. — A: keep the RAFT index and add a fourth component,
  `part`, the ordinal within the bundle. A per-topic ordinal was
  rejected: TTL eviction can empty a topic and restart a `MAX()`-derived
  counter at zero, reusing positions, and a durable high-water mark to
  prevent that is a hot row on every append.
- Q: `topic` is redundant now that `(group, index, part)` is
  unique — keep it in the position tuple or drop it? — A: keep it, so a
  client walking provenance across a group boundary can route without a
  lookup, but move it to the tail: `(group, index, part, topic)`.
  The tuple is ordered by what identifies, with the non-identifying
  routing hint trailing. The store is authoritative if a received
  position's topic disagrees.
- Q: Where does validation happen, given that a bad entry in the log
  must be applied by every replica forever? — A: two gates. Gate 1
  (pre-propose, leader) catches everything decidable from the bytes
  alone and 400s without logging anything; Gate 2 (apply time, every
  replica) handles dedup and topic/authz, which are deterministic there
  because the state they read is an Atomic-tier projection of the same
  log. `lenient` governs Gate 2 only — never malformed input.
- Q: Can part 3 of a bundle publish into a topic created by part 1? —
  A: yes. Parts apply in order in one transaction, so it's free, and
  create-and-seed-atomically is worth having. Consequence: Gate 1 drops
  topic-existence checking entirely.
- Q: When an unknown topic is published to, does it get a registry row
  (auto-declare) or stay label-only? — A: **not resolved** —
  event-sorcerer shouldn't force the choice. The registry is an
  optimization, and so are RBAC and per-topic TTL; a LAN game or a
  throwaway dev server wants none of them. See Open / exploratory.
- Q: `group.created` was to carry the policy payload — enumerable keys
  or open-ended? — A: neither; plugin lifecycle as ordinary events
  instead (`group.plugin_loaded`, `group.plugin_configured`,
  `group.plugin_removed`), with a member that cannot honor a
  `plugin_loaded` halting rather than diverging. Makes the active
  plugin set a replicated fact indexed by log position, so determinism
  stays well-defined across a plugin change, and makes online migration
  expressible as a choreography.
- Q: How is a plugin identified, given `2.0.0+faed1234` may need to
  honor `1.2.35+deadbeef`? — A: name + semver + hash, with hash
  authoritative for behavior and semver as operator metadata only. An
  entry point may answer "do I contain the code for F," never "am I
  compatible with F." Mostly moot in practice: the window needing old
  behavior is bounded by checkpointing, so a member lacking a
  fingerprint fetches a checkpoint past it instead of replaying.
- Q: Do members really checkpoint on differing cadences with no
  "checkpoint now" event? — A: **corrected.** True of vanilla RAFT and
  of openraft's API (only local `trigger().snapshot()` /
  `purge_log(upto)`), but not a limit on this system:
  `group.checkpoint_requested` as an ordinary event fires the local
  trigger from `apply()`, and ordered apply means every member fires it
  at the identical state. Caveats verified: the trigger is
  fire-and-forget, calling it inline from `apply()` can deadlock, and
  closing the window needs snapshot *then* purge.
- Q: Should the "members report a fact, dangerous transition waits for
  quorum" pattern be one general mechanism or ad hoc per transition? —
  A: general, and it needs a disable step first — `[checkpoint_completed,
  something_affecting_plugin, plugin_removed]` races, because events
  commit between the ack and the removal. `plugin_disable` closes the
  window so it can be measured. Also established: the ack protocol is
  an availability mechanism, not a safety one (fail-stop plus hash
  fingerprints already carry safety), and the active plugin set must be
  serialized into the checkpoint.
- Q: Plugin events mid-bundle let part 0 disable rbac so the rest sails
  through unauthorized — freeze the plugin set per entry, or keep it
  strictly sequential? — A: both freeze *and* give plugins whole-bundle
  visibility; they're orthogonal, and visibility without freezing has no
  teeth since a disabled plugin isn't running to use its foresight.
- Q: Does a plugin return one verdict per bundle or one per part? — A:
  per-part, but as diagnostics rather than partial-commit instructions:
  bundle application is one SQL transaction with plugin say-so at each
  event, and a rejection rolls the whole thing back.
- Q: Is throughput-batching in scope, or is a bundle strictly an
  atomicity primitive? — A: in scope, via a new header
  `es-atomic-bundle: true|false` defaulting to `true` — bundle-at-a-time
  vs event-at-a-time validation. This replaces vision.md's
  `atomic`/`lenient` demux policy and flips its default. Scoped to
  policy rejections only: malformed input stays whole-submission-fatal
  in both modes, dedup conflicts stay no-ops in both.
- Q: Taxonomic alignment — bundle = RAFT message = multipart MIME
  message = 1+ events, addressed `{group, raft-id}`; event = single MIME
  message, addressed `{group, raft-id, part}`. — A: adopted, with
  `index` in place of `raft-id` (an ordinal that changes on replication
  must not be spelled `-id`, per **Event identity**). Two things it
  fixes: "1+ events" retires vision.md's 1-vs-N special case, and a
  bundle having an address but no identity explains why "the bundle
  gets its own `es-id`" always felt forced. **Bundle** added to
  `CONTEXT.md`, which had no entry for it.
- Note: plugin lifecycle spun out to
  `issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`;
  this issue keeps only the bundle-facing half of the plugin contract.

### 2026-09-11

- Q: What bounds a bundle's size? — A: no cap from event-sorcerer;
  configurable. It is Gate 1 admission control only, so it cannot cause
  divergence and needs no group-level agreement.
- Q: `es-atomic` or `es-atomic-bundle`? — A: `es-atomic`, accepted only
  on the outer multipart wrapper; on a part it is a Gate 1 rejection,
  not an ignored header.
- Q: Where does the exploratory pile live? — A: propagated into the
  issues that own each piece (see "Exploratory material, propagated
  out"); nothing stays parked here.
- Q: What replaces `AppRequest { payload: Vec<u8> }` — raw multipart
  bytes or a parsed struct? — A: raw bytes. A parsed struct makes
  replication depend on serde round-tripping identically across builds
  and discards the original bytes. The leader keeps its Gate 1 parse and
  proceeds to its own apply with it; replicas parse the same bytes,
  which is no more work than deserializing a struct.
- Q: Does the leader have to throw its parse away? — A: no, but it must
  stamp `ingestion_time`/`observed-at` *before* parsing, so the cached
  parse is of the bytes actually replicated. Corollary: the own-position
  provenance entry is assembled in two moments — leader-stamped
  timestamp pre-commit, `(index, part)` filled at apply.
- Q: Can a plugin reject a whole bundle during the split — e.g. rbac
  saying "you can't even create events"? — A: yes, and it shows
  `es-atomic` had been recorded too broadly. Verdicts have three scopes:
  part-scoped (what the header governs), bundle-scoped (a cross-part
  invariant; rejects regardless of the header), submission-scoped (no
  publish rights at all; header irrelevant). It also forced a correction
  on *where* plugins run — they need an optional side-effect-free
  validation entry point callable at Gate 1, or an unauthorized
  publisher pays a full quorum commit before being rejected, making the
  cheapest rejection in the system the most expensive.

### 2026-09-14

- Q: Increment two gives the state machine real state — does the event
  store share a database with the RAFT log, and must `last_applied` be
  written inside the demux transaction? — A: **already settled by the
  merged code**, both ways. The state machine opens its own
  `state_machine.db`, separate from `raft_log.db`
  (`storage/state_machine.rs`, `storage/log.rs`), so the event
  store joins the state machine's database, not the log's. And
  `last_applied_log` is already written inside the same transaction as
  the entry's payload, last per entry, deliberately — the watermark
  cannot advance past data that was never durably written. Crash-replay
  is therefore structural rather than an idempotency argument, and the
  non-insert effects increment two adds (registry rows, `link_edges`,
  in-transaction plugin writes) inherit that without each needing its
  own proof.
- Q: `apply()` wraps the *whole batch* of entries in one
  `BEGIN`/`COMMIT` (`storage/state_machine.rs apply()`). How does an
  `es-atomic: true` rejection unwind one bundle without discarding its
  batch-mates? — A: **`SAVEPOINT` per entry inside the existing batch
  transaction.** Naming, per **Bundle** in `CONTEXT.md`: the savepoint
  is named from the entry's log index (`entry_{index}`), never a
  "bundle id" — a bundle has an address, not an identity. The loop is
  `SAVEPOINT entry_{index}` -> demux the parts -> `RELEASE` on success,
  or `ROLLBACK TO` + `RELEASE` on an atomic rejection, then on to the
  next entry. `RELEASE` is required on both paths: `ROLLBACK TO` leaves
  the savepoint on the stack.

  Rejected: **one transaction per entry.** It would work, but it pays a
  commit per entry where the batch currently pays one, and it breaks the
  property above — `last_applied_log` and the data would no longer
  advance under a single outer commit.

  Worth restating because it is easy to lose: an `es-atomic: true`
  rejection **does not remove the entry from the RAFT log.** Gate 2 runs
  after commit; the entry is permanent and every replica applies it
  forever, deterministically deciding "reject" and writing no rows. Only
  the state machine's SQL writes unwind. Rolling the *log* back is not a
  thing that exists.

  **Verified green (2026-09-14), so nothing here is conditional any
  more.** `turso-conformance/tests/claim_savepoint_rollback_to.rs` —
  claim 3, eight tests including a control and both transaction
  modes — passes against turso `4b59a37f`, and was checked not to be
  vacuous: an unknown savepoint name errors, a double `RELEASE` errors
  the second time, two-deep nesting under `BEGIN CONCURRENT` unwinds
  both levels, and `BEGIN` is refused after `ROLLBACK TO`, so
  `ROLLBACK TO` is not a plain `ROLLBACK` quietly ending the batch
  transaction. Turso tracks savepoint names in a real stack with
  SQLite semantics, including `ROLLBACK TO` not releasing — which is
  what makes the loop's unconditional `RELEASE` on both paths correct.
  The prior expectation recorded here, that nested savepoints under
  `BEGIN CONCURRENT` would be the profile of a half-shipped feature,
  was simply wrong for this revision.
- Q: Can one bundle span multiple `apply()` batches? — A: no. openraft
  delivers entries whole (`I: IntoIterator<Item = Entry>`), so an entry
  is in this call's iterator or the next one's, never split. Stated
  explicitly because the savepoint scheme depends on it: `SAVEPOINT
  entry_{index}` and its matching `RELEASE` are always in the same
  `apply()` call, so the stack never has to survive a transaction
  boundary. If a bundle could span batches, the approach collapses into
  one-transaction-per-fragment with manual compensation. The nearest
  thing that stresses this —
  `resolved-01a093bf-...-large-entry-replication-instability.md` — does
  not: a very large entry is still one indivisible entry, stressing
  replication and memory rather than apply granularity.
- Q: If turso lacks `ROLLBACK TO`, is the fallback "demux, collect pure
  plugin verdicts up front, then `any(fails) => reject` for
  `es-atomic: true` and `filter(!fails)` for `false`"? — A: yes, but
  keep it strictly as the fallback; it is the same up-front-verdicts
  shape the 2026-09-03 grill already rejected, and the objection still
  holds. Plugins are specified as invoked **per-part with the whole
  bundle as context** (what already applied, what has not yet)
  precisely so they never have to *simulate* intra-bundle effects. The
  bite is not purity, it is visibility: part 3 publishing into a topic
  part 1 created, judged against pre-bundle state, is a false reject of
  a valid bundle — fatal to the submission under `es-atomic: true`.
  Dedup has the same shape in miniature: two parts sharing an `es-id`
  both look novel against pre-bundle state, and `ON CONFLICT DO
  NOTHING` then absorbs the second silently, so the response reports
  `Applied` where `Duplicate` is true — a diagnostic lie rather than a
  correctness break, but one that has to be chased.

  A second cost, specific to using it as the savepoint fallback and not
  named in the earlier grill: **it requires writes to be infallible
  once the verdicts are in.** Pre-deciding only removes the need to
  unwind if nothing can fail at write time except something a verdict
  predicted. A `link_edges` FK violation, a constraint added later, a
  plugin's in-transaction write failing — any of those leaves rows down
  mid-bundle with no way back. So the fallback is not merely a worse
  plugin interface; it makes "no insert ever fails for an unpredicted
  reason" a schema invariant maintained by discipline forever. With
  `ROLLBACK TO`, the savepoint costs one verb per entry and needs no
  such invariant.
- Q: Verify turso's savepoint support how? — A: a conformance claim
  test, `turso-conformance/tests/claim_savepoint_rollback_to.rs`,
  following the `claim_mvcc_granularity` / `claim_on_delete_cascade`
  precedent and run by `just conformance` outside the ordinary gate
  (ADR 0003). What is pinned is not that `ROLLBACK TO` parses but that
  it works *nested inside an open transaction* — the enclosing
  transaction survives it, `RELEASE` keeps the writes, `ROLLBACK TO`
  leaves the savepoint on the stack, and the sequential per-entry loop
  shape behaves — and that it does so under `BEGIN CONCURRENT`
  specifically, the mode `per-group-storage-layout` depends on and the
  likeliest place for a half-implementation.
- Q: `state_machine.db` holds an `applied` table storing each bundle
  whole. Does it survive the demux? — A: no. It appears in no design
  document and holds a second copy of bytes the RAFT log already
  carries; `per-group-storage-layout#per-topic-copies-purge-independently` had in fact already
  rejected a collapsed "applied" table by name, in favour of demux by
  the same deterministic `apply()` that runs on every member. It exists
  only as scaffolding from the period when `apply()` had no schema to
  demux into. The consequence that is not local to the table:
  openraft's `build_snapshot` dumps it, so removing it forces a
  **Checkpoint** to carry the event store instead — which is the correct
  source anyway, since a member installing a checkpoint of raw bundles
  would have to re-run `apply()` over all of them at install, the work a
  checkpoint exists to avoid.
- Q: Must the deletion of an expired event be deterministic across
  members, or may it stay local maintenance? — A: deterministic, and
  the reason is Gate 2. Dedup is `ON CONFLICT DO NOTHING` against live
  event rows (`events-api#dedup-against-live-event-rows` chose that substrate deliberately,
  so that dedup memory tracks the topic's own retention rather than
  RAFT's independent compaction cadence). A self-paced local sweep
  therefore decides a replicated verdict: at the same log index one
  member still holds an expired row and reports `Duplicate` while
  another has swept it and reports `Applied`. Resolution: eviction
  becomes an ordinary event carrying a leader-assigned cutoff, applied
  at a known log index on every member. Tracked in
  `resolved-01a09fd3-9df9-7cad-be81-362474e168a1-ttl-eviction-determinism.md`.

  Rejected: **filtering reads on `delete_after` and letting physical
  deletion lag.** It appears to make presence irrelevant, but the
  predicate is `delete_after > now()`, and a wall-clock read inside
  `apply()` is precisely what the `ingestion_time` rule forbids
  (`global-per-group-event-store#ingestion-time-is-leader-assigned`). It relocates the
  nondeterminism rather than removing it.
- Q: Does per-part deletion rescue the rejected pointer design, where
  event rows locate bodies rather than holding them? — A: yes, on the
  point that defeated it. The objection was that evicting a row deleted
  a pointer and left the body readable; a part stored as its own file
  is removed by `unlink`, and a part sharing a file is encrypted under
  a key held in the event row and destroyed with it. Both leave the
  compliance mechanisms that motivated the objection —
  `events-evict-immediately`, per-event `delete_after`,
  `topic.changed { recalculateExisting }` — intact.
- Q: If the log and the event store reference the same bytes, does TTL
  deletion corrupt the log entry? — A: it would, and this is the real
  constraint on one-copy-per-member. Deleting a part from a shared
  representation changes what entry N contains, so a lagging member or
  one replaying from the log applies a different bundle than the leader
  did. Answering it by deleting only below the compaction point
  re-couples TTL to compaction, the coupling `per-group-storage-layout`
  exists to break. Resolution: two names for one physical copy, with
  independent lifetimes — eviction unlinks the store's name, compaction
  unlinks the log's, the bytes are freed when the last name goes. The
  filesystem's own link count then serves as the refcount, so no
  refcount column is needed.
- Q: One file per bundle, or a directory of per-part files? — A: both,
  as a physical choice rather than a wire-level one. A directory makes
  the file name carry `(index, part)`, so no offset is stored anywhere
  and eviction reclaims space immediately; it costs an inode and a
  block per part, which falls hardest on exactly the case
  `es-atomic: false` exists for — a large batch of small events. A
  single file storing the bundle verbatim plus an offset index costs
  one inode and keeps byte-exactness literal rather than reconstructed,
  at the price of reclaiming space only when the whole bundle dies.

  The invariant that lets both coexist: **no replicated state may
  depend on which shape a member used.** The offset index therefore
  lives inside the file, never in an `events` column. Held to, storage
  shape is as local as page layout and members may legitimately differ;
  broken, it puts a member-local column beside deterministic ones,
  which is the same defect as an unsynchronised eviction sweep.
  Explored in
  `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
