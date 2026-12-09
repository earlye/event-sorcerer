# client-sdk crate

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's "Library
layering" section describes a three-layer crate split:
`event-sorcerer-sdk` (in-process engine), `api` (thin HTTP/WS shell),
and `client-sdk` (the client side of `api`'s wire protocol, for
anyone consuming a *remote* instance rather than embedding a local
one). The `implement-admin-ui` issue explicitly scopes the admin UI as
"architecturally just an ordinary, admin-scoped `client-sdk`
consumer" — not a special backdoor into the core.

Today the workspace only has two members: `event-sorcerer-sdk` and
`api` (see root `Cargo.toml`). There is no `client-sdk` crate at all,
so the admin UI has nothing to be built on top of, per its own stated
architecture.

Depends on the events API and projections API (sibling blocker
issues) existing first, since `client-sdk` is the client side of that
wire protocol.

This is one of several sibling blocker issues spun out from the
admin-UI grill (groups/topics, events API, causal-tracing parent map,
projections API, `client-sdk` crate, metrics-as-events convention,
minimal admin-scoped authz) — these may get consolidated as that grill
continues.

## The server side of the socket (2026-12-03)

`api` now serves one multiplexed WebSocket per client, `GET /ws/v1`
(`docs/adr/0012-one-multiplexed-websocket-per-client.md`,
`vision.md#client-websocket`). There is no per-topic subscribe route.
For this crate, that means:

- A `Connection` is that one socket, and it covers every group on the
  instance, so connecting takes the instance's address rather than a
  group. The 2026-07-16 Grill Log's `connect(group)` is superseded in
  that respect.
- `Connection::subscribe` names a group and either one topic or the
  whole group, plus optional `since`/`until`/`length`, and tags the
  subscription with an id that the client chooses.
- `Connection::send_events` can publish on the same socket, as a
  `publish` document whose body is the `POST /events/v1/{group}`
  bundle, and is answered by a `published` document. The HTTP route
  stays available.
- Every message is one MIME document in the checkpoint format
  (`docs/adr/0011-checkpoints-stream-as-mime-documents.md`), so the
  codec that this crate shares with `api` reads socket traffic,
  checkpoints and HTTP bodies alike. `api/src/routes/ws.rs` documents
  the operations and headers.

## Relevant files

- `vision.md` (Library layering: event-sorcerer-sdk, api, client-sdk)
  — the crate split and client-sdk's role, now corrected to four
  crates and multi-language scope.
- `Cargo.toml` — current workspace members (`event-sorcerer-sdk`,
  `api` only).
- `issues/issue-019f6ce8-...-cross-language-sdk-generation.md` — the
  LLM-prompt-driven multi-language generation approach, deliberately
  tracked separately and not blocking this issue. Its scope narrows to
  the thin tier and the idiomatic wrappers — see "Two tiers" below.
- `issues/issue-019f6761-...-causal-tracing-links.md` — where the
  apprentice tier was discovered (2026-09-02/03 Grill Log), via
  `es-positions` needing a group id for client-originated events.
- `vision.md` (`vision.md#mobile-process-lifecycle`, `vision.md#raft-of-one-is-a-local-log`) —
  the raft-of-one/embedded-library model
  an apprentice actually is, and the mobile-lifecycle constraints.
- `vision.md` (`vision.md#wasmtime-jit-forbidden-on-ios`) — "iOS forbids third-party JITs," waved
  off as moot because WASM was assumed server-side; an
  apprentice-in-WASM on iOS un-moots it.

## Two tiers: thin client and apprentice

Settled while grilling `issue-019f6761-...-causal-tracing-links.md`
(2026-09-02/03). `vision.md`'s Library layering (`vision.md#library-layering-three-crates`)
defines `client-sdk` as the client side of the wire protocol "for
anyone consuming a *remote* instance rather than embedding a local
one" — and offers exactly those two alternatives. That framing misses
a third thing, which is what most real clients are:

**An apprentice is both at once** — it embeds a local engine *and*
consumes a remote instance. Since "the replicator is just a
`client-sdk` consumer" (`vision.md#replicator-is-a-client-sdk-consumer`), an apprentice is
`event-sorcerer-sdk` + a replicator, in the target language. From its
own perspective it is a replica of every group it subscribes to and a
producer replicated by every group it publishes to, using the `remote=`
push/pull mechanism already designed for the offline-clinic case
(`vision.md#upstream-never-dials`) — no new replication concept required.

So `client-sdk` is two tiers, not one:

1. **Thin client** — wire protocol only. No local log, no positions,
   projections in memory and rebuilt on load. Writes go straight to the
   group and fail when offline.
2. **Apprentice** — a single-voter group of its own: durable ordered
   log, `apply()`/topic demux, windowed retention, the wire codec, and
   the `remote=` replicator. Offline writes survive restart and sync
   opportunistically. Supplies real `es-positions` entries under its
   own self-minted UUIDv7 group id.

**Durability is an application property, not a platform one.** A web
game takes tier 1; a PWA in the same browser takes tier 2. So the tier
is chosen per application, and two hard requirements follow:

- **One API surface across both tiers**, with the tier selected at
  construction — otherwise moving from game to PWA means rewriting
  against a different SDK, and the choice becomes lock-in. The
  operations are identical either way; only durability, offline-write
  behavior, and whether positions exist differ.
- **The durable backend must be separately loadable**, or every tier-1
  consumer pays for a WASM bundle and worker it never uses.

This is not a new axis — it is the floor of the invariant already
settled in `causal-tracing-links`: no durable monotonic index → no
stable group id → no positions.

**Refined 2026-09-03: tier 1 is not "no log," it is the same log with a
non-durable backend.** For a non-durable JS client the local stream is
an in-memory array — append on publish, a producer draining it upstream.
That matters more than it looks: publish is then "append locally, drain
upstream" in *both* tiers, so offline behavior no longer differs in
shape (fail vs. queue), only in whether the queue survives a reload.
That is what makes the one-API-surface requirement above honest rather
than aspirational — the earlier "tier 1 writes fail when offline"
framing was what threatened to leak into call signatures.

It also makes the tiering a three-point continuum rather than a binary,
since an in-memory counter is monotonic *within a session*:

0. **Raw caller** — no local stream at all (a bare `fetch`, `curl`).
   Supplies no `es-positions` entry; the receiving group's own entry
   records the commit.
1. **Ephemeral apprentice** — in-memory stream, session-scoped
   self-minted group id, in-memory monotonic counter. Supplies real
   positions, valid for that session only. This is the ephemeral branch
   of `causal-tracing-links`' id-stability invariant, not a separate
   concept.
2. **Durable apprentice** — persisted log and id; positions stable
   across restarts.

**Three corrections the naive `array.push`/`shift` shape needs:**

- **The index must not be the array index.** `shift` renumbers the
  array, so positions would repeat and collide under the provenance
  merge key. It needs a monotonic counter independent of array
  position.
- **Drop on ack, not on send.** `shift`-then-send loses the event if
  the publish fails; it must peek, send, and drop on confirmation.
- **The buffer needs a bound and a stated overflow policy**
  (drop-oldest / drop-newest / fail-the-write), and overflow must be
  *observable* by the application rather than silently discarding
  writes. This is windowed retention at its floor — the window is
  memory-sized rather than time-sized.

**It is a bounded window read by cursor, not a queue — and the bound is
the knob.** One in-memory structure holds both published and received
events, mirroring the engine's single per-group event store, so the two
tiers differ only in backend durability. That subsumes the queue shape
rather than competing with it: set the bound to evict on ack and a
high-rate publisher (`vision.md#durability-tier-per-projection-question`'s per-tick player-movement
stream) gets exactly drain-and-forget, while a larger bound gives the
admin UI's live views real local projections — which is why JavaScript
was in scope in the first place
(`issue-019f6ce8-...-cross-language-sdk-generation.md`'s Context).
Retention is policy in both tiers, one mechanism.

**Consequence worth stating: an apprentice position is never resolvable
by anyone.** Nothing can fetch an event out of an apprentice's log —
`vision.md#upstream-never-dials` is explicit that the upstream never dials anyone,
so a group holding a provenance entry that names a client position can
never dereference it. Under evict-on-ack the event is gone locally the
moment it is acknowledged, too. Those entries are therefore purely
informational labels, which is consistent with how provenance is
already specced (unverifiable claims, never an ordering key) but should
be said out loud so no consumer is built expecting to follow one.

**A single-voter group needs no RAFT protocol**, which bounds the
apprentice's scope sharply: no elections, no heartbeats, no joint
consensus, no peer replication (`vision.md#raft-of-one-is-a-local-log` — it
"degenerates to a durable, ordered local log with a trivial, permanent
self-leader"). The `BEGIN CONCURRENT`/MVCC concern
(`resolved-019f76f4-...`) also evaporates at this tier: one writer.

## Engine strategy: bind one engine, don't port it

Summarized as `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`.

Also settled 2026-09-02/03. **Zero engine reimplementations.** Native
Rust linked via FFI wherever the host allows it — UniFFI for
Swift/Kotlin, FFI for Go and C# and desktop — and one WASM build for
the browser's durable tier. Durability and ordering, where a bug is
silent and unrecoverable, exist in exactly one implementation with
identical semantics everywhere. Only the idiomatic wrapper is
per-language.

**Mobile is the case that settles it, and it settles it toward FFI.**
WASM is the option that *breaks* on iOS, not the safe one: `wasmtime`
JIT-compiles and iOS forbids third-party JITs (`vision.md#wasmtime-jit-forbidden-on-ios`,
which dismisses this as moot precisely because it assumed WASM
was server-side), leaving an interpreter or AOT path. Native Rust has
no such restriction. `matrix-rust-sdk` is the close production
analogue — a local durable store plus a sync engine against a remote,
shipped to both iOS and Android from one Rust core via UniFFI.
The alternative, Swift and Kotlin apprentice ports, means hand-writing
a crash-consistent ordered log twice on the two platforms whose
lifecycles actively fight it (`vision.md#mobile-process-lifecycle`: iOS suspends
aggressively, Android trending the same way via Doze) — the worst place
to keep independent implementations of fsync-ordering logic.

**Browser durable tier: WASM in a Web Worker over OPFS.** A Rust engine
needs a file-like VFS with `fsync`; in a browser that means OPFS
`createSyncAccessHandle`, which is synchronous and worker-only — the
same path the official `sqlite-wasm` build takes. Rejected: a native JS
apprentice over IndexedDB, which trades marshalling cost for
reimplementing the most correctness-critical component over the weaker
store, with IndexedDB's transaction-auto-close semantics to navigate
and worse range-scan performance for exactly these read patterns.

**Performance, since it comes up:** this workload is storage- and
serialization-bound, not compute-bound, so JS-vs-WASM compute is not
the axis. JS↔WASM *call* overhead is single-digit nanoseconds and
irrelevant at "publish an event" granularity. The real cost is
**marshalling** — payload bytes copied in and out of WASM linear
memory, there being no shared heap — and it is bounded by keeping the
API coarse (batch a bundle, read a range), which the FFI constraint
below already forces.

**Costs accepted:** a CI cross-compilation matrix (NDK and Xcode
runners, roughly six targets), per-ABI binary size, and worse
cross-boundary debugging.

**Design constraint, corrected 2026-09-03.** The earlier form of this
said `event-sorcerer-sdk`'s public API "must stay FFI-expressible while
it is still unwritten." Both halves were wrong: the API is written
(`EventSorcererNode::{new,submit,read_applied,bootstrap,add_learner,remove_voters,promote_learners,metrics,shutdown}`,
plus `raft_router` and `TypeConfig`), and it is already FFI-hostile —
`pub raft: Raft<TypeConfig>` as a public field, `anyhow::Result`
returns, `RaftMetrics<NodeId, Node>`, `url::Url` and `&Path`
parameters.

**The FFI boundary should be a dedicated facade crate, not
`event-sorcerer-sdk` itself.** That crate's public API already exists
and is already FFI-hostile by nature: it exposes `pub raft:
Raft<TypeConfig>` as a public field, returns `anyhow::Result` and
`RaftMetrics<NodeId, Node>`, and takes `url::Url` and `&Path`. UniFFI
can carry none of those, and an engine crate legitimately wants them
in its Rust-native API — so constraining the engine is the wrong ask.
Put the FFI surface in a thin facade with concrete error enums and
owned plain types instead. The cheap moment to shape it is the rework
`issue-019f6760-...-events-api.md` and
`resolved-019f8c19-...-event-bundle-mechanism.md` already plan for this
surface (`submit(Vec<u8>)` is explicitly slated to be replaced), not
after Swift bindings are first attempted.

**FFI-expressible and WASM-expressible are different targets — one
facade core, two binding adapters.** Settled 2026-09-03. The shared
subset is large and is what the facade provides: no generics, owned
plain types, concrete errors, coarse-grained calls. The plumbing is
not shared:

| | UniFFI (Swift/Kotlin) | wasm-bindgen (browser JS) |
|---|---|---|
| Errors | concrete Rust error enums → native throws | `Result<T, JsValue>` |
| Async | futures → Swift `async` / Kotlin coroutines | futures → JS `Promise` |
| Objects | `Arc` handles, refcounted across boundary | JS-owned `#[wasm_bindgen]` structs |
| Threading | `Send + Sync`, host may be multithreaded | single-threaded; futures typically `!Send` |
| Data | copied via `RustBuffer` | copied across linear memory |

Two independently designed facades would break the one-API-surface
property per platform — the thing the two-tier model depends on — so
the split is one facade plus thin per-binding adapters.

Two items with real cost-of-delay, both awkward to retrofit once either
adapter exists:

- **`Send`/`Sync` on the facade's async signatures.** Native wants
  `Send + Sync`; browser WASM futures are typically `!Send`
  (`spawn_local`). Pick wrong and one target fights the bound
  continuously.
- **The WASM build is worker-only, non-negotiably.** It follows from
  the OPFS decision rather than being a deployment preference:
  `createSyncAccessHandle` is worker-only and the engine's storage
  layer is synchronous. There is no main-thread WASM build to offer,
  and the JS adapter is therefore `postMessage`-shaped rather than a
  direct call interface.

**Verify-don't-assume list** (this project's stated practice for turso
claims):

- `turso_core` cross-compiling cleanly to `aarch64-apple-ios` and the
  Android ABIs. Pure Rust should, but it has not been checked.
- `turso_core`'s VFS over OPFS sync access handles, including whatever
  COOP/COEP headers that actually requires.
- Browser durability semantics under OPFS — there is no `fsync` in the
  POSIX sense to lean on.

## Next steps

**Current plan (2026-12-04, see that Grill Log entry).** Hand-write the
Rust thin wire client. `pdd-orchestrate` is dropped, and this issue is
not blocked by `cross-language-sdk-generation`. The events and
projections APIs are both resolved. The work, in one PR:

1. Extract `event-sorcerer-sdk/src/bundle/` into a new
   `event-sorcerer-wire` crate. `event-sorcerer-sdk` depends on it, `api`
   uses it through `event_sorcerer_sdk::bundle`, and it holds the closed
   list of system kinds.
2. Reject published kinds under `es.subscription.` in `validate.rs`,
   unconditionally.
3. Add a `client-sdk` crate: `connect(instance_url) -> Connection`
   over `GET /ws/v1`, `send_events`, `subscribe`, `ack`/`nack`, the
   `Event` builder, and the `Meta`/`System`/`User` event union. A
   `Subscription` is consumed as a `Stream`, through `notify_to`, or by
   polling `pending_event()`. `api/src/routes/ws.rs` documents the
   socket protocol.

The apprentice tiers are out of scope here; see
`issue-01a244b0-7971-...-ephemeral-apprentice-tier.md` and
`issue-01a244b0-7974-...-durable-apprentice-tier.md`.

The paragraph below is the 2026-07-27 plan, kept for history.

**Superseded 2026-07-27** (see Grill Log): no longer hand-rolling Rust
first. Blocked-by `issue-019f6ce8-...-cross-language-sdk-generation.md`
— this issue's design work (the Grill Log below) now serves as the
language-neutral specification that issue's generation mechanism
generates Rust *and* JavaScript clients from, verified against
hand-maintained acceptance tests. Not independently actionable for
implementation until that mechanism exists. Still open: whether this
spec should be promoted out of this issue file into a standalone doc
(see cross-language-sdk-generation's Grill Log) — grilling paused
mid-question, to resume.

## Grill Log

### 2026-07-16

- Q: Does the wire-codec logic (multipart/mixed + `es-*` header
  encode/decode) need a shared crate between `api` and `client-sdk`,
  or is duplication fine? — A: Shared crate — already implied by
  `vision.md`'s own text ("a shared encode/decode helper used on both
  sides of the wire"), now made a formal fourth crate
  (`event-sorcerer-wire` or similar). `api` parses incoming publishes
  and serializes outgoing subscribe deliveries; `client-sdk` does the
  mirror image — same envelope/multipart logic either way, and
  duplicating it risks subtle drift between two independently
  maintained implementations. `event-sorcerer-sdk` deliberately does
  *not* depend on this new crate, staying wire-agnostic per its
  existing "no networking, no wire serialization for its own API
  surface" principle — `api` translates between the wire crate's types
  and whatever `event-sorcerer-sdk`'s internal `AppRequest`/log-entry
  representation ends up being.
- Q: Is `client-sdk` Rust-only or multi-language? — A: Corrected,
  not just extended — `vision.md`'s existing "additive, not
  load-bearing" framing for other-language SDKs is superseded. Rust +
  JavaScript are both needed now (the admin UI needs client-side JS
  talking to the wire protocol directly), likely more languages later.
  Approach: LLM-prompt-driven generation per language, verified against
  hand-maintained acceptance tests, structurally the same philosophy as
  `standards.md`'s NQAF pattern but not a NQAF extension (NQAF isn't
  mature enough to reuse, scoped specifically to forked-dependency
  patching today) — tracked as its own separate-but-parallel mechanism,
  `issue-019f6ce8-...-cross-language-sdk-generation.md`. Rust itself
  will eventually be one of the generated targets too (dogfooding), but
  for now this issue hand-rolls the Rust SDK directly as the reference
  implementation, with an explicit plan to migrate it later once the
  generation mechanism exists. Recorded in `vision.md`'s Library
  layering section.
- Q: What's the Rust API surface — layered convenience methods
  (`put_projection`, `publish_event`, `publish_bundle`, etc.), or
  something flatter? — A: Flatter than first proposed, and it's a real
  simplification, not just style: `connect(group) -> Connection`;
  `Connection::send_events(Vec<Event>)` as the *sole* generic publish
  primitive (handles single-event and atomic-bundle uniformly — a
  `vec![event]` of one needs no `multipart` wrapper per the wire
  design, N>1 triggers bundling automatically, no separate methods
  needed); `Connection::subscribe() -> Subscription`;
  `Subscription::ack(Vec<Event>)`/`nack(Vec<Event>)` as thin
  conveniences built *on* `send_events`, not a separate mechanism.
  `put_projection`/`delete_projection` methods don't exist at all —
  "projection is-a event" (per grilling `projections-api`) means
  there's nothing left for a dedicated method to hide; a projection
  write/delete is just an ordinary `Event` with
  `es-event-kind: projection`/`projection-delete` (since renamed
  `projection-entry.upserted`/`.deleted`) passed to
  `send_events` like anything else. This flat shape still gives the
  replicator what it needs (publishing a fully-formed `Event` with a
  caller-supplied, pre-existing `es-id` rather than always minting a
  fresh one) for free, since `send_events` takes complete `Event`
  values — no special case required.
- Q: How does a caller actually construct an individual `Event`? — A:
  A builder, one layer under `send_events`: `project_event("type")`
  (and similar named starting points for other common kinds) pre-fills
  `es-event-kind`/`es-topic`, `.link(name, value)` adds an `es-links`
  entry (named `.link()`, not `.header()`, since that's the only place
  arbitrary key-value pairs actually live in this wire format — the
  header set itself is fixed), `.body(bytes)` sets the raw payload,
  `.build()` finalizes. Keeps "projection is-a event" intact at the
  `Connection` level while still giving callers ergonomic shorthand at
  construction time.
- Q: Sync or async for `client-sdk`? — A: Async-only, by default, in
  whatever native async idiom a given target language has (promises/
  async-await in JS, etc. — relevant for the eventual multi-language
  generation too). Different situation from `event-sorcerer-sdk`'s own
  still-open sync/async question, which is about avoiding a full async
  runtime *inside* an embedding process — `client-sdk` is always
  making network calls regardless of platform, so there's no
  "trivial local operation forced to pay async overhead" case to avoid
  here.

- Q: How does a caller actually consume events from a `Subscription`
  — one canonical idiom, or several? — A: Several, coexisting as
  different views over the same underlying event-arrival queue, given
  different target languages (per the cross-language generation
  requirement) have genuinely different natural idioms for this:
  - `Subscription` implements a native async `Stream`/iterator
    (`Stream<Item = Event>` in Rust) for languages with real
    async-stream support.
  - `Subscription::notifyTo(fn)` — callback-based: starts a background
    monitoring loop and invokes `fn` per arriving event, for languages/
    users preferring callbacks. The loop's lifecycle ties to the
    `Subscription`'s own lifetime (stops on `Drop` in Rust; other-
    language SDKs expose their own idiomatic dispose/unsubscribe).
  - `Subscription::pendingEvent() -> Event | None` — non-blocking poll,
    returns immediately either way (even though the underlying
    mechanism is async), enabling a plain imperative polling loop. This
    is the lowest-common-denominator option, usable even in a language
    with no async/await or callback idiom at all.
  - `notifyTo`'s callback can express both ack and nack, not just an
    implicit ack — since ack/nack are already just events (per
    `events-api`), this falls out for free rather than needing new
    machinery: for languages with real sum types, a typed signature
    like `fn(Event) -> (AckOrNack, Vec<Event>)` (`AckOrNack` a bare
    `Ack`/`Nack` enum) is offered, which internally constructs the
    ack/nack event from the enum variant and prepends it to the
    follow-ons before handing the whole `Vec` to `send_events` —
    exactly the same wire shape a plain "first element of the `Vec` is
    the tagged ack/nack event" convention produces for languages
    without strong enums. Both reduce to the identical mechanism.

This closes out `client-sdk-crate`'s design work.

### 2026-07-27

- Q: Does the existence of `pdd-orchestrate` (an existing tool: takes a
  series of prompts, an LLM generates a PR implementing them, running
  hand-maintained acceptance tests as part of its own iterate/retry
  loop) change the "hand-roll Rust first, migrate to generation later"
  plan? — A: Yes — go straight to generated Rust (and JS), skipping
  the hand-rolled step entirely. The original reason to hand-roll first
  was to avoid coupling API-design iteration with generation-mechanism-
  building; design is now closed (this Grill Log is concrete enough to
  write acceptance tests directly from spec), and `pdd-orchestrate`
  already closes the generate→test→retry loop, so that reason no
  longer applies. Mental model going forward: "here's the
  language-neutral specification (this Grill Log), write Rust and
  JavaScript clients [from it via pdd-orchestrate]."
- Q: Does this flip the blocking direction with
  `cross-language-sdk-generation`? — A: Yes, explicitly. It was
  originally split out as *not blocking* this issue (hand-rolled Rust
  didn't need the generation mechanism). Now this issue's actual Rust
  deliverable can't be produced until that issue's pdd-orchestrate-
  based mechanism and acceptance tests exist — `client-sdk-crate` is
  now blocked-by `cross-language-sdk-generation`, not independent of
  it. Recorded in both issues' Context/Next-steps.
- Open, unresolved when this session paused: whether this issue's
  Grill Log (as the language-neutral spec) should be promoted to a
  standalone doc (e.g. `client-sdk-spec.md`) so generation prompts have
  a durable reference outside an issue file that will eventually get
  archived to `issues/resolved/`, or whether the issue file stays the
  reference. Leaning toward promoting it, not yet confirmed — resume
  here.

### 2026-12-04

- Q: With the events and projections APIs resolved but generation
  still open, what should this issue deliver? — A: Drop
  `pdd-orchestrate`. It was an external tool being built elsewhere, and
  it did not turn out well. Hand-write the Rust `client-sdk` instead,
  reversing the 2026-07-27 decision. This issue is no longer blocked by
  `cross-language-sdk-generation`.
- Q: Where does `client-sdk` get the codec? It lives today in
  `event-sorcerer-sdk/src/bundle/` (`Bundle`, the `es-*` header
  constants, `document.rs`, `validate.rs`), not in a wire crate. — A:
  Extract `bundle` into a new `event-sorcerer-wire` crate as part of
  this issue, as the 2026-07-16 entry planned. `event-sorcerer-sdk`,
  `api` and `client-sdk` all depend on it, so a thin client never
  compiles turso or openraft.
- Q: Which tier does this issue build? — A: The thin wire client only:
  `connect(instance_url) -> Connection`, `send_events` over the
  socket's `publish`/`published`, `subscribe` with the three
  consumption idioms, `ack`/`nack`, and the `Event` builder. No local
  stream, and no `es-positions` entry of its own. The two apprentice
  tiers are tracked separately:
  `issue-01a244b0-7971-...-ephemeral-apprentice-tier.md` and
  `issue-01a244b0-7974-...-durable-apprentice-tier.md`.
- Q: The socket sends control documents per subscription (`caught-up`,
  `current-rows`, `end`, `error`) as well as events. Should
  `Subscription` yield an enum of deliveries, or keep
  `Stream<Item = Event>` with side-channel status? — A (user's
  proposal): neither; control documents are events whose kinds are
  system-defined. `Event` is a discriminated union:
  `Meta(MetaEvent)` (control documents, not in the log: no `es-id`,
  log index, `es-positions` or ingested-at), `System(SystemEvent)` and
  `User(UserEvent)`. Each has its own kind newtype. `MetaKind` is
  `es.subscription.{caught-up,current-rows,end,error}`. `SystemKind` is
  a closed list kept in `event-sorcerer-wire` (`topic.created`,
  `topic.changed`, `projection-entry.upserted`/`.deleted`,
  `metrics.sampled`, `group.created`, `group.configured`, `es.evict`;
  corrected 2026-12-05: there is no `es.evict`, the eviction kinds are
  `events.evict_*`).
  `UserKind(String)` rejects every meta and system kind. Conditions
  agreed with it:
  - `validate.rs` rejects published kinds under `es.subscription.`
    unconditionally, as it already rejects `es-meta-` headers, so a
    meta event can't be forged. This is not part of the optional
    allow-list.
  - `send_events`, `ack` and `nack` take `System | User` only, so a
    meta event can't be sent back by the replicator or anyone else.
    That is enforced at compile time. Clients still publish system
    kinds, such as projection writes.
  - The wire is unchanged: the server keeps sending `es-meta-op`
    documents, and `client-sdk` maps them to `MetaEvent`s.
  - `Subscription` yields `Result<Event, ConnectionError>`. `Err` is
    only for losing the socket, and the stream ends after the
    `es.subscription.end` event.
  - Accepted limitation: a system kind added later decodes as a
    `UserEvent` on an older client.
- Settled without a separate question: no standalone
  `client-sdk-spec.md`. It existed to feed `pdd-orchestrate`. The
  hand-written crate's rustdoc is the reference, and a later JS client
  is ported from it.

### 2026-12-05

- Q: Where do acks go? A self-review found that the crate's example
  acked its own acks forever: an ack was a user event of kind `ack` on
  the acked event's topic, so every subscriber to that topic received
  it. — A: On the reserved per-group topic `es.acks`, not on the acked
  event's topic. `ack` and `nack` become system kinds. Gate 1 enforces
  the topic in both directions: an `ack` or `nack` must be on
  `es.acks`, and `es.acks` accepts only those two kinds. Acking an ack
  is refused (`PublishError::AckOfAck`), and `notify_to` publishes only
  the follow-ons when its callback acks an ack. `es.acks` exists in
  every group without being declared, as `es.evict` does. The user
  rejected two alternatives: leaving ack/nack out of the crate until
  durable consumers exist (the agent's recommendation), and filtering
  acks out on the client side. The user's reason: `es.acks` does not
  rule out durability, and it breaks the loop. Recorded in
  `docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`. An ack
  records which event it acks, not which consumer sent it; consumer
  identity, redelivery on nack and ack durability are tracked in
  `issues/resolved/resolved-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`.
