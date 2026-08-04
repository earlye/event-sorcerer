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

## Relevant files

- `vision.md` (Library layering: event-sorcerer-sdk, api, client-sdk)
  — the crate split and client-sdk's role, now corrected to four
  crates and multi-language scope.
- `Cargo.toml` — current workspace members (`event-sorcerer-sdk`,
  `api` only).
- `issues/issue-019f6ce8-...-cross-language-sdk-generation.md` — the
  LLM-prompt-driven multi-language generation approach, deliberately
  tracked separately and not blocking this issue.

## Next steps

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
  `es-event-kind: projection`/`projection-delete` passed to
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
