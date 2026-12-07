# Cross-language client-sdk generation via LLM prompts

## Context

Split out of grilling `issue-019f6761-...-client-sdk-crate.md`.
`client-sdk` needs to be cross-language (Rust + JavaScript at minimum,
likely more later) — this supersedes `vision.md`'s original
"`client-sdk` (Rust) is a convenience... other languages are additive,
not load-bearing" framing. (That correction has already been made in
`vision.md`'s Library layering section, while grilling
`client-sdk-crate` — not this issue's job, already done.) Concrete
reason: the admin UI (`resolved-019f3da9`) needs client-side JavaScript
to talk to event-sorcerer's wire protocol directly (e.g. live-updating
views), not just server-side Rust.

**Approach:** rather than hand-writing or schema-codegen'ing an SDK
per language, write a prompt that, given to an LLM, produces a viable
SDK in the target language, with hand-maintained/human-authored unit
tests as the acceptance criteria the generated SDK must pass —
eventually wired into CI to regenerate + verify whenever the wire
protocol changes. This is structurally the same philosophy as
`standards.md`'s NQAF pattern (prompts as source of truth, AI
regenerates, verified against tests), but NQAF itself isn't mature
enough to reuse directly (its stated scope is patching forked
dependencies specifically). Decision: build this as its own
separate-but-parallel mechanism for now, not a NQAF extension. There's
a suspected further generalization underneath both (a hypothetical
tool tentatively named `vibe-engineer` — prompts as source of truth
for generating/maintaining artifacts generally), but explicitly not
committing to building that generalization now — noted for future
reference only.

Rust itself is intended to eventually be one of the prompt-generated
targets too (dogfooding). **Superseded 2026-07-27:** originally this
was deferred ("not for the immediate `client-sdk-crate` issue, which
hand-rolls the Rust SDK directly first"), but that hand-roll-then-
migrate plan has been dropped — see this issue's Grill Log. Rust is
now this issue's *first* generated target, generated directly.

## Relevant files

- `issues/issue-019f6761-...-client-sdk-crate.md` — where this
  surfaced. **Superseded 2026-07-27** (see that issue's Grill Log and
  this issue's own below): no longer just "where the hand-rolled Rust
  SDK is tracked meanwhile" — that issue's closed-out design (its Grill
  Log) is now this issue's language-neutral specification input, and
  this issue now blocks it rather than being non-blocking.
- `standards.md` (Patching forked dependencies via NQAF) — the pattern
  this parallels.
- `issues/resolved/resolved-019f3da9-...-implement-admin-ui.md` — the concrete
  JS-need driver.

## Next steps

**Changed 2026-12-04** (from grilling `client-sdk-crate`).
`pdd-orchestrate` is dropped: it was an external tool that was being built
elsewhere, and it did not turn out well. The Rust `client-sdk` is
hand-written in `client-sdk-crate`, and this issue no longer blocks it.
That hand-written crate is the reference that a JavaScript client is
ported or generated from. There will be no standalone
`client-sdk-spec.md`, so the open question at the end of the Grill Log
below is closed. Whether to keep LLM-driven generation for other
languages at all is still open. The text below predates this change.

**Blocked-by** the events API / projections API / `event-sorcerer-wire`
crate existing (inherited transitively from `client-sdk-crate`, since
this issue now produces that crate's actual deliverables). **Blocking**
`client-sdk-crate` (see 2026-07-27 Grill Log below — direction flipped
from the original non-blocking split).

**Scope narrowed 2026-09-03** (see `client-sdk-crate`'s "Two tiers" and
"Engine strategy" sections, settled while grilling
`issue-019f6761-...-causal-tracing-links.md`). Generation applies to
the **thin tier and the idiomatic wrappers only** — never to the
engine. Clients turn out to be raft-of-one groups when they want
durability, and the durable ordered log is being shared as one bound
Rust implementation (FFI/UniFFI, plus WASM for the browser) rather than
reimplemented per language. That keeps this issue's premise intact but
changes what it generates: wire-protocol clients and language-idiomatic
wrappers over a bound engine, both of which acceptance tests can
actually pin down. It explicitly does **not** generate durable-log or
replication implementations — an fsync-ordering or crash-consistency
bug does not reliably surface in acceptance tests, so LLM generation is
the wrong tool for that layer specifically.

Concrete mechanism identified: `pdd-orchestrate` (existing tool —
prompts in, an LLM generates a PR implementing them, running
hand-maintained acceptance tests as part of its own iterate/retry loop
until they pass). This covers most of "regenerate + verify" from this
issue's original Context. Remaining open work: write the acceptance
tests, and resolve whether `client-sdk-crate`'s Grill Log becomes a
standalone spec doc (paused mid-question, see that issue). Rust ships
as the first generated target (not JS first as originally implied),
per `client-sdk-crate`'s 2026-07-27 decision to skip hand-rolling.

## Grill Log

### 2026-07-27

- Q: Is there now a concrete mechanism for the generate→test→retry
  loop this issue's Context calls for, or is that still conceptual? —
  A: Concrete — `pdd-orchestrate` (existing tool the user already has:
  takes a series of prompts, an LLM generates a PR implementing them)
  runs the hand-maintained acceptance tests as part of its own
  iteration loop, retrying until they pass. This is most of the
  "regenerate + verify" mechanism this issue needed to design from
  scratch; grilled in detail on `client-sdk-crate`'s 2026-07-27 entry,
  since it surfaced there first.
- Q: Does this change which language ships first? — A: Yes — Rust,
  not JS, despite JS being the concrete original driver (admin UI).
  Once `pdd-orchestrate` closes the loop and hand-rolling is dropped,
  there's no reason to sequence by "which language is needed for a
  concrete consumer first" — Rust is simply the reference target
  since `client-sdk-crate`'s spec was written with Rust naming/idioms
  first.
- Open, unresolved when this session paused (grilling interrupted, to
  resume): whether `client-sdk-crate`'s Grill Log gets promoted to a
  standalone `client-sdk-spec.md` (or similar) as the durable
  language-neutral input the generation prompts point at, versus
  staying in that issue file. Leaning toward promoting it (issue files
  eventually archive to `issues/resolved/`; a generation prompt needs a
  reference that doesn't move), not yet confirmed.
