# Cross-language client-sdk generation via LLM prompts

## Resolution

**Declined 2026-12-25.** Event Sorcerer will not generate client SDKs
from LLM prompts. No code changes.

- The Rust thin client is hand-written
  (`event-sorcerer-client-sdk`).
- A JavaScript client does not exist yet. Whoever builds the first web
  component that needs one writes it
  (`docs/adr/0035-htmx-renders-server-html-and-components-fetch-their-own-data.md`),
  using the Rust crate as the reference, with ordinary tests.
- The durable engine is still bound rather than ported
  (`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`).

## Context

This issue proposed writing a prompt that would make an LLM produce an
SDK in a target language, with hand-written acceptance tests deciding
whether the result was good enough, and CI regenerating the SDK when
the wire protocol changed.

The tool meant to run that loop, `pdd-orchestrate`, was dropped on
2026-12-04, and the Rust client was then written by hand.

## Rejected

- **Build generation now for a JavaScript thin client.** No component
  needs that client yet, and JavaScript is the only other language
  with a concrete use. A prompt and a regeneration pipeline would be more to maintain
  than the client itself.
- **Drop generation but write a language-neutral test suite for the
  wire protocol now.** Such a suite pays off once there are two or more
  non-Rust clients. File it as its own issue then.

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

### 2026-12-04

- Q: Does the Rust client need a standalone `client-sdk-spec.md`? — A:
  No. The spec existed to feed `pdd-orchestrate`, which was dropped.
  (Settled while grilling `client-sdk-crate`.)

### 2026-12-25

- Q: Do we still want LLM-driven SDK generation at all? — A: No. Drop
  it. The first component that needs a JavaScript client gets one
  written for it.
