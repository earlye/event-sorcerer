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
targets too (dogfooding), not just JS — but not for the immediate
`client-sdk-crate` issue, which hand-rolls the Rust SDK directly
first, with an explicit plan to migrate it to the prompt-generated
model later once this mechanism exists.

## Relevant files

- `issues/issue-019f6761-...-client-sdk-crate.md` — where this
  surfaced, and where the hand-rolled Rust SDK is being tracked
  meanwhile.
- `standards.md` (Patching forked dependencies via NQAF) — the pattern
  this parallels.
- `issues/resolved/resolved-019f3da9-...-implement-admin-ui.md` — the concrete
  JS-need driver.
