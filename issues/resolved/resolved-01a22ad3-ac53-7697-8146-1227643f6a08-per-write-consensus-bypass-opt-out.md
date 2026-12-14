# Per-write consensus-bypass opt-out for projection writes

## Context

Before this change, every projection write went through RAFT consensus
unless its type was registered `consensus: bypass` (per-type bypass,
PR #63, resolved in
`issues/resolved/resolved-01a23f8a-...-per-type-consensus-bypass.md`).
The type alone decided, and Gate 1 refused a client-supplied
`es-consensus` header on a projection part.

This issue lets a **single write** choose, but only on a type that
asks for that.

## Decided (grill 2026-12-07)

- `required` and `bypass` stay absolute. No write can override them.
- Add a third type setting, `consensus: optional`. It is immutable,
  like the other two: a type cannot change to or from `optional`.
- An `optional` type promises readers only what `bypass` promises:
  members may hold different rows. A consensus write to an `optional`
  type still gains log durability and replay. Reason: a consensus
  write whose `es-source-index` is below a bypassed row that a
  follower never received is skipped on the leader but applied on that
  follower. We accept this rather than build convergence machinery or
  a second source index.
- A write chooses with a per-part request header
  `es-consensus: bypass | required`, the same name as the stored
  marker. An absent header means consensus.
  - Gate 1 validates only the header's value (it has no registry).
  - The type-aware check sits with `check_bypass`: the header on a
    part whose type is `required` or `bypass` is a 400, even if the
    value matches the type.
- A bundle whose parts resolve to different paths (from type or from
  header) stays a 400, atomic or not. Callers decide at the bundle
  level and send two requests if they need both paths.
- Authorization is deferred. Anyone who can write to an `optional`
  type can bypass consensus. Add a note to
  `issues/issue-019f6762-...-minimal-admin-scoped-authz.md`.
- Record the decision in an ADR, and add `optional` to the
  **Bypassed write** entry in CONTEXT.md.

## Relevant files

- `issues/resolved/resolved-019f6c82-f6e7-7a22-aa95-fcd03612136d-topic-projection-unification-consequences.md`
  — the grill log entry for consequence #1.
- `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`
  — `es-source-index` conditional upsert.
- `issues/resolved-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
  — Durability tiers axes.

## Grill Log

### 2026-12-07

- Q: May a single write bypass consensus on a type registered
  `consensus: required` (or force consensus on a `bypass` type)?
  — A: No. `required` and `bypass` stay absolute. Instead, add a third
  type setting, `consensus: optional`, under which each write chooses.
- Q: What does an `optional` type promise readers, given that a
  consensus write whose source index is below a lost bypassed write's
  is skipped on the leader but applied on a follower that lacks the
  bypassed row? — A: The same as `bypass`: no promise that members
  hold the same rows. A consensus write still gains log durability and
  replay. No convergence machinery and no second source index.
- Q: How does a write to an `optional` type choose? — A: A per-part
  request header `es-consensus: bypass | required` (same name as the
  stored marker). Absent means consensus. The header is a 400 on a
  part whose type is `required` or `bypass`, even if the value
  matches. Gate 1 validates only the value; the type-aware check
  lives with `check_bypass`.
- Q: May one bundle mix bypassed and consensus parts now that the
  choice is per part? — A: No. Any bundle whose parts resolve to
  different paths stays a 400, atomic or not; callers decide at the
  bundle level. Defaults accepted without objection: `optional` is
  immutable; authorization is deferred to the authz issue; add an ADR
  and a CONTEXT.md entry.
