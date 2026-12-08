# Per-write consensus-bypass opt-out for projection writes

## Context

While grilling `issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md`
(2026-11-29), we decided that every projection write goes through RAFT
consensus by default. A projection type can opt out with
`consensus: required | bypass`, a new fourth Durability axis. The
design declares this opt-out, but nothing builds it yet, because no
projection write path exists.

We have not decided whether a **single write** should also be able to
opt out, for example with a header on `POST /events/v1/{group}`,
independently of its type's setting.

Things to work through:

- How a per-write bypass interacts with the `es-source-index`
  conditional upsert, which orders bypassed writes.
- What happens when the same type or entity receives a mix of
  consensus writes and bypassed writes.
- Whether a `multipart/mixed` bundle may mix bypassed parts with
  consensus parts. A bypassed part cannot be atomic with parts that
  go through consensus.
- Authorization: who may bypass consensus for one write.

Revisit once a projection write path exists.

## Relevant files

- `issues/resolved/resolved-019f6c82-f6e7-7a22-aa95-fcd03612136d-topic-projection-unification-consequences.md`
  — the grill log entry for consequence #1.
- `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`
  — `es-source-index` conditional upsert.
- `issues/issue-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`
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
