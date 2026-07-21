# Verify MVCC conflict detection works with a single global per-group event store

## Context

Surfaced while grilling `resolved-019f3da9` (implement admin UI)'s
Events-tab UI design, which led to reconsidering
`issue-019f6bef-...-event-topic-index.md`'s scope (expanding from a
thin `id -> topic` pointer into a genuine global per-group event store
holding full event content). `per-group-storage-layout`'s original
per-topic-table split was specifically motivated by turso's MVCC
(`BEGIN CONCURRENT`) giving real, non-contending concurrent writers
when different topics touch disjoint *tables*. If everything collapses
into one shared table (different topics as disjoint *rows* within it,
not disjoint tables), the open question is whether turso's actual MVCC
conflict-detection operates at row granularity (preserving the same
non-contention property) or something coarser (e.g. page or
table-level), which would reintroduce the write-contention problem the
per-topic split was built to avoid.

**Commitment, matching the precedent already set for `BEGIN CONCURRENT`
itself in `per-group-storage-layout`:** verify this empirically once
there's code to test — not assumed either way, consistent with this
project's "trust but verify the storage engine's own claims" practice
already applied to turso repeatedly throughout this design. If real
row-level conflict detection does *not* hold, commit to using NQAF
(`standards.md`) to request/patch that behavior into
`earlye-forks/turso`, rather than reverting to per-topic tables by
default.

## Relevant files

- `issues/issue-019f6bef-...-event-topic-index.md` — the table whose
  expansion motivates this.
- `issues/issue-019f67cd-...-per-group-storage-layout.md` — original
  per-topic-table MVCC rationale.
- `standards.md` (Vendored dependency: Turso; Patching forked
  dependencies via NQAF).
