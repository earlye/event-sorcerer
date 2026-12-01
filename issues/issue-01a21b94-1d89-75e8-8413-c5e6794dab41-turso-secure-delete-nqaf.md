# NQAF ask: PRAGMA secure_delete in turso

**Deferred until:** 2026-12-15. Not planned before mid-December 2026.

## Context

Follow-up from `resolved-019f80ab-...-events-evict-immediately.md`
(`resolved-019f80ab-...-events-evict-immediately.md#residual-copies`).
An ordinary `DELETE` does not overwrite the deleted rows' bytes. They
stay in free pages of the database file until those pages are reused,
so an event that `events.evict_immediately` or TTL eviction removed
can still be read from the raw file.

SQLite closes most of that gap with `PRAGMA secure_delete`, which
zeroes deleted content. turso's `COMPAT.md` lists `secure_delete` as
not supported. It also lists in-place `VACUUM` as experimental, while
`VACUUM INTO` (writing a compacted copy to a new file) is supported.

Per `standards.md` (Patching forked dependencies via NQAF), the fix
belongs in `earlye-forks/turso` as an NQAF prompt, not a hand-kept
patch. Per the same file's rule for unverified engine claims, the
work should start with a red claim in `turso-conformance`: delete a
row that holds a known marker, checkpoint, and assert that the marker
bytes no longer appear in the database file. It needs a control that
must fail, such as the same test with `secure_delete` off.

Even with `secure_delete`, erasure is not absolute: SSD wear levelling,
copy-on-write file systems, and existing backups can all keep the
bytes. The eviction docs should keep saying that "evicted" means gone
from query results and harder to recover, not physically erased.

Open question: whether `VACUUM INTO` followed by swapping the files is
an acceptable stopgap until `secure_delete` lands. It would need a
per-node procedure, which overlaps with
`issue-01a21b94-...-evicted-copies-cleanup.md`.

## Relevant files

- `issues/resolved/resolved-019f80ab-b8db-7821-91e9-bbeb5f196b1e-events-evict-immediately.md`
  — the compliance motivation.
- `standards.md` (Patching forked dependencies via NQAF; Unverified
  engine claims go in `turso-conformance`).
- `docs/adr/0003-turso-conformance-crate.md` — why claims are red
  until they hold.
- turso `COMPAT.md` in `earlye-forks/turso` — the `secure_delete` and
  `VACUUM` rows.
