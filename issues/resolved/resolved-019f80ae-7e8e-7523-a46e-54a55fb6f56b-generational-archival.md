# Generational archival for never-TTL, already-projected events

## Context

<a name="the-proposal"></a>

Surfaced while grilling `issue-019f6bef-...-global-per-group-event-store.md`'s
`delete_after = NULL` (never-evict) design. Proposal: events that are
never-TTL (`delete_after = NULL`) and already projected get copied
into a separate archive file, then removed from the current/active
file, so the archive file can be moved to cold storage independently
of the hot database file.

**Constrained by `resolved-01a09fd3-...-ttl-eviction-determinism.md`'s
grill (2026-09-14): archival moves bytes, never rows.** "Removed from
the current/active file" above most naturally reads as deleting rows —
it was written before `issue-01a09fd3-...-file-backed-bundle-storage.md`
— and *that* version carries a determinism defect. Gate 2 dedup is
`ON CONFLICT (id) DO NOTHING` against the live event rows, so a member
that has archived and one that has not answer it differently for the
same entry at the same log index: divergent state from identical
input. Keep the row (`id`, `delete_after = NULL`, metadata) and move
only the body. Rows are small and these events are never-TTL by
definition, so retaining them costs little, and
`file-backed-bundle-storage` already frames archival as a file-level
operation ("rewrite-and-rename into a new generation... standard LSM
compaction", composing with this issue).

**The row must not record *which* generation holds the body.** That
was the obvious way to write the previous paragraph and it is ruled
out by the same invariant this issue leans on elsewhere:
`file-backed-bundle-storage`'s "No replicated state may depend on
which shape a member used. The offset index therefore lives *inside*
the compact file, never in an `events` column ... Violate it and a
column whose value differs per member sits in a table whose other
columns must not." A generation pointer is exactly such a column —
members archiving on different schedules would hold different pointers
for the same `id` at the same log index. Resolving a body to its
generation is member-local bookkeeping, alongside storage shape, and
stays out of the row.

**With that constraint, the grace period needs no promotion to a
log-anchored event** — unlike routine TTL eviction, which
`docs/adr/0005-log-driven-ttl-eviction.md` had to promote. A
bytes-only archival governs nothing but *physical placement*, which is
member-local under `file-backed-bundle-storage`'s standing invariant
("members may legitimately differ on it the way they differ on page
layout"). The grace period may stay wall-clock, and may even differ
per member.

**What would break it: `apply()` reading an archived body.** Cold
storage makes a read slow or failing, a fetch inside `apply()` is
ambient nondeterminism, and a *failed* fetch is worse than divergence
— an `apply()` that errors is the one genuine poison pill
(`resolved-019f8c19-...#apply-must-be-total`). The plugin contract does not currently
*hand* a plugin anything archivable: `issue-01a08744-...#plugins-invoked-per-part`
describes what a plugin is invoked with — "per-part, with the whole
bundle as context" — and that bundle's bytes are always warm. But it
describes the input, not a prohibition on reaching further, so the
rule needs stating rather than inferring: **`apply()` may read bodies
only from the entry it is applying.**

**Real, deliberately-named tension with `vision.md`'s "Windowed event
sourcing" section**, which is unusually emphatic: *"there's no 'tiered
storage' escape hatch making it accidentally fully event-sourced...
this needs to be true and enforced from day one."* This proposal is
*not* that escape hatch, if scoped carefully: windowed retention still
governs whether an event survives at all (untouched, the core
guarantee); generational archival only governs *where* an
already-decided-to-be-kept-forever event physically lives (hot vs.
cold storage), strictly limited to events an operator already,
explicitly marked `delete_after = NULL`. It must never become a way to
quietly extend a TTL'd event's life — that boundary has to stay hard
for this to not violate the no-escape-hatch principle. Motivation: for
high-value topics, operators may want "true event-sourcing" (eternal
history) specifically, not just windowed — this is opt-in per-topic/
per-event, not a change to the default.

<a name="grace-period"></a>

**Genuinely hard, unresolved question, not assumed: how does the
system know an event has "already been projected"?** Projectors are
independent, external, potentially many and slow-moving, with no
obvious signal for "every consumer that cares about this event has
consumed it" — a real tracked signal would need a subscriber/cursor
registry and could block archival indefinitely if a subscriber
permanently stops consuming. A simpler alternative: a configurable
grace period (archive after N days), trusting `vision.md`'s existing
"projectors must stay ahead of TTL" rule rather than a real tracked
completion signal. Not resolved here.

## Relevant files

- `issues/issue-019f6bef-...-global-per-group-event-store.md` —
  `delete_after = NULL`, the never-evict mechanism this builds on.
- `vision.md` (Windowed event sourcing section) — the
  no-tiered-storage-escape-hatch stance this must not violate.
- `issues/resolved/resolved-019f80ab-...-events-evict-immediately.md` — related
  but opposite-direction concern: getting rid of data faster, not
  keeping it longer.

## Grill Log

### 2026-12-15

- Q: The issue assumes file-backed generational bundle storage, but
  `file-backed-bundle-storage` is an unimplemented exploratory plan; bodies
  live in the `es_bundles.bytes` column today (no compact files, offset
  index, or generations in code). What should this issue deliver? — A:
  Narrow it to what can ship now: a member-local archive step moving
  never-TTL bundle bodies out of `es_bundles.bytes` into an archive file,
  leaving `es_events` rows untouched, triggered by a per-member grace
  period, with body resolution checking the hot column then the archive.
  Does not depend on `file-backed-bundle-storage`; that issue's format
  replaces this one's if it lands later.
- Q: When is a bundle's body eligible for archival, given a bundle can
  hold parts with different TTLs? — A: Whole bundles only (ADR 0016 keeps
  bundles as logged). Eligible when no live TTL'd part remains (every
  part is never-TTL, tombstoned, or purged) and the grace period has
  elapsed since the bundle's `log_index` was applied. Mixed bundles stay
  hot until their TTL'd parts expire. Per-part splitting rejected: it
  needs a split `es_bundles.bytes` representation, contradicting ADR 0016.
- Q: Grace-period setting and archive file format? — A: Accepted as
  proposed (see "Decided design" below). User added: every entry should
  carry a `content-size: {value}`. Finding: the wire frame already
  requires `Content-Length` on every part (`network/frame.rs`, rejected if
  absent or if it disagrees with the digest), and no `content-size`
  header exists. Interpreted as that same header; no new header added.
  The archive record `length` field is consistent with it.

## Decided design (post-grill; supersedes "the proposal" above where they differ)

- **Scope.** Member-local archive of never-TTL bundle bodies. Does not
  depend on `file-backed-bundle-storage`; its format replaces this one if
  it lands. Bodies live today in `es_bundles.bytes`.
- **Moves bytes, never rows.** `es_events` rows are untouched, and no
  column records which archive file holds a body.
- **Eligibility.** Whole bundles only. A bundle is eligible when no live
  TTL'd part remains (every part is never-TTL, tombstoned, or purged) and
  the grace period has elapsed since the bundle's `log_index` was applied.
  This never extends the life of a TTL'd event.
- **Setting.** Per-member storage setting `archive_after`, an ISO 8601
  duration (ADR 0026); null or absent means archival is off (the
  default). Not replicated group config.
- **"Already projected".** Resolved as the grace period, not a cursor
  registry; relies on `vision.md`'s "projectors stay ahead of TTL".
- **Archive file.** Append-only, one per run, named
  `archive-<first_log_index>-<last_log_index>.bundles`: records of
  `log_index`, length, bytes, then a footer index `log_index → offset`.
  Write and fsync the file, then in one transaction set
  `es_bundles.bytes` to NULL for the archived rows and record them in the
  member-local, non-replicated table `es_archive_index (log_index → file)`.
  A crash before the transaction leaves a harmless duplicate copy.
- **Reads.** A body-resolution function checks the hot column, then the
  archive. A missing archive file is an error to the caller, never inside
  `apply()`. `apply()` reads bodies only from the entry it is applying;
  add a test for that rule.
- **Docs.** Add ADR 0027 and `CONTEXT.md` terms (archive, archived body).
