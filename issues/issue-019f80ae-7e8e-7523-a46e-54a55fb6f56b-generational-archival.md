# Generational archival for never-TTL, already-projected events

## Context

Surfaced while grilling `issue-019f6bef-...-global-per-group-event-store.md`'s
`delete_after = NULL` (never-evict) design. Proposal: events that are
never-TTL (`delete_after = NULL`) and already projected get copied
into a separate archive file, then removed from the current/active
file, so the archive file can be moved to cold storage independently
of the hot database file.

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
- `issues/issue-019f80ab-...-events-evict-immediately.md` — related
  but opposite-direction concern: getting rid of data faster, not
  keeping it longer.
