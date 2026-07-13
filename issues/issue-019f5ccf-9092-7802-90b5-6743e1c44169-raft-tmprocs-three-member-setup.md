# Initial development: RAFT support, running under tmprocs with 3 members

## Context

First real implementation milestone for event-sorcerer (currently pure vision — `vision.md` +
`CONTEXT.md`, no code yet). The initial development target: get RAFT support working, running
locally as 3 members under `tmprocs`, each instance pointing at its own separate log file (own
storage root), so a 3-voter group can actually be exercised end-to-end during development.

This lines up with `vision.md`'s "Consistency and replication" section (`rafts=` join-time
config, one group = one named collection of topics/projections, an instance declares which
groups it's a voting member of at startup) and "Data storage model" (storage root is always a
caller-supplied path, never discovered internally — each of the 3 local members needs its own
distinct path).

## Relevant files

- `vision.md` — "Consistency and replication" section: `rafts=` CLI shape, group membership.
- `vision.md` — "Data storage model" section: caller-supplied storage root, one per instance.
- `vision.md` — "Open questions / tradeoffs", `fab8`: RAFT library and storage engine choice —
  still open, relevant to how this gets implemented.
- No source tree exists yet — this issue covers the first code to be written.
