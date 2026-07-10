# Implement admin UI

## Context

event-sorcerer needs an admin UI. This is a placeholder for future work,
not a spec — intentionally light on detail for now.

Known scope, per `vision.md`'s Observability section:

- Tree-based causal tracing view
- Linear event history view
- Group topology view with member health/metrics graphs

The backing data model for these views is already described in
`vision.md` (Observability): metrics are per-RAFT-group timeseries
events, and the admin UI is architecturally just an ordinary,
admin-scoped `client-sdk` consumer — not a special backdoor into the
core.

Preferred display mechanism: HTMX (server-rendered UI, minimal
client-side JS).

## Relevant files

- `vision.md` — Observability section describes the data model this UI
  consumes.
