# Admin UI: crate scaffold

## Context

Spun out of scoping `resolved-019f3da9-...-implement-admin-ui.md`'s own
implementation sequencing. That epic bundled three separable chunks of
work into one issue; this is the first of the three — standing up the
admin-ui deployable itself, before either view has anything to mount
into.

Scope:

- A new crate/deployable, not embedded in `api` — an ordinary
  `client-sdk` consumer talking to a running event-sorcerer group over
  real HTTP/WS, not a backdoor into the core (parent issue's
  separate-deployable decision, 2026-07-18 Grill Log entry).
- `SecurityContext` + injected bearer-token-resolution trait wiring
  (`issue-019f6762-...-minimal-admin-scoped-authz.md`), enforced at
  this crate's own HTTP boundary.
- Base HTMX + `htmx-ext-ws` page shell wired to the group's live-update
  WS route, so the two views built on top have a working
  out-of-band-swap target to hook into — no view-specific content yet.
- `handlebars` template setup: base layout partial only, no view
  partials.
- A routing skeleton with a mount point for the Events tab and generic
  projection view to attach their own routes/handlers once
  implemented.

## Relevant files

- `issues/resolved/resolved-019f3da9-...-implement-admin-ui.md` — parent epic;
  Grill Log has the separate-deployable/WebSocket/`handlebars`
  decisions this scaffold implements directly.
- `issues/issue-019f6761-...-client-sdk-crate.md` — the SDK this crate
  consumes as an ordinary caller.
- `issues/issue-019f6762-...-minimal-admin-scoped-authz.md` —
  `SecurityContext`/trait pattern to wire in at this crate's boundary.

## Blocking

- `issue-019f8008-...-admin-ui-events-tab.md` — needs a running
  admin-ui process/routing skeleton to mount into.
- `issue-019f8008-...-admin-ui-generic-projection-view.md` — same.

## Next steps

First implementable slice of the admin-ui epic — no other
admin-ui-specific design work blocks it. Not yet decided: crate name,
exact directory layout, and whether it joins the existing Cargo
workspace (`event-sorcerer-sdk` + `api`) or lives in its own.
