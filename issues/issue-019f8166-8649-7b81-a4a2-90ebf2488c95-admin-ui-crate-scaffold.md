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

Paused mid-`md-issue-fix` (2026-07-21) — see Grill Log below for why.
Re-run `/md-issue-fix` on this issue once
`issue-019f6760-...-multi-group-instantiation-routing.md`,
`issue-019f6760-...-events-api.md`, and
`issue-019f6761-...-client-sdk-crate.md` have real Rust implementations
(not just resolved designs), so this crate can be a genuine
`client-sdk` consumer against a live WS route instead of a stub.

## Grill Log

### 2026-07-21

- Q: Crate name/layout/workspace membership? — A: Two crates, both
  joining the root workspace: `es-admin-sdk` (library — mirrors
  `event-sorcerer-sdk`'s mountable-router pattern: owns the admin-ui
  routes/handlers/`handlebars` templates/`SecurityContext` wiring as a
  plain `Router`-returning function, no opinion on port/prefix/hosting)
  and `es-admin-service` (thin binary — mirrors `api`'s hosting
  pattern: stands up the HTTP server, picks the mount prefix, supplies
  the concrete bearer-token-resolution impl, wires CLI args). This
  split deliberately mirrors the existing `event-sorcerer-sdk`/`api`
  split so a future `event-sorcerer-single` binary can embed both
  `event-sorcerer-sdk` and `es-admin-sdk` directly in one process,
  matching the "future `heavy-server` convenience binary" possibility
  already noted in the parent epic's 2026-07-18 Grill Log entry.
- Q: Is a real, live `client-sdk` connection to a running group
  buildable right now? — A: No — confirmed by code search that neither
  `client-sdk` (any crate) nor a WebSocket/subscribe route exists
  anywhere in `event-sorcerer-sdk` or `api` today; both are
  design-resolved only (`issue-019f6760-...-events-api.md`,
  `issue-019f6761-...-client-sdk-crate.md`), not implemented. Those, in
  turn, depend on `issue-019f6760-...-multi-group-instantiation-routing.md`,
  also design-resolved but not implemented. Paused this issue rather
  than building `es-admin-sdk`'s upstream connection against a stub —
  the three prerequisite issues above already exist and are
  shovel-ready for `md-issue-fix` in dependency order (routing →
  events-api → client-sdk-crate); no new issue needed.
