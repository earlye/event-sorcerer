# Admin UI widget that shows pending scrub

## Context

Spun out of the 2026-12-22 grill of
`resolved-01a27d32-331b-765c-9952-495119eae23c-admin-read-es-pending-scrub.md`.
That issue delivers only the backend read: `node.pending_scrub()` and
`GET /cluster/{group}/pending-scrub`, answered by the member that receives
the request. After a purge of leaked data, an operator needs to see in the
admin UI how much cleanup each member still owes.

## Scope

- Build a web component that displays pending scrub.
- Wire it into the admin UI.

Observed on 2026-12-22, to be checked when this is picked up:

- The admin UI is server-rendered with HTMX and has only an Events tab.
  A search of `es-admin-sdk` and `es-admin-service` found no existing web
  component.
- It talks to a single `--instance-url`, calls no `/cluster` route and has
  no way to choose a member. Member ids and URLs come from
  `GET /cluster/{group}/metrics`.

## Blocked by

- `resolved-01a27d32-331b-765c-9952-495119eae23c-admin-read-es-pending-scrub.md`

## Relevant files

- `es-admin-sdk/src/events/mod.rs` — the only tab today.
- `es-admin-service/src/main.rs` — takes the single instance URL.
- `api/src/routes/admin.rs` — the `/cluster` routes.

## Decisions that apply

- `docs/adr/0031-ui-components-are-web-components.md`
- `docs/adr/0035-htmx-renders-server-html-and-components-fetch-their-own-data.md`
