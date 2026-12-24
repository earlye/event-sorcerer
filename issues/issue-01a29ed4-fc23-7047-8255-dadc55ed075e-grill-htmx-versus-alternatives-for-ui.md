# Grill whether HTMX is the right AJAX transport for the admin UI

## Context

`docs/adr/0031-ui-components-are-web-components.md` decides that the UI
components that Event Sorcerer provides are web components. The admin UI is
server-rendered with HTMX today. Given that ADR, grill through whether HTMX
is the ideal AJAX transport or whether some other approach is better.

## Blocking

Possibly `issue-01a29ed2-7d76-7061-8859-56789e99ac85-admin-ui-pending-scrub-widget.md`,
because the answer would affect how that widget gets its data. Nobody has
decided that the widget has to wait.

## Relevant files

- `es-admin-sdk/src/events/mod.rs` — the HTMX router for the Events tab.
- `docs/adr/0031-ui-components-are-web-components.md`

## Grill Log

### 2026-12-24

- Q: Should a host application be able to use our components in its own pages,
  outside the admin UI? — A (a lean): Not yet, but it is planned. The admin UI
  keeps HTMX for now, and a component with live data fetches that data itself.
  The user pointed out that the instance's `/ws/v1` WebSocket can serve as the
  browser-facing data API.
- Q: What should a component connect to? — A: A URL that the page gives it. The
  admin UI proxies the socket and checks the `admin` role, because the
  instance's API has no authentication or `Origin` check. Forwarding only
  `subscribe` and `unsubscribe` at first was suggested and not answered.
