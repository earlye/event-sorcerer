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
