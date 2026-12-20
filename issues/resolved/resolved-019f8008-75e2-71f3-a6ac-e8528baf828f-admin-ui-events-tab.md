# Admin UI: Events tab

## Context

Spun out of scoping `resolved-019f3da9-...-implement-admin-ui.md`'s own
implementation. Originally named as two separate views ("tree-based
causal tracing" and "linear event history") in `vision.md`'s
Observability section — revised to **one tab, "Events," with a mode
selector** (`linear`, `links[{key}]`), not two separate views.

**Built around a reusable `es-event-card` web component**: a header
panel (event metadata: `es-event-kind`/`es-id`/`es-topic`/`es-links`),
a body panel (content rendered per the event's content-type — not a
one-size-fits-all renderer), and a children panel (events related to
this one). Which events populate the children panel depends on the
active mode:

- **`linear` mode** — children are just the next/previous events in
  the topic's own chronological order. Uses the already-designed
  bounded range-read route directly
  (`GET /topics/v1/{group}/{topic}?since=&length=`,
  `resolved/resolved-019f6bef-...-event-point-lookup-api.md`) — no new capability
  needed for this mode.
- **`links[{key}]` mode** — children are events whose `es-links[key]`
  points *at* this card's event (what this event caused, not what it
  was caused by). Uses `GET /events/v1/{group}/{topic}/{id}/links/{key}`
  (one key) or `GET /events/v1/{group}/{topic}/{id}/links` (all keys —
  useful for populating a key-switcher UI element, since every
  returned part carries an `es-link-key` header), both resolved in
  `issue-019f6bef-...-global-per-group-event-store.md`. No longer
  blocked.

> **Updated 2026-11-29:** read routes moved from `/events/v1` to
> `/topics/v1/{group}/{topic}[/entry/{id}]`
> (`docs/adr/0010-topics-and-projection-types-are-one-concept.md`).
> **Updated 2026-12-13:** the reverse-link routes are built, at
> `/topics/v1/{group}/{topic}/entry/{id}/links[/{key}]`
> (`api/src/routes/topics.rs`).

## Blocked on

- `issue-019f8166-...-admin-ui-crate-scaffold.md` — implementation
  sequencing dependency: needs a running admin-ui process/routing
  skeleton to mount into. Not a design dependency — this issue's own
  design is fully resolved below.

## Relevant files

- `issues/resolved/resolved-019f3da9-...-implement-admin-ui.md` — parent issue;
  Grill Log has the separate-deployable/WebSocket/`handlebars`
  decisions this tab's implementation builds on.
- `issues/issue-019f6bef-...-global-per-group-event-store.md` — the
  reverse-links capability `links[{key}]` mode depends on.
- `issues/resolved/resolved-019f6bef-...-event-point-lookup-api.md` — the
  point-lookup/range-read routes both modes read from.

## `es-event-card` component design

- **Children panel is lazy, not front-loaded.** Rendered collapsed by
  default with an explicit expand toggle; expanding fires the `hx-get`
  against the mode's data route (see above — no new route needed,
  both modes already read from resolved routes). Avoids fetching an
  entire subtree eagerly for deep chains.
- **Pagination**: fetch `LIMIT n+1`. If the extra row is present, set a
  boolean `has_more` and render only `n`, with a "load more" control
  carrying a cursor (last-seen `log_index`). Not `COUNT(*)` — doesn't
  get index-accelerated and degrades as history grows.
- **Has-children indicator**: a boolean `EXISTS(...)` check, not an
  exact count — same reasoning as pagination.
- **Ordering**: children ordered by `log_index`, not any per-emitter or
  client-supplied sequence field — independent emitters can otherwise
  produce colliding near-simultaneous values, and `log_index` is the
  one strictly gap-free, totally-ordered field available (see
  `vision.md`'s own UUIDv7 tie-breaking caveat).
- **Header panel's links open in a dialog, not a navigation.** Each
  entry in the header's rendered `es-links` list is a plain
  `<a href="...">` (browser-default styling, no custom CSS class) with
  `hx-get` on the same anchor targeting a shared native `<dialog>`'s
  content slot. Opening fetches the target event via the point-lookup
  route and renders it through the *same* `es-event-card` fragment —
  recursion (a link inside the dialog opens another dialog-level card)
  is automatic, no extra plumbing required. The opened card's own
  children-panel mode defaults to whichever link key was followed to
  reach it.
- **Kind-aware header enrichment is explicitly out of scope for now.**
  The header stays generic (kind/id/timestamp/`log_index`/links) with
  no per-kind summary logic. A per-kind renderer registry is a
  plausible future extension point but isn't needed for this tab to be
  useful.

### Keyboard navigation

- **Tree/children traversal**: a lightweight, custom "roving
  selection" — a tracked selected-event-id plus a CSS highlight class
  — not real DOM focus/`tabindex` and not a full ARIA treegrid
  pattern. Deliberately simpler, and it tolerates async lazy-loaded
  children with no special-casing: an in-flight fetch just means
  there's nothing to move into yet.
  - **ArrowDown**: first child if expanded, else next sibling, else
    walk up to an ancestor's next sibling.
  - **ArrowUp**: mirror — deepest visible descendant of the previous
    sibling, else the parent.
  - **ArrowRight** / **ArrowLeft**: expand/collapse *and* move
    selection, reusing the exact same toggle the mouse-click expand
    control calls — no separate Enter/Space handler needed.
  - Scoped to only fire when focus isn't inside a text input/textarea.
- **Dialog focus needs no custom JS.** Native `<dialog>.showModal()`
  traps focus and closes on Escape; closing returns focus to whatever
  triggered it (the clicked link) automatically. Don't add custom
  focus-management code here — the native element already does this.

## Next steps

No longer blocked — both modes now have a resolved data source, and
the `es-event-card` component's structure, lazy-loading/pagination/
ordering behavior, link-dialog interaction, and keyboard navigation
are all designed above. Not yet scoped: exact mode-switching UX chrome
and the admin-UI backend's own route/fragment wiring (Handlebars
partial layout, HTMX attribute wiring specifics).

## Grill Log

### 2026-07-20

- Q: Concrete `es-event-card` structure — lazy-loading, pagination,
  ordering, and the header-links-open-in-dialog interaction? — A:
  Resolved as above. Lazy children (explicit expand toggle, not
  scroll-triggered), `LIMIT n+1`/boolean `has_more` pagination (not
  `COUNT(*)`), boolean `EXISTS(...)` has-children check (not exact
  count), ordering by `log_index` (not a per-emitter counter), and
  parent/link clicks open the target event in a native `<dialog>`
  rendered through the same card fragment (recursive for free).
  Kind-aware header enrichment explicitly deferred.
- Q: Keyboard navigation? — A: Custom roving-selection arrow-key
  traversal (not ARIA treegrid, not real DOM focus) for the tree;
  native `<dialog>` handles all dialog-related keyboard/focus behavior
  with zero custom code.

### 2026-09-03

- Consequence propagated from
  `issue-019f6761-...-causal-tracing-links.md`'s grill: **this tab needs
  a provenance affordance separate from its mode selector.** The
  `links[{key}]` mode iterates link keys generically, and
  `replica-origin` has been removed from the links map entirely —
  positions now travel as their own `es-positions` header (see
  `docs/adr/0001-event-positions-are-not-links.md`). So "where has this
  copy been" is no longer reachable by picking a link key, and won't
  appear in a key-switcher populated from `es-links`.
- What it should show instead: the provenance set as a list of
  positions, each with its two timestamps, plus the derived per-hop lag
  (`observed-at − group-observed-at`). Two presentation rules fall out
  of the design and should not be discovered the hard way: **never sort
  by timestamp** (the clocks are unsynchronized, values are
  non-monotonic along a chain), and **render a negative lag as evidence
  of clock skew** rather than hiding or clamping it.
- `es-hop-count` is worth surfacing next to the list, since
  `entries ≠ hop-count + 1` is the only signal that a hop stripped
  provenance — though the comparison is diagnostic rather than a simple
  test, because merged alternate paths inflate the count while
  stripping deflates it.

## Implementation notes (2026-12-13)

Built in `es-admin-sdk/src/events/` (`events::view(&upstream)`, mounted by
`es-admin-service`), with the card as the `es-event-card` Handlebars partial
(`es-admin-sdk/templates/event_card.hbs`). Where the build differs from, or
adds to, the design above:

- **Two read paths, because neither covers the tab.** The plain-HTTP reads
  (`/topics/v1/...`) return only the stored `es-*` headers: no log position,
  no `es-positions`, no `es-hop-count`. The WebSocket delivers all three, but
  has no point lookup and no reverse links. So linear mode reads a topic over
  the WebSocket (a bounded subscription, started after a `{index}.{part}`
  cursor, with one extra event for `has_more`), and `links[key]` mode and the
  dialog read over HTTP.
- **Provenance is rendered, but only for linear-mode cards.** Those cards list
  `es-positions` in the order they are carried, show the per-hop lag
  (`observed-at - group-observed-at`), mark a negative lag as clock skew, and
  show `es-hop-count` with a note when `entries != hop-count + 1`. Cards in
  `links[key]` mode and in the dialog have none, because the HTTP read does not
  return those headers. Closing that gap means adding them (and a log position)
  to the read routes.
- **`links[key]` pagination cannot use `log_index`.** The reverse-link read has
  no bounds and reports no log position, so the admin UI reads the whole list
  and pages it by the last-shown event's id and link key. Linear mode pages by
  log position as designed.
- **Linear mode's children panel** lists the events after this one in the
  topic. The issue says "next/previous"; only "next" is built.
- **No has-children indicator.** The `EXISTS(...)` check would cost one extra
  read per card on a page, so the toggle is always shown.
- **A header link names only an event id**, and a link does not say which topic
  holds its target (`CONTEXT.md`, Link). The dialog looks in the topic of the
  card the link is on, and when it finds nothing it offers a topic field. A
  read route that finds an event by id alone would remove the guess.
- **The admin UI's reads are unauthenticated**, like its WebSocket, and
  `Upstream` now keeps the instance URL so that it can make the HTTP reads.
- **Dialog recursion replaces the dialog's content**: a link inside the dialog
  replaces the dialog's content, with no way back.
- **The WebSocket read has no end-to-end test.** No cheap in-process WebSocket
  stand-in for an instance exists, so `UpstreamReader::page` is not run in a
  test. Its cursor-to-`Since` mapping is a pure function with a unit test, and
  the handlers are tested against an in-memory reader.
- A fragment that cannot be produced (nothing found, instance unreachable) is
  an error item with status 200, because HTMX does not swap error statuses.
