# Admin read access to `es_pending_scrub`

## Context

Spun out of the 2026-12-15 grill of
`resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`.
That issue makes purge scrubbing eventually consistent: a purge records
the byte ranges to overwrite in a member-local `es_pending_scrub` table
in the same transaction that deletes the event rows, and a sweep later
overwrites them with `0x55`. Purge and scrub are used after sensitive
data has leaked, so an operator needs to see how much cleanup is still
owed and which bundles it covers.

`es_pending_scrub` is member-local and never replicated, so nothing in
the event log shows its length or contents.

## Scope

- `node.pending_scrub()` in the SDK and `GET /cluster/{group}/pending-scrub`,
  copying `eviction-cleanup`. Per member: the member that receives the request
  answers for itself, from the running process.
- The response carries totals over the whole table (row count and bytes owed,
  where bytes owed is the sum of `range_end - range_start`) and one page of rows.
- Each row carries the log index, file name, start, end, and whether a pin is
  deferring it. That flag is true only for rows in the hot file of a pinned
  bundle. A row without it can still be stuck for another reason, which this
  read does not report.
- Paging: the caller gives the page length, which defaults to 50. Rows come
  oldest log index first. The next page is requested with a cursor that marks
  the last row returned, not a numeric offset, because the sweep deletes rows
  between pages.
- Read-only. It does not scrub, retry or delete rows.
- No authorization, like the neighbouring `/cluster` routes. Authorization is tracked in
  `issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`.
- No admin UI. The admin UI is tracked in
  `issue-01a29ed2-7d76-7061-8859-56789e99ac85-admin-ui-pending-scrub-widget.md`.

## Relevant files

- `issues/resolved/resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — defines the table and the sweep.
- `event-sorcerer-sdk/src/storage/archive.rs` — writes and sweeps
  `es_pending_scrub`.
- `event-sorcerer-sdk/src/node.rs` — `eviction_cleanup()`, the precedent.
- `api/src/routes/admin.rs` — the `/cluster` routes.

## Grill Log

### 2026-12-22

- Q: Which transport: SDK method plus HTTP route, SDK method only, or a metrics event? — A: SDK method plus HTTP route. `node.pending_scrub()` and `GET /cluster/{group}/pending-scrub`, copying `eviction-cleanup`. A metrics event was rejected because a lagging or partitioned member could not report, and the row list would be replicated and retained.
- Q: Does this issue include the admin UI page? — A: No, backend only. The UI is tracked in `issue-01a29ed2-7d76-7061-8859-56789e99ac85-admin-ui-pending-scrub-widget.md`, as a web component wired into the admin UI.
- Q: How many rows should one read return? — A: Totals over everything, plus paging. The caller specifies the page length, with a default of 50.
