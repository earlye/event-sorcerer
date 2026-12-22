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

- An out-of-band read of the table's length (row count and total bytes
  owed) and its contents (log index, start, end, and whether a pin is
  deferring the bundle).
- Per member. The reader names the member it asks.
- Read-only. It does not scrub, retry or delete rows.

Open: the transport (an admin HTTP endpoint, an SDK call, or a metrics
event). The admin UI is the consumer.

## Relevant files

- `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
  — defines the table and the sweep.
- `issues/resolved/resolved-019f3da9-46a3-74e3-a810-3791e098a502-implement-admin-ui.md`
  — the admin UI that would show it.
- `issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`
  — the authorization that any admin read needs.
- `event-sorcerer-sdk/src/storage/archive.rs` — holds `es_archive_shreds`,
  the table that `es_pending_scrub` generalizes.

## Grill Log

### 2026-12-22

- Q: Which transport: SDK method plus HTTP route, SDK method only, or a metrics event? — A: SDK method plus HTTP route. `node.pending_scrub()` and `GET /cluster/{group}/pending-scrub`, copying `eviction-cleanup`. A metrics event was rejected because a lagging or partitioned member could not report, and the row list would be replicated and retained.
- Q: Does this issue include the admin UI page? — A: No, backend only. The UI is tracked in `issue-01a29ed2-7d76-7061-8859-56789e99ac85-admin-ui-pending-scrub-widget.md`, as a web component wired into the admin UI.
