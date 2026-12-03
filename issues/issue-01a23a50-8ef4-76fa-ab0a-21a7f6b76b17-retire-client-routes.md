# Retire the toy /client routes

## Context

`POST /client/{group}/write` and `GET /client/{group}/read` are the toy
harness that came before the real Events API. The events-api issue
(`issues/resolved/resolved-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md`)
added `POST /events/v1/{group}` beside them, and decided in its
2026-12-02 grill to keep `/client/*` for now. The reason was that
`api/tests/` calls these routes in about 30 places and parses the JSON
`WriteResponseBody`. Retiring them was split out to this issue.

Both write routes now share `events::publish`, so `/client/{group}/write`
is a thin wrapper that converts the outcomes to JSON.

## What retiring involves

- Migrate the tests in `api/tests/cluster.rs` and `api/tests/topics_read.rs`
  from `/client/{group}/write` to `/events/v1/{group}`, parsing its
  `multipart/mixed` response.
- Decide what replaces `GET /client/{group}/read`, which returns every
  event in the group. The `/topics/v1` range reads cover one topic at a
  time, so tests that read across topics need another route or several
  reads.
- Update the places that name `/client/*`: the `main.rs` log lines
  about the event-kind allow-list, the `bundle_not_submitted` help text
  in `api/src/lib.rs`, and `docs/adr/0008-chain-purge.md`.

## Relevant files

- `api/src/routes/client.rs` — the toy routes.
- `api/src/routes/events.rs` — `events::publish`, which both write
  routes share.
- `api/tests/cluster.rs`, `api/tests/topics_read.rs` — the callers.
