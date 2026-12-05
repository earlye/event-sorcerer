# /ws/v1 projection resend has no marker for where it begins

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

A `/ws/v1` subscription to a projection type gets the current rows,
then live upserts and deletes from a broadcast feed. If the subscriber
lags past the feed buffer, the server sends the current rows again.

Nothing marks where that resend begins, so the client cannot treat it
as a full replacement of its copy. A resend leaves tombstones out, so a
row that was deleted while the subscriber lagged stays in the client's
copy for good.

## Decided fix (grilled 2026-12-04)

- **Marker.** The server sends a bodiless `es-meta-op: current-rows`
  document, carrying `es-meta-sub`, before every pass of current rows:
  the initial pass, every lag resend (`send_rows_again()`), and the
  checkpoint `Replaced` resend, which takes the same path. The existing
  `caught-up` ends the pass. Only projection subscriptions send it.
  Today the initial pass already ends with `caught-up`, but nothing
  marks its start.
- **Client rule (mark and sweep).** On `current-rows`, the client marks
  every row it holds as unconfirmed but keeps showing them. An upsert
  confirms its row; a delete removes its row. On `caught-up`, the
  client drops every row that is still unconfirmed. A second
  `current-rows` before `caught-up` (lag during a pass) marks
  everything again. This covers the deletes that the server drops
  mid-pass for rows it has not sent yet (`row_sent` in `ws.rs`): those
  rows are never sent again, so they stay unconfirmed and are dropped.
- **Docs.** Edit in place, no new ADR: ADR 0010 decision 3, ADR 0012's
  message list, `vision.md`'s server-sends lists, and the `ws.rs`
  module docs (describe the client rule; drop the gap text about missed
  deletes; narrow the TTL gap text to subscribers that never fall
  behind). `CONTEXT.md` now defines **Current rows**.
- **Tests.** Existing projection tests in `api/tests/websocket.rs`
  expect `current-rows` before the first row, and the `apply_entry`
  client model gains the mark-and-sweep rule. The lag resend is tested
  with a unit test on the step logic in `ws.rs`, not by overflowing the
  feed over a real socket, which would be flaky. No separate test for
  the checkpoint resend.
- **Out of scope.** The TTL-expiry issue stays open. Update its text to
  say that a resend now clears expired rows only for subscribers that
  fall behind.

## Blocking

- `issue-01a24297-fbd4-7353-9560-6b80d57d7b28-projection-ttl-expiry-not-announced.md` — once a resend replaces the client's rows, it also clears rows
  whose expiry was never announced. That is a partial fix for that issue,
  not the whole of it.

## Relevant files

- `api/src/routes/ws.rs` — projection subscriptions, the lag resend,
  and the module docs that describe this gap.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md`
- `docs/adr/0012-one-multiplexed-websocket-per-client.md`

## Grill Log

### 2026-12-04

- Q: What should the client do between the start marker and `caught-up`? — A: Mark and sweep. On the start marker the client marks every row it holds as unconfirmed but keeps showing them; an upsert confirms its row, a delete removes it; on `caught-up` the client drops every row still unconfirmed. A second start marker before `caught-up` marks everything again. Rejected: clearing the copy on the start marker, because the view would be empty or partial until `caught-up`. The start marker precedes the initial pass too, not only resends, so clients have one code path.
- Q: What is the start marker called? — A: A bodiless `es-meta-op: current-rows` document carrying `es-meta-sub`, sent only on projection subscriptions; the existing `caught-up` ends the current rows. Rejected: `replace` (invites clearing the copy immediately) and `resync` (implies an error, yet every first pass gets it). **Current rows** added to `CONTEXT.md`.
- Q: How is the decision documented and tested? — A: Edit ADR 0010, ADR 0012, `vision.md` and the `ws.rs` docs in place, no new ADR (this fills a hole in ADR 0010 decision 3 rather than reversing it). Test the initial-pass marker through the existing socket tests; test the lag resend with a unit test on the step logic. Rejected: forcing a real lag over a socket by writing past the 1024-write feed capacity, because the test would be flaky.
