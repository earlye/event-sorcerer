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

A likely fix is a protocol message that means "replace your rows with
what follows", sent before the resend (and possibly one after it). This
is new protocol behaviour, so it needs a grill first.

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
