# Subscribing to a projection type before the serving member knows it

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

When a `/ws/v1` subscribe arrives at a member that has not yet applied
the type's `topic.created { asProjection: true }`, the member sets up an
ordinary topic subscription. It sends `caught-up`, and then never sends
any of the type's rows, even after the member applies `topic.created`.
The client gets no sign that anything is wrong.

## Options raised

- End the subscription with an error once the member learns that the
  topic is a projection type.
- Upgrade it in place to a projection subscription.
- Make the member wait, or refuse, until it has applied up to some index.

Each is new protocol behaviour, so this needs a grill.

## Relevant files

- `api/src/routes/ws.rs` — subscribe handling.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md`
