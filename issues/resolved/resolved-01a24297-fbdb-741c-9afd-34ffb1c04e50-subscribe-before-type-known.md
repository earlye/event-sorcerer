# Subscribing to a projection type before the serving member knows it

## Context

Filed on behalf of the projections-api session after PR #48 merged. PR #48 implemented ADR 0010 projection types. The design history is in `issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md` (Grill Logs 2026-12-03 and 2026-12-04), and `api/src/routes/ws.rs`'s module docs list the known gaps.

When a `/ws/v1` subscribe arrives at a member that has not yet applied
the type's `topic.created { asProjection: true }`, the member sets up an
ordinary topic subscription. It sends `caught-up`, and then never sends
any of the type's rows, even after the member applies `topic.created`.
The client gets no sign that anything is wrong.

## Decision (grilled 2026-12-04, see `docs/adr/0017-a-subscribe-states-its-kind.md`)

- Every subscribe carries a required `es-meta-kind: events | projections`
  header. A missing header is `malformed`; `projections` without
  `es-meta-topic` is `malformed`. The registry lookup no longer picks the kind.
- A `projections` subscription to a type that the member doesn't know yet
  reads an empty snapshot, sends `caught-up`, and streams the type's writes as
  they apply.
- A new error code, `wrong-kind`, ends a subscription whose stated kind
  contradicts the topic: at subscribe time if the member already knows the
  topic, and later when it applies a contradicting registry write (a
  `topic.created`, or a topic auto-create on publish).
- Notification: the member broadcasts registry writes on its projection feed;
  each connection holds one receiver per group that it has topic
  subscriptions in, and passes `es_topics` upserts to those subscriptions;
  each subscription checks its own kind. After a checkpoint install
  (`Replaced`), a lagged receiver, or a registry write that cannot be read,
  every topic subscription looks its topic up in the registry again.
- Tests: update existing subscribes for the new header; cover `malformed`,
  `wrong-kind` at subscribe and later, a `projections` subscribe before the
  type exists, and a cluster test where a lagging follower takes a
  `projections` subscribe before it applies `topic.created`.
- Update the module docs in `api/src/routes/ws.rs` (protocol, error codes,
  and remove the known-gap note).

Options rejected in the grill: ending only after the member learns, upgrading
in place, and waiting for an applied index.

## Relevant files

- `api/src/routes/ws.rs` — subscribe handling.
- `docs/adr/0010-topics-and-projection-types-are-one-concept.md`

## Grill Log

### 2026-12-04

- Q: Which option fixes the bug: end with an error once the member learns (1), upgrade in place (2), or wait for an applied index (3)? — A: None of them. Option 4, from the user: the client says in the subscribe whether it expects an event topic or a projection type, and the member sets up that kind of subscription whether or not it knows the topic yet. A row subscription to a type that the member hasn't applied reads an empty snapshot, sends `caught-up`, and then streams the type's writes from the projection feed once `topic.created` and its rows apply. Today's code supports this: `ProjectionType` is a plain name, `read_projection_page` on an unknown type returns no rows, and `RowSubscription` filters the feed by name. It also fixes the same silent failure for a type that doesn't exist yet at all. It reverses the projections-api decision that the registry lookup alone picks the kind of subscription.
- Q: Is the kind header required, or optional with the registry lookup as the default? — A: Required on every subscribe, with no exceptions; a subscribe without it gets `malformed`. That includes whole-group subscriptions (no `es-meta-topic`), which must say `events`; one that says `projections` is `malformed`, since there is no single projection type to send. Values are `events | projections` (the user rejected `rows` as too SQL-flavoured). No migration: this is still an MVP, and no client exists outside this repo.
- Q: What happens when the stated kind doesn't match the topic? — A: A new `wrong-kind` error code covers all three cases. (1) The member already knows the topic is the other kind: refuse at subscribe. (2) A `projections` subscription later sees its name created as an ordinary event topic: end it with `wrong-kind`. (3) An `events` subscription later sees its name created as a projection type: end it with `wrong-kind`. The user noted that the cost of (2) and (3) is that every topic creation has to reach each open subscription, either by a scan of the active subscriptions or by telling all of them to re-validate.
- Q: How does a subscription learn about a topic creation, so that it can end with `wrong-kind`? — A: Notification flows down three levels. The member broadcasts each registry write on its projection feed to all of its connections (a connection is one client's websocket, ADR 0012). Each connection holds one feed receiver per group that it has subscriptions in, and passes each `es_topics` upsert to its subscriptions. Each subscription checks for itself whether the new topic's kind contradicts the kind that it asked for. A checkpoint install (`ProjectionWrite::Replaced`) or a receiver that falls behind the feed (`Lagged`) may have hidden upserts, so on either one the connection tells every topic subscription to re-validate by looking its name up in the registry again. A per-subscription feed receiver was rejected: every `events` subscription would wake for every projection write in the group. A member-wide index of subscriptions by topic was rejected: it is shared mutable state that every subscribe and unsubscribe would have to update.
