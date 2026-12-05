# A subscribe states whether it wants events or projections

Every `/ws/v1` subscribe carries a required `es-meta-kind` header whose value is
`events` or `projections`. The member sets up that kind of subscription whether
or not it knows the topic yet. It no longer picks the kind by looking the topic
up in the registry. This reverses the projections-api decision that the
registry lookup alone picks the kind of subscription
(`issues/resolved/resolved-019f6761-6de9-7703-bfd2-d46212111129-projections-api.md`).

Settled while grilling
`issues/resolved/resolved-01a24297-fbdb-741c-9afd-34ffb1c04e50-subscribe-before-type-known.md`
(2026-12-04).

## Context

The registry lookup is a local read. A member that has not yet applied a type's
`topic.created { asProjection: true }` answered "ordinary topic". It set up an
event subscription, sent `caught-up`, and then never sent the type's rows, even
after it applied `topic.created`. The client got no sign that anything was
wrong. A subscribe to a type that didn't exist yet failed in the same silent way.

## Decision

- The header is required on every subscribe. A subscribe without it is
  `malformed`. A whole-group subscription (no `es-meta-topic`) that says
  `projections` is `malformed`.
- A `projections` subscription to a type that the member doesn't know reads an
  empty snapshot, sends `current-rows` and then `caught-up` with no rows
  between them, and streams the type's writes as they apply. In a group whose
  first application entry did not declare the topic registry, no projection
  type can ever be created, so such a subscription sends `current-rows`,
  `caught-up`, and then nothing.
- A mismatch between the stated kind and the topic ends the subscription with
  a new error code, `wrong-kind`. That happens at subscribe time when the member
  already knows the topic, and later when the member applies a registry write
  that makes the topic the other kind: a `topic.created`, or a topic
  auto-create when an event is published to a topic that the registry does not
  list.
- The member broadcasts registry writes to its connections, and each connection
  passes them to its subscriptions; each subscription checks its own kind. After
  a checkpoint install, when a connection falls behind the feed, or when a
  registry write on the feed cannot be read, every topic subscription looks its
  topic up in the registry again.

## Rejected alternatives

- **End the event subscription with an error once the member learns the topic
  is a projection type.** Every client would have to resubscribe after a
  spurious `caught-up`, and a subscribe to a type that doesn't exist yet would
  still fail.
- **Upgrade the subscription in place.** One `sub` would carry event documents
  and then row documents, and `since`/`until` would have no meaning after the
  switch.
- **Wait until the member has applied some index.** Only the client that
  created the type knows the index of its `topic.created`, so other clients
  would still hit the gap.
- **Make the header optional, defaulting to the registry lookup.** A client
  that left it out would keep the bug. No client exists outside this repo yet,
  so requiring it costs nothing.
