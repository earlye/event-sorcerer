# Which crate owns a namespace is a convention, not enforced

A topic's namespace is the text before the dot in its name
(`docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`). Only the
core's `es` namespace is enforced. For every other namespace, which
crate owns it is a convention: a crate claims its namespace by using
its own crate name, so the metrics crate uses `metrics`. Nothing stops
an application or another crate from writing to `metrics.health`, and
that is accepted. If enforcement is ever needed, it belongs in access
control over topics, not in the name format or in the registry's
naming rules.

This clarifies `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`
(decision 7).

Settled while reviewing PR #62 for
`issues/resolved/resolved-01a24422-a0e0-70b4-88a9-d563ff5911bf-system-topic-namespaces.md`
(2026-12-07).

## Context

The goal of namespaces was that system crates, community crates and
user crates each get a namespace of their own, so that their topics do
not collide. ADR 0021 gives each topic a namespace through its name
and rejects a plain prefix convention because "a naming convention
cannot keep them apart". A reader of ADR 0021 could therefore assume
that the namespace of each crate is unique by enforcement.

It is not. The name rule and `check_topic_name` enforce only the
core's namespace: a topic under `es.` is refused unless it is one of
the core's own. Any other namespace is open to anyone who publishes to
it or declares a projection type in it. What ADR 0021 adds over a
prefix convention is a namespace that the name format recognises and
that the core's namespace is protected within; it does not add an
owner for each namespace.

## Decision

1. **Ownership of a non-core namespace is a convention.** A crate
   claims its namespace by using its own crate name. The metrics crate
   uses `metrics`.
2. **Nothing enforces it.** An application or another crate may
   publish to `metrics.health` or declare a projection type in the
   `metrics` namespace. The core accepts this.
3. **Only `es` is enforced**, by the projection-type name rule and by
   `check_topic_name`, as ADR 0021 describes.
4. **Enforcement, if ever needed, belongs in access control.** Postgres
   works the same way: it has schemas as namespaces, but it decides who
   may use a schema through grants, not through the names of schemas
   or tables. Here, a rule about who may write to a namespace would be
   access control over topics, and it would not change the name format
   or the registry's naming rules.

Enforcement was judged not worth its cost now.

## Rejected alternatives

- **The topic registry records which crate owns each namespace, and
  refuses writes and declarations from anyone else.** Rejected. It
  needs a notion of crate identity on the wire, and none exists. It is
  also access control in disguise, and access control should be
  designed as such if it is needed.
- **Namespaces are UUIDs or similar, and each crate declares which
  namespace UUIDs it claims.** Rejected as not worth it. Topic names
  become unreadable, a crate still needs a mechanism to claim its
  UUID, and a UUID takes 36 of the 63 characters that a projection
  type's name, and so its table name, may use.

## Consequences

- **Two crates that pick the same name share a namespace.** Their
  topics can collide, as they could before ADR 0021. A crate should
  pick a distinctive namespace, typically derived from its own name,
  but nothing guarantees that the namespace is unique. A namespace is
  not the crate's name: `event-sorcerer-sdk-metrics` uses `metrics`,
  and a namespace may not contain the hyphens that crate names often
  do.
- **An application can write to a crate's topics.** For example, it can
  publish to `metrics.samples`. A crate that must not trust such events
  has to check them itself until access control over topics exists.
- **Adding enforcement later does not change topic names.** It would
  be added as access control, so existing names and tables stay as
  they are. That work is tracked, deferred, in
  `issues/deferred/deferred-01a25169-45b3-7995-81f4-296242ba38e8-namespace-access-control.md`.
