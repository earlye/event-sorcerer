# Access control over topic namespaces

## Context

Split out of
`issues/resolved/resolved-01a24422-a0e0-70b4-88a9-d563ff5911bf-system-topic-namespaces.md`.

A topic's namespace is the text before the first dot in its name
(`docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`). Only the
core's `es` namespace is enforced. For every other namespace, which
crate or application owns it is a convention
(`docs/adr/0022-namespace-ownership-is-a-convention.md`). Nothing stops
one crate or application from publishing to another's namespace. For
example, an application can write to `metrics.health`, the projection
that `event-sorcerer-sdk-metrics` maintains.

If enforcement is ever needed, it belongs in access control over
topics, the way Postgres enforces schemas through grants and ACLs. It
does not belong in the name format or in the registry's naming rules.
ADR 0022 lists the alternatives that were rejected (owners recorded in
the registry, UUID namespaces) and why; this issue does not restate
them.

## Status: deferred (2026-12-07)

The user judged that enforcement is not worth building now.

It is also blocked on identity. To decide whether a publish may write
to a namespace, the publish must carry the identity of the caller or
crate that sent it, and no submission carries one today. See
`issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`
for the related authz work.

## Relevant files

- `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md` — the
  namespace is part of the topic's name.
- `docs/adr/0022-namespace-ownership-is-a-convention.md` — ownership is
  a convention, and the rejected alternatives.
- `event-sorcerer-wire/src/topic.rs:214@840631dfed67` — `check_topic_name`,
  which enforces only the `es` namespace.
- `event-sorcerer-sdk/src/storage/demux.rs` — the publish path, where
  Gate 1 runs on the leader and Gate 2 runs in `apply()`. An access
  check would run on this path.
