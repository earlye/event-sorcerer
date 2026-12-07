# Plugin verdicts on topic auto-create

## Context

Split out of
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
by its 2026-12-03 grill.

Publishing to an unknown topic creates the topic. When the group has a
topic registry (`es.topics`, table `"es.topics_projections"`), `apply()`
writes a registry row for it. The settled design says that the
safeguard is a plugin verdict, not a requirement to declare the topic
first. For example, an RBAC plugin may say "this actor may not create
topics". That verdict is part-scoped when it covers one part's topic,
and submission-scoped when the actor may create no topics at all. A
bundle's parts apply in order, so a part may publish into a topic that
an earlier part of the same bundle created.

Gate 2 has no plugin, topic or authz verdicts yet
(see the outcome list in `event-sorcerer-sdk/src/types.rs`). Gate 1's `BundleValidator` is
leader-local and advisory, and a part-scoped verdict at Gate 1 still
fails the whole submission (`VerdictScope` in `event-sorcerer-sdk/src/bundle/validate.rs`).

## Open

- Where the verdict runs. "Is this topic new?" depends on apply-visible
  state, so a Gate 1 check can only be advisory.
- How a plugin sees the actor, since no authz exists yet
  (`issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`).
- What happens in a group that has no registry. Without a registry,
  nothing records whether a topic is new.
