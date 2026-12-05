# Plugin verdicts on topic auto-create

## Context

Split out of
`issues/resolved/resolved-01a214ba-9d95-7796-8c83-4f90a17e2679-topic-registry-and-ttl-recalculation.md`
by its 2026-12-03 grill.

Publishing to an unknown topic creates the topic. When the group has a
topic registry (`es_topics`, table `es_topics_projections`), `apply()`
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

## Status: deferred (2026-12-05)

This work is blocked on two other issues:

- `issues/issue-01a08744-476f-7866-abff-c4e6e8d7f1fc-plugin-lifecycle.md`.
  A binding verdict must run in `apply()`, and anything in `apply()`
  must give the same answer on every member. A hook that each node
  registers locally (like `EventSorcererNode::with_validator`) breaks
  that rule, because members with different hooks fork their state.
  The hook is safe only with a replicated plugin set that stays frozen
  for each entry's apply.
- `issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`.
  An RBAC verdict needs the actor, and no submission carries one today.
  For a Gate 2 verdict, the actor must travel inside the logged bytes.
  That conflicts with ADR 0009 and the authz issue, which put authz in
  a layer above the SDK that is not replicated. One of the two issues
  has to settle that conflict first.

## What the 2026-12-05 grill settled

- **Where the verdict runs.** It runs at Gate 2, in the auto-create
  branch of `store_event` (`event-sorcerer-sdk/src/storage/demux.rs`,
  where `auto_create = registry loaded && no registry row && not a
  core topic`). That is the only place that knows reliably whether the
  topic is new. Each part reads the registry live inside the savepoint,
  so a later part already sees a topic that an earlier part of the same
  bundle created. Gate 1 (`BundleValidator`) can only give advice,
  because it runs on the leader before the entry is applied.
- **Part-scoped verdict.** It maps onto the existing
  `Outcome::Rejected(String)` (`event-sorcerer-sdk/src/types.rs`).
  Under `es-atomic: true` the savepoint rolls back, which also removes
  any registry rows that earlier parts auto-created.
- **Submission-scoped verdict.** Gate 2 has no such concept today. The
  closest thing is `reject_all`, which handles bundle-wide failures.
  Adding a submission-scoped verdict is part of this work once it is
  unblocked.
- **Groups without a registry.** The verdict can't apply there. Rows in
  `es_events` are the only record that a topic exists, and TTL eviction
  can empty a topic. So a topic with no events may still exist
  (`CONTEXT.md`, Topic).

## Rejected for now

- **A seam with only a built-in always-allow policy.** It is safe, but
  it adds code that does nothing until plugin-lifecycle defines how
  plugins register, and that work may reshape the hook anyway.
- **A node-registered Gate 2 hook, with a rule that every member must
  register the same one.** It is the fastest way to make the verdict
  useful, but one configuration mistake forks the state machine, and
  Raft can't detect that.

## Open

- How a plugin sees the actor (see the authz conflict above).
- Whether a group without a registry rejects every auto-create when a
  topic policy is present, or ignores the policy.

## Grill Log

### 2026-12-05

- Q: Build now, or wait for plugin-lifecycle and authz? The options were
  (1) defer, (2) a safe seam with only an always-allow policy, or
  (3) a Gate 2 hook that each node registers. — A: (1) Defer. A
  deterministic verdict needs a replicated plugin set, and a useful one
  needs the actor in the logged bytes. Neither exists yet.
