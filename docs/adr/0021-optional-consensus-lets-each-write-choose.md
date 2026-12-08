# A `consensus: optional` projection type lets each write choose whether to bypass consensus

A projection type's `consensus` setting now has three values.
`required` and `bypass` stay absolute: every write to such a type takes
the type's path, and no write can override it. The new value,
`optional`, lets each write choose. A projection write to an `optional`
type may carry the request header `es-consensus: bypass` to be a
**Bypassed write**
(`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`),
or `es-consensus: required` to go through consensus. A write with no
header goes through consensus. Like the other two values, `optional`
is fixed by the type's `topic.created` and never changes.

An `optional` type promises readers only what a `bypass` type
promises: members may hold different rows. A consensus write to an
`optional` type still gains what the log gives it, durability and
replay, but it does not make members agree. The reason is the
`es-source-index` ordering guard. Suppose that a bypassed write stores
a row on the leader, and its push never reaches one follower. A later
consensus write to the same entity, with a lower source index, is
skipped by the guard on the leader, but the follower, which lacks the
bypassed row, applies it. The two members then hold different rows
until the follower next installs a checkpoint. We accept this.

Gate 1 has no registry, so it checks the header's value (`bypass` or
`required`) and where it appears: it refuses the header on the outer
message and on a part that is not a projection write. The publish
path, which reads the registry that the leader has applied, refuses
the header on a part whose type is not `optional`, even when the value
matches the type. A bundle whose parts take
different paths, whether the path comes from the type or from the
header, is refused with a 400, atomic or not. A caller that needs both
paths sends two requests.

The request header is never stored. A stored row or tombstone carries
`es-consensus: bypass` exactly when a bypassed write stored it, as
before, so the marker means the same thing on every type.

Authorization is deferred: anyone who can write to an `optional` type
can bypass consensus on any write to it
(`issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`).

Settled while grilling
`issues/issue-01a22ad3-ac53-7697-8146-1227643f6a08-per-write-consensus-bypass-opt-out.md`
(2026-12-07).

## Considered Options

- **Let a single write override a `required` or `bypass` type.** This
  needs no new setting. It was rejected because a type's owner could
  no longer rely on its setting: any writer could weaken a `required`
  type, so its readers would have to treat it as `bypass` anyway.
- **Build convergence machinery** so that a consensus write to an
  `optional` type makes members agree again, for example by having
  the follower ask the leader for the row whenever the guard's
  outcome might differ. This was rejected as too much machinery for
  the benefit: readers of a type that bypasses some writes already
  accept that members may differ.
- **Keep a second source index** that orders consensus writes apart
  from bypassed writes, so that a consensus write is never skipped
  because of a bypassed row. This was rejected because a row would
  then have two orders, and readers would have to know which one
  decides which write wins.
- **Split a non-atomic mixed bundle** into a proposal and a bypassed
  write. This was rejected because one response would then report
  parts that took different paths and that fail in different ways.
  Callers decide at the bundle level instead.

## Consequences

- A type that needs some writes fast and others durable no longer
  has to be split in two.
- Readers of an `optional` type must expect what readers of a
  `bypass` type expect, even when most writes go through consensus.
- A write to a type that a `topic.created` in the same bundle
  declares is judged against the registry before that bundle, so it
  goes through the log, and is refused if it carries `es-consensus`.
- The header that a client sends stays in the log entry's bytes,
  because the leader logs the client's message as sent, but `apply()`
  drops it from the stored row.
