# Durable apprentice tier for client-sdk

## Context

The ephemeral apprentice is resolved
(`issues/resolved/resolved-01a244b0-7971-...-ephemeral-apprentice-tier.md`);
it lives in `event-sorcerer-client-sdk/src/apprentice.rs`.

The durable tier is the same `Apprentice`, constructed with a storage
implementation. Ephemeral storage is in memory: the apprentice group id and
the upstream consumer id change on every restart. Persistent storage keeps
the group id, the unanswered published events and the position counter, so
offline writes and positions survive a restart. It also keeps each
subscription's consumer id, scope and options, which the apprentice exposes
as `restored_subscriptions()`. The apprentice does not subscribe again by
itself: the caller subscribes again, and must reuse the consumer ids,
because the journal keeps every subscription row it was given.

The engine is bound, never ported
(`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`). The
durable backend must load separately from `event-sorcerer-client-sdk`, so
that thin-tier consumers don't pay for turso.

## Scope of this issue (native, host-only)

1. In `event-sorcerer-client-sdk`, add a journal trait under the `apprentice`
   feature. `Connection::apprentice` keeps its current behavior with no
   journal. A second constructor takes a journal. `MemoryJournal` keeps a
   journal's state in memory, for tests and for restarts within one process.
2. Add a new crate, separate from the client-sdk, that depends on the
   client-sdk and on turso (the pinned `turso_core` fork). It provides the
   turso-backed journal on a caller-supplied storage root.
3. Restart-survival tests on the host: unanswered published events survive
   a restart and are resent; `next_counter` continues so positions don't
   collide; the group id is stable; `target_bound` is restored.

Design (see the Grill Log): the `Window` stays in memory as the working set.
The journal is a narrow trait: `load()` at construction, then appends for
the durable facts. `send_events` returns `Ok` only after its journal write
is durable, and `subscribe` (async) returns only after the subscription is
recorded. Removals on ack are written asynchronously from a writer task that
keeps a failed record and tries it again before later records and on
`flush_journal`, which reports a record that still cannot be written. A crash
can cause a resend of an already-acked event (at-least-once delivery).

## Out of scope (follow-up issues)

- Facade crate with UniFFI and FFI bindings, including the `Send`/`Sync`
  decision for async signatures.
- WASM/OPFS browser build, including OPFS VFS and durability semantics
  without `fsync`.
- `turso_core` cross-compile to `aarch64-apple-ios` and the Android ABIs.
- Multi-voter or disaster-recovery topology, deferred to
  `issue-01a29bca-6078-711b-8466-78bfa4586dc5-learner-catch-up-from-empty-state.md`.
- Server-side de-duplication of a resent bundle by `(group, bundle)`, if it
  does not exist.
- Removing subscription rows from the journal, which needs an unsubscribe
  record, in
  `issue-01a29c00-d527-7584-ab4c-3df8f97685ac-subscription-row-removal-via-unsubscribe-record.md`.

## Relevant files

- `event-sorcerer-client-sdk/src/apprentice.rs`
- `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`
- `vision.md#raft-of-one-is-a-local-log`,
  `vision.md#mobile-process-lifecycle`

## Grill Log

### 2026-12-21

- Q: Is the local group always single-voter? — A: No. The local group may
  or may not be single-voter; one application is running a remote replica
  for disaster recovery. Single-voter is the default, not an invariant, so
  the durable tier cannot assume "no RAFT protocol". (Open follow-up: is
  the DR replica a voter in the local group, or only a `remote=` target?)
- Q: Is DR in scope? — A: Out of scope for now, to be revisited once
  `issue-01a29bca-6078-711b-8466-78bfa4586dc5-learner-catch-up-from-empty-state.md`
  confirms that an empty learner catches up.
- Q: How does a persistent store fit the synchronous, mutex-guarded
  `Window` (mutations happen in `Drop` impls and `Stream::poll_next`)? —
  A: The `Window` stays in memory as the working set. The storage trait is a
  narrow journal: `load()` at construction, then appends for the durable
  facts (group id, `next_counter`, unanswered published events with bundle
  and counter, consumer id plus subscription scope and options,
  `target_bound`). `in_flight` resets to false on load. Cursors, eviction
  lag counts, wakers and received-but-unread events stay in memory
  (received events are redelivered, since the consumer position is
  server-side). `send_events` returns `Ok` only after its journal write is
  durable. Removals on ack are written asynchronously through a writer
  task, so a crash can cause a resend of an event already acked upstream;
  at-least-once delivery is accepted. (Unchecked: whether the server
  de-duplicates a resent bundle by `(group, bundle)`.)
- Q: Does the durable tier need its own `remote=` support? — A: No.
  `remote=` is already provided by the apprentice's upstream `Connection`
  and `drain`.
