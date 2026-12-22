# Durable apprentice tier for client-sdk

## Context

Split out of `client-sdk-crate` on 2026-12-04. That issue builds only
the thin wire client. The ephemeral apprentice is
`issue-01a244b0-7971-...-ephemeral-apprentice-tier.md`.

A durable apprentice is the ephemeral apprentice with a persisted log
and a persisted group id, so its offline writes and its positions
survive a restart. It is `event-sorcerer-sdk` running as a single-voter
group, plus a `remote=` replicator built on `client-sdk`. A
single-voter group needs no RAFT protocol: it reduces to an ordered
local log with a permanent leader.

The engine is bound, never ported
(`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`). The
settled design, from the "Engine strategy" section of the
`client-sdk-crate` issue (`issue-019f6761-b0c8-...-client-sdk-crate.md`; `issues/resolved/resolved-019f6761-b0c8-...` once it closes):

- Native Rust over UniFFI for Swift and Kotlin, FFI for Go, C# and
  desktop, and one WASM build for the browser.
- The FFI boundary is a dedicated facade crate, not
  `event-sorcerer-sdk`, whose public API is FFI-hostile (`pub raft`,
  `anyhow::Result`, `RaftMetrics`, `url::Url`, `&Path`). The facade
  uses concrete error enums, owned plain types and coarse calls.
- There is one facade core with two thin binding adapters, UniFFI and
  wasm-bindgen.
- The browser build is WASM in a Web Worker over OPFS
  `createSyncAccessHandle`. It is worker-only, so the JS adapter is
  `postMessage`-shaped.
- The durable backend must load separately, so that thin-tier consumers
  don't pay for the WASM bundle.

## Open questions

- `Send`/`Sync` on the facade's async signatures. Native wants
  `Send + Sync`, but browser WASM futures are usually `!Send`.

## Verify, don't assume

- `turso_core` cross-compiles cleanly to `aarch64-apple-ios` and the
  Android ABIs.
- `turso_core`'s VFS works over OPFS sync access handles, including
  whatever COOP/COEP headers that requires.
- Browser durability semantics under OPFS, where there is no POSIX
  `fsync`.

## Blocked by

- `issue-01a244b0-7971-...-ephemeral-apprentice-tier.md`

## Relevant files

- `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`
- `vision.md#raft-of-one-is-a-local-log`,
  `vision.md#mobile-process-lifecycle`,
  `vision.md#wasmtime-jit-forbidden-on-ios`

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
- Q: Is the durable tier a new trait or the same `Apprentice` with swappable
  storage? — A: Same `Apprentice`, constructed with a storage
  implementation. Ephemeral storage is a memory chunk, and the apprentice
  group id and the consumer id for the upstream group change on every
  restart. Persistent storage keeps the group id and consumer id in the
  client app's config or turso, so they survive a restart.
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
