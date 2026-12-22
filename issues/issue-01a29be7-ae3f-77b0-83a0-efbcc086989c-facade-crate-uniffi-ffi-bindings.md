# Facade crate with UniFFI and FFI bindings

## Context

Split from `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
during its 2026-12-21 grill. Per
`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`, the engine is
bound rather than ported.

Add a dedicated facade crate for the FFI boundary. It uses UniFFI for
Swift and Kotlin, and plain FFI for Go, C# and desktop. The facade
provides concrete error enums, owned plain types and coarse-grained calls.

`event-sorcerer-sdk` must not be the FFI boundary, because its public API
is FFI-hostile: it exposes `pub raft`, returns `anyhow::Result` and
`RaftMetrics`, and takes `url::Url` and `&Path`.

Open decision: `Send`/`Sync` on the facade's async signatures. Native
hosts want `Send + Sync`; browser WASM futures are usually `!Send`. This
must be decided before either binding adapter exists, because it is
expensive to reverse.

Constraint on the durable apprentice work: the apprentice and journal
crates should stay free of types that would block this facade.

## Blocked by

- `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`

## Relevant files

- `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`
- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-sdk/src/node.rs`
