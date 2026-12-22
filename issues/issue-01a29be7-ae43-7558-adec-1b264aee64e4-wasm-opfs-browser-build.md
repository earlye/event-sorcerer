# WASM/OPFS browser build

## Context

Split from `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
during its 2026-12-21 grill. See
`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`.

Ship one WASM build, running in a Web Worker, over OPFS
`createSyncAccessHandle`. It is worker-only, and the JS adapter is
`postMessage`-shaped. The durable backend loads separately from the thin
client.

To verify:

- `turso_core`'s VFS over OPFS sync access handles, including the
  COOP/COEP headers that requires.
- Browser durability semantics without POSIX `fsync`.

From a code survey, `event-sorcerer-client-sdk` does not build for wasm32
today:

- `connection.rs` uses `tokio::net::TcpStream` and `native-tls`.
- `now_ms` in `apprentice.rs` uses `SystemTime`, which panics on
  `wasm32-unknown-unknown`.

So a transport trait and `?Send` futures are needed.

## Blocked by

- `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`

## Relevant files

- `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`
- `event-sorcerer-client-sdk/src/connection.rs`
- `event-sorcerer-client-sdk/src/apprentice.rs`
