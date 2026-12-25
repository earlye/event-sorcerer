# Bind one engine; do not port apprentices per language

A client that wants durability is a raft-of-one group — an "apprentice" that both
embeds a local engine *and* consumes a remote instance, which is the case
`vision.md`'s library layering does not contemplate. That makes a cross-language
SDK potentially a full engine per language rather than a thin wire client. We
instead ship **one Rust engine, bound**: UniFFI for Swift/Kotlin, FFI for Go, C#
and desktop, and a WASM build for the browser's durable tier only. Just the
idiomatic wrapper is per-language, because durability and ordering bugs are silent
and unrecoverable and the durable ordered log should therefore exist exactly once.

Mobile is the case that settles this, and it settles it *toward* FFI rather than
away: `wasmtime` JIT-compiles and iOS forbids third-party JITs, so WASM is the
option that breaks on iOS while native Rust does not. `matrix-rust-sdk` is the
close production analogue — a local durable store plus a sync engine against a
remote, shipped to both mobile platforms from one Rust core via UniFFI.

## Considered Options

- **Port the apprentice per language** (JS, Go, C#, Swift, Kotlin) — rejected:
  multiplies the durability-critical surface by the number of languages, and
  hand-writing a crash-consistent ordered log twice on iOS and Android, the two
  platforms whose lifecycles actively fight it, puts independent implementations
  exactly where bugs hurt most and reproduce least.
- **A native JS apprentice over IndexedDB for the browser** — rejected: trades
  bounded marshalling cost for reimplementing the most correctness-critical
  component over the weaker store, with IndexedDB's transaction-auto-close
  semantics to navigate and worse range-scan performance for these read patterns.
- **Thin clients only, defer the question** — rejected: it also defers the
  FFI-expressible-API constraint below, which is the one part that is cheap now
  and expensive to retrofit.

## Consequences

- **The FFI boundary should be a dedicated facade crate, not
  `event-sorcerer-sdk` itself.** That crate's public API already exists
  and is already FFI-hostile by nature: it exposes `pub raft:
  Raft<TypeConfig>` as a public field, returns `anyhow::Result` and
  `RaftMetrics<NodeId, Node>`, and takes `url::Url` and `&Path`. UniFFI
  can carry none of those, and an engine crate legitimately wants them
  in its Rust-native API — so constraining the engine is the wrong ask.
  Put the FFI surface in a thin facade with concrete error enums and
  owned plain types instead. The cheap moment to shape it is the rework
  `issue-019f6760-...-events-api.md` and
  `resolved-019f8c19-...-event-bundle-mechanism.md` already plan for this
  surface (`submit(Vec<u8>)` is explicitly slated to be replaced), not
  after Swift bindings are first attempted.
- **One facade core, two binding adapters — FFI-expressible and
  WASM-expressible are not the same thing.** The shared subset is large
  (no generics, owned plain types, concrete errors, coarse-grained
  calls) and is what the facade provides, but the plumbing differs:
  UniFFI wants concrete error enums, `Arc` handles and `Send + Sync`
  futures mapping to Swift `async`/Kotlin coroutines, while
  wasm-bindgen wants `Result<T, JsValue>`, JS-owned
  `#[wasm_bindgen]` structs, and futures mapping to Promises via
  `wasm-bindgen-futures`. Two independently designed facades would
  break the one-API-surface property per platform, so the split is one
  facade plus thin per-binding adapters.
- **`Send`/`Sync` on the facade's async signatures must be decided up
  front.** Native hosts want `Send + Sync`; browser WASM futures are
  typically `!Send` (`spawn_local`). Choosing wrong means one target
  fights the bound continuously, and it is expensive to reverse once
  either adapter exists.
- **The WASM build is worker-only, and that is not a deployment
  preference.** It follows from OPFS: `createSyncAccessHandle` is
  worker-only and the engine's storage layer is synchronous, so there
  is no main-thread WASM build to offer and the JS adapter is
  inherently `postMessage`-shaped rather than a direct call interface.
- CI needs a cross-compilation matrix (NDK and Xcode runners, roughly six targets),
  and every app pays per-ABI binary size.
- The workload is storage- and serialization-bound, not compute-bound. JS↔WASM call
  overhead is irrelevant at "publish an event" granularity; the real cost is
  marshalling payload bytes across WASM linear memory, bounded by keeping the API
  coarse — which the constraint above already forces.
- Only thin clients and idiomatic wrappers are written per language, never the
  engine: an fsync-ordering or crash-consistency bug does not reliably surface in
  acceptance tests. (This bullet first spoke of generating them with an LLM. That
  generation was dropped on 2026-12-25.)
- Unverified, and to be tested rather than assumed: `turso_core` cross-compiling to
  `aarch64-apple-ios` and the Android ABIs, and its VFS over OPFS sync access
  handles (including whatever COOP/COEP headers that requires).

See `issues/issue-019f6761-b0c8-7cb0-a094-2c4d42777657-client-sdk-crate.md`
("Two tiers", "Engine strategy") for the full design and grill history.
