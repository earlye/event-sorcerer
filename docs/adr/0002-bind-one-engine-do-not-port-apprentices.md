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
  `issue-019f8c19-...-event-bundle-mechanism.md` already plan for this
  surface (`submit(Vec<u8>)` is explicitly slated to be replaced), not
  after Swift bindings are first attempted.
- CI needs a cross-compilation matrix (NDK and Xcode runners, roughly six targets),
  and every app pays per-ABI binary size.
- The workload is storage- and serialization-bound, not compute-bound. JS↔WASM call
  overhead is irrelevant at "publish an event" granularity; the real cost is
  marshalling payload bytes across WASM linear memory, bounded by keeping the API
  coarse — which the constraint above already forces.
- Cross-language SDK generation narrows to thin clients and idiomatic wrappers, and
  explicitly never the engine: an fsync-ordering or crash-consistency bug does not
  reliably surface in acceptance tests.
- Unverified, and to be tested rather than assumed: `turso_core` cross-compiling to
  `aarch64-apple-ios` and the Android ABIs, and its VFS over OPFS sync access
  handles (including whatever COOP/COEP headers that requires).

See `issues/issue-019f6761-b0c8-7cb0-a094-2c4d42777657-client-sdk-crate.md`
("Two tiers", "Engine strategy") for the full design and grill history.
