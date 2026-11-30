# Event Sorcerer

## Prerequisites

- Rust 1.90 or later. The `roaring` crate, which `turso_core` depends on,
  requires rustc 1.90, so older toolchains fail to build both the workspace
  and `turso-conformance/`. Run `rustup update stable`, or use `cargo +stable`
  if your default toolchain is pinned to an older version. CI builds with the
  latest stable toolchain.
- [`just`](https://github.com/casey/just) for the recipes in `justfile`.

## Building and testing

- `just test` runs `cargo test --workspace`.
- `just conformance` runs the Turso conformance suite in `turso-conformance/`,
  which is not a workspace member. See
  [ADR 0003](docs/adr/0003-turso-conformance-crate.md).
