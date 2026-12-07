# Event Sorcerer

## Prerequisites

- Rust 1.90 or later. The `roaring` crate, which `turso_core` depends on,
  requires rustc 1.90, so older toolchains fail to build both the workspace
  and `turso-conformance/`. `rust-toolchain.toml` selects the stable
  toolchain in this repo, whatever your default is, so if the build reports
  an older rustc, run `rustup update stable`. CI builds with the latest
  stable toolchain.
- [`just`](https://github.com/casey/just) for the recipes in `justfile`.

## Building and testing

- `just test` runs `cargo test --workspace`.
- `just conformance` runs the Turso conformance suite in `turso-conformance/`,
  which is not a workspace member. See
  [ADR 0003](docs/adr/0003-turso-conformance-crate.md).
