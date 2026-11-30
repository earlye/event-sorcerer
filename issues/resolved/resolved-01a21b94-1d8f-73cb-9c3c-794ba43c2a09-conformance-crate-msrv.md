# The workspace and turso-conformance need rustc 1.90, but nothing says so

## Context

Found while running `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`
for `resolved-019f80ab-...-events-evict-immediately.md`. On a machine
whose default toolchain is rustc 1.89.0, `just conformance` fails to
build, because `turso-conformance/Cargo.lock` resolves `roaring` to
0.11.5, which requires rustc 1.90. The suite ran with
`cargo +stable`.

The main workspace is affected too. The workspace `Cargo.lock`
resolves `roaring` to 0.11.4, and 0.11.4 also declares
`rust-version = "1.90.0"`. `cargo +1.89.0 test --workspace --no-run`
fails with "roaring@0.11.4 requires rustc 1.90.0", so `just test`
fails on rustc 1.89 as well. The two lockfiles still differ (0.11.4
and 0.11.5), because the excluded crate resolves its dependencies on
its own, and `just check-turso-pin` only compares the `turso_core`
revision. That difference is not the cause of this problem.

CI is not affected: both jobs in `.github/workflows/ci.yml` use
`dtolnay/rust-toolchain@stable`. The repository has no
`rust-toolchain.toml` and no `rust-version` in any `Cargo.toml`, so
nothing tells a local developer which toolchain is expected.

Options:

1. Add a `rust-toolchain.toml` at the root (and in
   `turso-conformance/`, which is excluded from the workspace) that
   names a version of 1.90 or later, so rustup picks it
   automatically.
2. Pinning `roaring` to 0.11.4 in `turso-conformance/Cargo.lock` would
   make the two lockfiles agree, but it would not fix the build,
   because 0.11.4 also requires rustc 1.90.
3. Declare `rust-version` so cargo reports the problem clearly, and
   document it.

## Relevant files

- `turso-conformance/Cargo.lock` — `roaring` 0.11.5.
- `Cargo.lock` — `roaring` 0.11.4, which also requires rustc 1.90.
- `justfile` `conformance`, `check-turso-pin`.
- `.github/workflows/ci.yml` — CI toolchain.
