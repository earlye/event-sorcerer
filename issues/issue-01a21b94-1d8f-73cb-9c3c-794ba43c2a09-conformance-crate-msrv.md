# turso-conformance needs a newer rustc than the workspace

## Context

Found while running `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`
for `issue-019f80ab-...-events-evict-immediately.md`. On a machine
whose default toolchain is rustc 1.89.0, `just conformance` fails to
build, because `turso-conformance/Cargo.lock` resolves `roaring` to
0.11.5, which requires rustc 1.90. The suite ran with
`cargo +stable`.

The workspace `Cargo.lock` resolves `roaring` to 0.11.4, so the main
build is not affected. The two lockfiles differ because the excluded
crate resolves its dependencies on its own. `just check-turso-pin`
only compares the `turso_core` revision.

CI is not affected: both jobs in `.github/workflows/ci.yml` use
`dtolnay/rust-toolchain@stable`. The repository has no
`rust-toolchain.toml` and no `rust-version` in any `Cargo.toml`, so
nothing tells a local developer which toolchain is expected.

Options:

1. Add a `rust-toolchain.toml` (at the root or in `turso-conformance/`)
   that names a version of 1.90 or later, so rustup picks it
   automatically.
2. Pin `roaring` to 0.11.4 in `turso-conformance/Cargo.lock` to match
   the workspace.
3. Declare `rust-version` so cargo reports the problem clearly, and
   document it.

## Relevant files

- `turso-conformance/Cargo.lock` — `roaring` 0.11.5.
- `Cargo.lock` — `roaring` 0.11.4.
- `justfile` `conformance`, `check-turso-pin`.
- `.github/workflows/ci.yml` — CI toolchain.
