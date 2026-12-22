# Verify turso_core cross-compiles to iOS and Android

## Context

Split from `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
during its 2026-12-21 grill. See
`docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`, which lists
this as unverified.

Verify that `turso_core` cross-compiles cleanly to `aarch64-apple-ios`
and the Android ABIs. No targets or CI recipes exist today:
`rust-toolchain.toml` lists no extra targets, and
`.github/workflows/ci.yml` has no matrix. The fork is
`github.com/earlye-forks/turso.git`.

See `vision.md#mobile-process-lifecycle` and
`vision.md#wasmtime-jit-forbidden-on-ios`.

## Blocked by

- `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`

## Relevant files

- `rust-toolchain.toml`
- `.github/workflows/ci.yml`
- `vision.md`
- `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`
