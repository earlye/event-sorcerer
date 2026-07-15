# Rename the `embedded-sdk` crate to `event_sorcerer_sdk`

## Context

What's currently called `embedded-sdk` (crate dir `embedded-sdk/`, Rust path `embedded_sdk::...`)
should actually be named `event_sorcerer_sdk`. Raised mid-grill on
`issue-019f628c-b366-7310-8149-4dd030331dcf-sdk-mountable-raft-router.md`, while discussing that
crate's public API shape — the rename should land before or alongside any router-mounting API
work on that crate, since every reference to it will need updating either way.

## Relevant files

References to `embedded_sdk`/`embedded-sdk` needing rename:

- `Cargo.toml` — workspace member entry
- `embedded-sdk/Cargo.toml` — crate name/package definition itself
- `api/Cargo.toml` — dependency declaration
- `api/src/lib.rs`, `api/src/main.rs` — crate imports
- `api/src/routes/mod.rs`, `api/src/routes/raft.rs`, `api/src/routes/client.rs`,
  `api/src/routes/admin.rs` — `embedded_sdk::...` type references (e.g. `EventSorcererNode`)
- `api/tests/cluster.rs` — test imports
- `CONTEXT.md`, `vision.md`, `standards.md` — prose references to the crate name
