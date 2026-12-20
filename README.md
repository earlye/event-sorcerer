# Event Sorcerer

Event Sorcerer is a service for windowed event sourcing. Clients publish
events over HTTP, subscribe to them over HTTP or WebSocket, let external
projectors (processes that compute derived state from events) write that state
back in, and read it as REST projections or keep it live locally through a
subscription. A GraphQL-subset query language exists in
`event-sorcerer-query-graphql`, but it is not yet wired into the endpoints. Instances form
RAFT groups (using [openraft](https://github.com/databendlabs/openraft)) for
replication and availability, and storage is built on a fork of
[Turso](https://github.com/tursodatabase/turso).

"Windowed" means that events are the system of record only for a bounded,
per-event-type retention window. Projections are expected to stay caught up
with that window, and the design does not assume that replay from the
beginning of time is possible.

The goal is to replace the separate log/broker, database, and dashboard that
an event-sourced system usually needs with one deployable service, and to
scale from a single instance on a laptop up to a multi-region deployment.
[vision.md](vision.md) describes that goal. Much of it is not built yet.

## Status

This project is early and pre-release. Interfaces, wire formats, and storage
layouts can change without notice. No version has been published and the
crates are marked `publish = false`. There is no production deployment of this
code, so there are no migration or compatibility guarantees. Do not rely on it
for data that you cannot lose.

## Workspace layout

| Crate | Purpose |
| --- | --- |
| `event-sorcerer-wire` | Wire codec: bundle format, MIME documents, validation, system event kinds. Does not depend on the engine. |
| `event-sorcerer-sdk` | The embeddable engine: RAFT-replicated event store, TTL eviction, projections, and routes. |
| `event-sorcerer-sdk-metrics` | Opt-in metrics emission and health projector for groups. |
| `api` | Reference server binary that hosts an instance over HTTP and WebSocket. |
| `event-sorcerer-client-sdk` | Thin WebSocket client for a remote instance, with an optional in-memory apprentice tier (an instance embedded in the client application that keeps a local log of events). |
| `event-sorcerer-query-graphql` | Reference query language: a GraphQL subset that filters and selects fields from JSON entries. |
| `es-admin-sdk` | Admin UI as a mountable axum router, built on the client SDK. |
| `es-admin-service` | Standalone binary that hosts the admin UI. |
| `turso-conformance` | Tests that pin the Turso behaviours this project depends on. Not a workspace member; see [ADR 0003](docs/adr/0003-turso-conformance-crate.md). |

Other directories: `docs/adr/` holds architecture decision records,
`jepsen/` holds a Jepsen safety test, `dev-cluster/` and `dev-single/` hold
local development setups, and `issues/` holds the markdown issue tracker.

## Prerequisites

- Rust 1.90 or later. The `roaring` crate, which `turso_core` depends on,
  requires rustc 1.90, so older toolchains fail to build both the workspace
  and `turso-conformance/`. `rust-toolchain.toml` selects the stable
  toolchain in this repo, whatever your default is, so if the build reports
  an older rustc, run `rustup update stable`. CI builds with the latest
  stable toolchain.
- [`just`](https://github.com/casey/just) for the recipes in `justfile`.
- `tmprocs`, only for `just run` and `just run-single`, which start the local
  cluster and the single instance from `dev-cluster/` and `dev-single/`.

Some dependencies are git dependencies on repositories that are separate from
this one: a fork of Turso (`earlye-forks/turso`) and the
[`eaux`](https://github.com/earlye/eaux) libraries. Cargo fetches them during
the build, so you need network access to GitHub for the first build.

## Building and testing

- `just test` runs `cargo test --workspace`.
- `just conformance` runs the Turso conformance suite in `turso-conformance/`,
  which is not a workspace member. See
  [ADR 0003](docs/adr/0003-turso-conformance-crate.md).

[CONTRIBUTING.md](CONTRIBUTING.md) lists the other recipes.

## Documentation

- [vision.md](vision.md): what the project is for and the design direction.
- [CONTEXT.md](CONTEXT.md): the project vocabulary. Use these terms in code,
  docs, and issues.
- [docs/adr](docs/adr): architecture decision records.
- [standards.md](standards.md): implementation-level conventions.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to contribute.
- [SECURITY.md](SECURITY.md): how to report a vulnerability.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution that you intentionally
submit for inclusion in this project, as defined in the Apache-2.0 license,
is dual licensed as above, without any additional terms or conditions.
