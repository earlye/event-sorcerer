# Contributing

Event Sorcerer is early and pre-release, so interfaces change often. For
anything larger than a small fix, please open an issue or start a discussion
before writing code, so that the work does not collide with a design decision
that is already recorded.

## Building

For the toolchain, `just`, and network requirements, see the
Prerequisites section of the [README](README.md). `just test` and
`just conformance` are described in its "Building and testing" section. The conformance claim
tests are expected to be red when a pinned Turso behaviour does not hold, and
its `smoke` test must always pass. See
[ADR 0003](docs/adr/0003-turso-conformance-crate.md).

More recipes in the `justfile`:

- `just check-turso-pin` checks that the `turso_core` revision is the same in
  `Cargo.lock` and `turso-conformance/Cargo.lock`.
- `just check-citations` and `just check-citations-selftest` check
  cross-document citations. See "Cross-document citations" in
  [standards.md](standards.md). `check-citations` needs full git history.
- `just bench` runs the projection write benchmark.
- `just jepsen` runs the Jepsen safety test and needs Docker with Compose. See
  [jepsen/README.md](jepsen/README.md).
- `just run` and `just run-single` start a local cluster or a single
  instance using `tmprocs`, which you must install first (see the README
  Prerequisites).

CI (`.github/workflows/ci.yml`) runs `just check-turso-pin` and `just test` as
the blocking gate, plus the citation check and the non-blocking conformance
job.

## Formatting and lints

CI does not run these, but please keep your change clean under both:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets
```

## Vocabulary, decisions, and standards

- [CONTEXT.md](CONTEXT.md) defines the project vocabulary, including terms to
  avoid. Use those terms in code, comments, docs, and issues.
- [docs/adr](docs/adr) records architecture decisions. Read the ones near your
  change. If your change reverses or adds a decision that is hard to undo,
  add an ADR.
- [vision.md](vision.md) describes the intended design.
- [standards.md](standards.md) lists implementation-level conventions, such
  as URL shape, the `es-` header prefix, and how to cite code and documents.

## Issue tracking

Planned work is tracked as markdown files in `issues/`, named
`issue-{uuid7}-{description}.md`, and not only in GitHub issues. Finished
issues are renamed with a `resolved-` prefix and moved to `issues/resolved/`,
and postponed ones use `deferred-` in `issues/deferred/`. When an issue file
cites a line of code, write the citation as `file:line@sha`, which
`just check-citations` enforces.

## Pull requests

- Keep each pull request focused on one change.
- Explain what changed and why, and link the issue or ADR that it relates to.
- Run `just test` before you push, or let CI run it, and fix any failure.
- Add or update tests with behaviour changes.
- Update the documentation that your change affects, including CONTEXT.md
  when you introduce or change a term.

## License

Contributions are licensed as the License section of the
[README](README.md) describes. Unless you explicitly state otherwise, any contribution that
you intentionally submit for inclusion in this project, as defined in the
Apache-2.0 license, is dual licensed as MIT OR Apache-2.0, without any
additional terms or conditions.
