# Update the turso dependency to the latest earlye-forks/turso

## Context

The user asked for event-sorcerer's turso dependency to be moved to the
latest commit of `earlye-forks/turso`.

`turso_core` is a git dependency with no `rev`, `branch` or `tag`, so
it follows the fork's default branch. The real pin is the lockfile
entry, which is `4b59a37fe7713ef3ef6e8e0852c0ca57083de4e6` in both
`Cargo.lock` and `turso-conformance/Cargo.lock`. On 2026-11-25,
`git ls-remote https://github.com/earlye-forks/turso HEAD` returned
`066f6629034191c8ba86f9653dec96690b21cdab`.

Nobody has looked at what changed between `4b59a37` and `066f662`.
Per `standards.md` ("Patching forked dependencies"), the fork is
maintained by nqaf's mirror-then-reapply, so the fork's HEAD may
include a fresh upstream mirror along with any re-applied patches.
That reconstruction is agent-mediated and lossy, which is the reason
`turso-conformance` exists (ADR 0003).

## What the bump has to cover

- Run `cargo update -p turso_core` (and the other turso crates that
  resolve from the same git source) in both the workspace and
  `turso-conformance`. That crate is excluded from the workspace and
  has its own lockfile, and the two should pin the same rev.
- Run the full test suite and `just conformance`. Every claim in
  `turso-conformance/tests/` must stay green at the new rev. If a
  claim goes red, that's a finding to report, not something to
  paper over.
- Update the text that names `4b59a37` as the verified rev, if the
  claims still hold:
  - `standards.md#verified-turso-revision`
  - `docs/adr/0003-turso-conformance-crate.md#verified-turso-revision`
  - the "Green / Settled / Measured as of `4b59a37f`" notes in
    `turso-conformance/tests/claim_savepoint_rollback_to.rs` and
    `turso-conformance/tests/claim_bounded_eviction_chunk.rs`

## Relevant files

- `event-sorcerer-sdk/Cargo.toml:14@840631dfed67`: the unpinned `turso_core` git
  dependency.
- `turso-conformance/Cargo.toml:32@840631dfed67`: the same dependency for the
  conformance crate.
- `Cargo.lock`, `turso-conformance/Cargo.lock`: where `4b59a37` is
  actually pinned.

## Related

- `issues/issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  expects a pin bump once nqaf lands the orphan-WAL policy in the fork
  (`earlye/nqaf` `issue-01a0e610-...-turso-discard-orphan-wal.md`).
  Nobody has checked whether `066f662` already contains that change.
  If it does, record that in single-turso-db-per-group. If not, this
  bump is unrelated to it, and single-turso will need another bump
  later.
- `issues/issue-01a06d04-f91c-7313-a77c-84239746b746-run-turso-conformance-in-ci.md`:
  with CI running the conformance suite, a bump like this would be
  checked automatically.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
