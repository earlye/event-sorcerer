# Unverified turso claims live in a deliberately-red excluded crate

This project repeatedly depends on behaviour of a vendored, BETA-labelled
storage engine that it has not itself confirmed — `BEGIN CONCURRENT`'s conflict
granularity, `FOREIGN KEY ... ON DELETE CASCADE`, the `synchronous` pragma modes
and `wal_autocheckpoint`/`journal_size_limit` gaps already flagged in
`standards.md`. Those claims are now pinned by executable tests in a
`turso-conformance` crate that is a workspace `exclude` rather than a member, so
the root `cargo test` never builds it, and that is **expected to be red** until
each claim actually holds. The red set is the NQAF backlog, in runnable form.

## Considered Options

- **A green characterization test in `event-sorcerer-sdk/tests/`** — asserts
  whichever behaviour is observed today, encoded as a named value, and fails
  loudly if the engine changes in either direction. Rejected: a green test
  proves only that behaviour is unchanged, not that it is *acceptable*, so an
  unmet dependency looks identical to a satisfied one unless a reader opens the
  file and interprets the pinned value. The project's most important open risks
  would be invisible in CI output.
- **A red test inside the workspace** — honest, and impossible to overlook.
  Rejected: it blocks every unrelated change behind an engine gap that may take
  an upstream release cycle to close, and a permanently-red default gate trains
  everyone to ignore it, which costs the honesty it was bought for.
- **A separate excluded crate, deliberately red** — chosen. Red states the gap
  plainly, exclusion keeps it off the critical path, and the crate accumulates
  one test per claim instead of scattering them.

## Consequences

- Verification is unblocked from implementation. These claims are properties of
  the dependency, not of event-sorcerer, so nothing needs to exist in the
  product before they can be tested — which retires the
  "verify once there's code to test" deferral in
  `resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`.
- An excluded crate resolves its own `Cargo.lock`, and the workspace pins turso
  by bare `git =` URL with no `rev`, so the conformance crate can silently drift
  onto a different commit than the product uses. A **smoke** tier guards this:
  the engine opens, and the turso revision in `turso-conformance/Cargo.lock`
  equals the one in the workspace `Cargo.lock`. Smoke must always be green.
- "Red" therefore has to be read in two tiers. Smoke green with claims red is a
  healthy known issue; smoke red, or zero tests reported at all (a compile
  failure), is rot in the suite itself, and no claim result means anything until
  it is fixed. Without this split, suite rot is indistinguishable from an unmet
  claim.
- Because it is excluded, nothing runs it automatically. It needs a deliberate,
  non-blocking invocation — a `just` recipe and/or a CI job reporting
  informationally — or it decays into a crate nobody executes, which is strictly
  worse than the green characterization test this ADR rejected. The `just
  conformance` recipe exists; the CI half is tracked as
  `issues/issue-01a06d04-...-run-turso-conformance-in-ci.md` and is **not done**,
  so today this consequence is live rather than mitigated.
  *Update 2026-11-25:* the CI half is now done. The `conformance` job in
  `.github/workflows/ci.yml` runs on every pull request and push to `main`, and
  is not a required check. It keeps the two tiers apart: smoke red, or zero
  smoke tests run, turns the check red; a red claim leaves the check green and
  is reported as a warning annotation and a line in the job summary that names
  the claim. The blocking `test` job also runs `just check-turso-pin`, which
  compares the two lockfiles' turso revisions without compiling.

<a name="failing-test-is-the-nqaf-ask"></a>
- A failing conformance test is the strongest form of the NQAF ask that
  `standards.md` prescribes: the patch prompt ships with its own reproducer,
  and the same test becomes the acceptance check when the patch lands.

<a name="every-claim-needs-a-control"></a>
- Every claim needs a **control** that must fail — for the MVCC claim, two
  transactions writing the same row, which must conflict. Without one, a green
  claim is unfalsifiable: it could equally mean the probe never overlapped and
  the behaviour was never exercised. This is not optional rigour; it is what
  distinguishes a conformance test from a test that always passes.
- The crate needs an empty `[workspace]` table of its own, not just the root
  manifest's `exclude`. Cargo walks *up* from the crate directory looking for a
  workspace, and a git worktree under `.claude/worktrees/` sits inside the main
  checkout, so cargo finds that repo's manifest and errors with "current package
  believes it's in a workspace when it's not." One consequence: the crate also
  gets its own `target/`, which is gitignored.

## Status

<a name="verified-turso-revision"></a>
Written and green as of 2026-09-03. Both initial claims (MVCC conflict
granularity, `ON DELETE CASCADE`) passed against turso `4b59a37` (see
`issues/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`). As of
2026-11-25 all four claims (MVCC conflict granularity, `ON DELETE CASCADE`,
savepoint `ROLLBACK TO`, bounded eviction chunk) pass against turso `ff6103c3`,
so the suite holds no open NQAF asks. As of 2026-11-27 a fifth claim,
`claim_recursive_cte_chain_delete` (a `WITH RECURSIVE` walk driving a bounded,
ordered `DELETE`), also passes at `ff6103c3` under both WAL and MVCC. turso's own
`COMPAT.md` still lists `WITH RECURSIVE` as unsupported; that row is out of date
for this revision.
That does not retire this ADR: the crate exists to catch the property
*disappearing*, which NQAF's lossy mirror-then-reapply makes a live risk, and to
be the home for the next unverified claim.
