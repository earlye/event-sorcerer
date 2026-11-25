# Run turso-conformance in CI, non-blocking

## Context

Spun out of `resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`,
which built the `turso-conformance` crate and verified both of its
current claims green. The suite works; nothing runs it.

`docs/adr/0003-turso-conformance-crate.md` names this exact gap in its
own consequences: "Because it is excluded, nothing runs it
automatically. It needs a deliberate, non-blocking invocation — a
`just` recipe and/or a CI job reporting informationally — or it decays
into a crate nobody executes, which is strictly worse than the green
characterization test this ADR rejected." The `just conformance`
recipe exists. The CI half does not.

**Why it matters more than a normal missing-CI-job.** The suite's
purpose is to catch a depended-on engine behaviour *disappearing*, and
the mechanism that could remove it is `standards.md`'s NQAF
mirror-then-reapply: it resets the fork to fresh upstream and replays
patch prompts through an agent to reconstruct changes from scratch.
That reconstruction is lossy and agent-mediated. The resulting failure
mode is not a compile error — it is a throughput regression under
concurrent write load, invisible to every other test in the repo. A
suite nobody runs cannot catch it.

**Non-blocking is a requirement, not a preference.** Per ADR 0003, a
red claim must not gate unrelated work; that is the whole reason the
crate is a workspace `exclude` rather than a member. The job should
report informationally.

**Reading the result has two tiers**, per `standards.md`:

- **Smoke green + claims red** — a healthy known issue and an NQAF ask.
- **Smoke red, or zero tests reported at all** — rot in the suite
  itself. No claim result means anything until it is fixed.

A CI job that only reports pass/fail collapses those two into one
signal and loses the distinction, so it needs to surface which tier
failed.

## Relevant files

- `turso-conformance/` — the suite. Its own workspace root (an empty
  `[workspace]` table), so it has its own `Cargo.lock` and `target/`;
  invoked as
  `cargo test --manifest-path turso-conformance/Cargo.toml`.
- `justfile` — the `conformance` recipe, deliberately not part of
  `test`.
- `docs/adr/0003-turso-conformance-crate.md` — why excluded,
  deliberately-red, and why this job must be non-blocking.
- `standards.md` (Unverified engine claims go in `turso-conformance`)
  — the smoke/claims tier convention the job's reporting must respect.
- `issues/resolved/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`
  — where the suite came from and what it currently verifies.

## Grill Log

### 2026-11-25

- Q: Introduce the repo's first CI here, or wait for another change to set it up? — A: Introduce it here, as GitHub Actions under `.github/workflows/`.
- Q: Should the first workflow also run the blocking `cargo test --workspace` gate? — A: Yes, as a separate `test` job; `conformance` is its own non-blocking job. Triggers: `pull_request` and pushes to `main`, no scheduled run (the fork revision is pinned by `Cargo.lock`, so a schedule would re-test the same revision).
- Q: How should the conformance job report the two tiers, and where does the revision-drift check live? — A: Smoke (or zero tests) red turns the check red; claims run with `continue-on-error` and report through an annotation and the job summary, leaving the check green. The drift check also runs in the blocking `test` job as a cheap lockfile comparison (`just check-turso-pin`); the smoke test stays too.
