# Repoint sha citations at a new base commit before flattening history

## Context

This repository's history is going to be squashed into a fresh public
repository (`event-sorcerer-flat`, later renamed to `event-sorcerer`).
After that, every old commit sha stops existing.

The `citations` CI job (`.github/scripts/check-citations.sh`, in its
sha-extraction and `git cat-file --batch-check` sections) hard-fails on any
`@sha` that is not a commit in the repository. It has no allowlist and no
warning level. A line-number citation without a resolvable `@sha` is also an
error, so the `@sha` is what licenses the line number.

An analysis of the current tree found 839 `file:line@sha` citations that
would break, using 34 distinct shas:

- `issues/`: 618
- `issues/resolved/`: 213
- `docs/adr/`: 6 (ADRs 0004 to 0007)
- `vision.md`, `CONTEXT.md`: 0
- `standards.md`: 2, which the checker skips, and which are out of scope here

About 618 of the 839 use a single sha. The `turso@sha:path` citations (66)
point into another repository and are skipped by the checker, so they are
untouched.

CI is not available on the private repository for budget reasons, so the
fix has to be correct before the flat repository's first CI run.

## Plan

A commit cannot contain its own sha, so this takes two commits in the new
repository:

1. A script in this repository rewrites each `file:N@oldsha` to
   `file:M@840631dfed67`. The sha is that of the squashed base commit (written as the placeholder `BASE` until that commit existed). `M` is `N` remapped through
   `git diff oldsha HEAD -- file`, so that the line still points at the
   same text in the current file.
2. Commit A in the new repository is the squashed tree, containing the
   placeholder.
3. Commit B replaces the placeholder with the sha of commit A.
4. Push A and B together, so that CI runs on B and sees real shas.

Citations that cannot be remapped (the cited lines changed, or the file was
deleted or renamed) are flagged for a manual decision: drop the line
number, or cite a symbol instead.

Rejected alternatives:

- Rewriting every sha to the flat commit's sha without remapping lines: the
  flat commit holds today's code, not the code as read at the old sha, so
  the pinned line numbers would be wrong while the checker reports success.
- Stripping the shas: loses the evidence that each citation records.
- An allowlist of the 34 legacy shas in the checker: small, but leaves
  citations that nothing can verify.

## Next steps

1. Write the script. Make the first mode a dry run that changes nothing and
   reports counts for unchanged, remapped, and unmappable citations, with
   the list of unmappable ones.
2. Review the unmappable list, and decide each one.
3. Apply the rewrite and re-run `just check-citations` and the selftest
   locally. The selftest builds its own temporary repository, so it works
   in a one-commit repository.
4. Add a note to `standards.md`, "Cross-document citations", if the
   placeholder step or the flatten needs recording there.
5. After the squash, commit B replaces the placeholder with commit A's sha.
   Check that `just check-citations` passes on the pushed head.

## Relevant files

- `.github/scripts/check-citations.sh`: the checker
- `.github/scripts/check-citations-selftest.sh`: its selftest
- `standards.md`: the "Cross-document citations" rules
- `.github/workflows/ci.yml`: the `citations` job, with `fetch-depth: 0`
  that is no longer needed once history is flat

## Outcome

Done. The first commit of this repository holds the squashed tree with the
placeholder, and the second commit replaced it with the sha of the first. Of
the 837 citations, 127 were unchanged, 210 were remapped, and 500 could not
be remapped: for historical files the line number and sha were dropped (with a
note at the end of each edited file), and the 7 in live docs were repointed by
hand. `just check-citations` and its selftest pass on the pushed head, and the
`citations` job is green in CI.
