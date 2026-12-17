# Run the Jepsen test from a CI workflow

## Context

Status: first version implemented in the Jepsen PR (#79); not yet run on
x86_64. The local run that this depended on works (see
`resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`).

Implemented: `.github/workflows/jepsen.yml`, started with `workflow_dispatch`.
Inputs are `time_limit` (default 600 s), `runner_group` (empty means
GitHub-hosted) and `runner_labels` (a JSON array). It runs `just jepsen`, always runs
`just jepsen-down`, uploads `jepsen/store` for 14 days and writes the verdict
to the job summary. Every nonzero exit code (FAIL, UNKNOWN, cluster start,
crash) fails the job. Permissions are `contents: read`. It is not in `ci.yml`
and not a required check.

To do:

- After the PR merges, remove the temporary `push` trigger from
  `jepsen.yml`. It exists only because a `workflow_dispatch` workflow cannot be
  dispatched until its file is on the default branch.
- Confirm that the `runs-on` expression selects a runner group correctly. It
  has only been checked with a YAML parser, not on a self-hosted group.

Still open:

- Scheduled runs: whether this ever becomes a scheduled job.
- Scenario selection inputs, once there is more than one scenario.
- Docker layer caching. The first build compiles the whole Rust workspace
  inside Docker on every run. `docker compose build` does not use the GitHub
  Actions cache by itself, so this needs a bake file or a registry cache.
- Runner requirements: Docker, privileged containers, CPU and RAM. The
  GitHub-hosted size that is enough is not known.
- Whether the fixed 120 minute job timeout is right. Actions expressions cannot compute it from `time_limit`.

The Jepsen issue gets Jepsen running locally with `docker compose`. This
issue adds an on-demand GitHub Actions workflow (`workflow_dispatch`)
where the user selects a runner group. The same test can then run on the
team's own hardware or on GitHub-hosted runners, which lets us try a
broader set of scenarios.

Open questions to settle when this is picked up:

- Runner needs: Docker, privileged containers, and enough CPU and RAM.
- Run time limits.
- How scenario selection is passed as workflow inputs.
- How to store the history and report artifacts.
- Whether this ever becomes a scheduled job.

## Relevant files

- `issues/resolved/resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation.md`
  — the Jepsen issue whose local run this one depends on.

## Status update

The temporary `push` trigger is removed from `jepsen.yml` on branch
`earlye/bbf32da1eb16/jepsen-validate-other-bug-classes`, and dispatch has run on
GitHub-hosted runners. The runner-group check and the other "Still open" items
above are unchanged.
