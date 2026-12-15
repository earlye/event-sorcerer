# Run the Jepsen test from a CI workflow

## Context

Status: not started. Blocked on the Jepsen issue
(`resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`)
producing a working local run.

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
