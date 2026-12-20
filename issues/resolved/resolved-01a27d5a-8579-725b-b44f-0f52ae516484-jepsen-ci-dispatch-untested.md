# Verify workflow_dispatch and runner_group for the Jepsen workflow, and remove the temporary push trigger

## Context

The Jepsen workflow (`.github/workflows/jepsen.yml`) has only been exercised
through its temporary push trigger on the PR branch, on GitHub-hosted
`ubuntu-latest` (x86_64) runners.

Never run:

- Dispatch with `gh workflow run`. This needs the file on main.
- The `runner_group` input. It is not known whether `runs-on` accepts an
  object built with `fromJSON`.
- Self-hosted runners. The modprobe step for `ip_tables` and `iptable_filter`
  needs passwordless sudo.

Also:

- Remove the temporary push trigger once the PR is merged.
- The pinned actions produce a Node 20 deprecation warning.

Related to the issue `jepsen-ci-workflow`.

## Relevant files

- `.github/workflows/jepsen.yml` — the workflow.
- `issues/issue-01a27a10-6d3e-7c41-9b25-4f8a1e7d3c90-jepsen-ci-workflow.md` — the related issue.

## Next steps

- After the merge, run `gh workflow run` and confirm that it works.
- Try `runner_group` with a real group.
- Remove the push trigger.
- Update the pinned actions for the Node 20 warning.

## Blocked by

The merge of PR #79 (Jepsen safety validation, 54b3bf0f98a7).

## Status

Partly done on branch `earlye/bbf32da1eb16/jepsen-validate-other-bug-classes`.
The temporary push trigger is removed from `jepsen.yml`, and `workflow_dispatch`
runs of `jepsen.yml` have succeeded from main and from other branches. Still
open: the `runner_group` input with a real group, self-hosted runners, and the
Node 20 warning on the pinned actions.
