# Prove that Jepsen detects bugs other than lost acknowledged writes

## Context

PR #79 proved one case. A deliberate lost-write bug (every 20th publish was
acknowledged but not proposed) made the Jepsen CI job fail, with the
event-sorcerer checker reporting lost writes on all three topics.

The other checks are unproven:

- Duplicates caused by a retried es-id (idempotency).
- Order divergence between nodes.
- Entries that were never published (unexpected).
- A node that is missing its final read.

Plan: for each class, make one throwaway deliberate-bug commit on a scratch
branch, watch it in CI, then revert or delete it. Do not force-push to shared
branches. Record the results in `jepsen/README.md`.

The push trigger on `jepsen.yml` is limited to the PR branch, so the scratch
branch needs that trigger extended. Alternatively, use `workflow_dispatch`
once the workflow file is on main.

## Relevant files

- `.github/workflows/jepsen.yml` — the workflow and its push trigger.
- `jepsen/src/event_sorcerer/` — the checker and client.
- `jepsen/README.md` — where the results get recorded.

## Next steps

- One scratch-branch bug per class listed above.
- Record which checks caught each bug.

## Blocked by

The merge of PR #79 (Jepsen safety validation, 54b3bf0f98a7), if
`workflow_dispatch` is used.
