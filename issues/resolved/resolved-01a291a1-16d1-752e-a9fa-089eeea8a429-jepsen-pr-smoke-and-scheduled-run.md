---
description: jepsen on PRs is a 180 s smoke run, and a scheduled 30 minute run skips itself when nothing changed
---

# Jepsen on PRs: shorter default, and a scheduled long run

## Problem

`jepsen/src/event_sorcerer/jepsen/checker.clj`, function `check-progress`,
requires a write acknowledgement within `progress-window-ns` (60 s) after
each heal. It assesses a heal only if the whole window fits before the last
write. With `--time-limit 60` no heal can be assessed, so the progress check
returns `:unknown` and the job exits 2. A real run behaved this way: about 7
minutes, mostly the Docker build, and the result says nothing about
progress. The safety checks in that run were fine.

So a pull request needs only about 180 s of load to confirm behaviour. The
current 600 s default for pull requests costs time and gains nothing over
that.

## Plan

1. In `.github/workflows/jepsen.yml`, resolve `TIME_LIMIT` as the explicit
   input if given, else 1800 for a scheduled run, else 180 for a pull
   request. The `workflow_dispatch` input default stays 600.
2. A `TIME_LIMIT` below 90 is a warning, not a failure: a `::warning::`
   annotation and a job summary line say that the progress check needs 60 s
   after a heal plus margin, so the verdict will probably be `:unknown` and
   the job will fail with exit 2. A non-number still fails. The 60 and the 90
   are defined once, as workflow env, with a comment that ties them to
   `progress-window-ns` in `checker.clj`.
3. Add `schedule:` with `cron: '17 5 */2 * *'`. GitHub cron cannot express an
   exact 48 h period. At a month end the gap is shorter, which only means
   that a window can be covered twice.
4. Add a cheap first job `changes`. On a schedule it asks the GitHub API
   whether the default branch has a commit newer than
   `SCHEDULE_WINDOW_HOURS` (48) plus `SCHEDULE_TOLERANCE_MINUTES` (60) ago,
   and outputs `changed=true|false`. The tolerance absorbs clock skew,
   runner start delay and cron jitter. For every other event it outputs
   `changed=true` without calling the API. The `jepsen` job runs only when
   `changed` is `true`. When it is skipped, the `changes` job summary says so
   and names the window.
5. The timestamp arithmetic lives in `.github/scripts/commits-in-window.sh`,
   which only computes the `since` timestamp. A selftest next to the other
   selftests checks it against a fixed clock. It is wired into the justfile
   and CI the same way as `check-citations-selftest`.
6. The job summary names the trigger that started the run. A scheduled run
   checks out the default branch, which is the default for `schedule`.
7. Update the header comment of the workflow, `jepsen/README.md`, and any
   other doc that states the triggers or the 600 s default.

## Outcome

Implemented in `.github/workflows/jepsen.yml`: `TIME_LIMIT` resolves to the
input, else 1800 on a schedule, else 180 on a pull request. A limit below 90 s
(`PROGRESS_WINDOW_SECONDS` 60 plus `PROGRESS_MARGIN_SECONDS` 30) emits a
warning annotation and a summary line. The `schedule` trigger is
`cron: '17 5 */2 * *'`, and the `changes` job skips the Jepsen job when the
default branch has no commit within `SCHEDULE_WINDOW_HOURS` (48) plus
`SCHEDULE_TOLERANCE_MINUTES` (60). The date arithmetic is in
`.github/scripts/commits-in-window.sh`, tested by
`just commits-in-window-selftest`, which CI runs in the `citations` job.
`jepsen/README.md` describes the triggers. Not exercised locally: the
workflow itself and the GitHub API call, which only a real run can show.
