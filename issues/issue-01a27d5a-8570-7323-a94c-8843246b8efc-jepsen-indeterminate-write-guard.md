# Make the Jepsen checker return UNKNOWN when too many writes are indeterminate

## Context

During development of the Jepsen test, a client bug made 442 of 481 writes
crash with a `ConnectException` that had a null message. The checker still
reported PASS. It only checks that acknowledged writes appear, that nodes
agree, and that retries do not duplicate entries. Indeterminate (`:info`)
writes are neither acknowledged nor known to have failed, so none of those
checks apply to them. A run that barely exercised the system can therefore
pass.

Proposed: add a checker, or a configurable threshold on the share of
indeterminate and failed writes with a sensible default, that yields UNKNOWN
when the share is too high. UNKNOWN makes `just jepsen` exit 2, which fails the
CI job. The summary should also report the counts of ok, fail and info
operations.

## Relevant files

- `jepsen/src/event_sorcerer/` — the Jepsen checker and core sources.
- `justfile` — the `jepsen` recipe, which maps the result to an exit code.

## Next steps

- Choose the default threshold and how it is configured.
- Add the checker and the ok/fail/info counts to the summary.
- Confirm that UNKNOWN produces exit code 2 and a failing CI job.

## Blocked by

None.
