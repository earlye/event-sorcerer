# De-duplicate resent bundles by (group, bundle)

## Context

Split from `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`
during its 2026-12-21 grill.

The durable apprentice resends unanswered published events after a crash
(at-least-once delivery). That includes events already acked upstream
whose removal was not journaled before the crash.

Unchecked: whether the server de-duplicates a resent bundle by
`(group, bundle)`. Check, and add de-duplication if it is missing.

Starting points (paths only): the bundle codec in
`event-sorcerer-wire/src/lib.rs`, the publish route in
`api/src/routes/events.rs`, and the `es_bundles` row that `apply()` writes
in `event-sorcerer-sdk/src/storage/state_machine.rs`.

## Blocked by

- `issues/issue-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`

## Relevant files

- `event-sorcerer-wire/src/lib.rs`
- `api/src/routes/events.rs`
- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `event-sorcerer-client-sdk/src/apprentice.rs`
