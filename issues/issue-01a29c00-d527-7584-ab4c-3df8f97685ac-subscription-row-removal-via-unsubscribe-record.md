# Remove subscription rows from the journal with an unsubscribe record

## Context

The durable apprentice's journal keeps a subscription row for good. A caller
that makes a new consumer id on every start adds a row on every start, and
`restored_subscriptions()` returns all of them.

Add a `JournalRecord` variant for unsubscribing, have the apprentice write it
when a subscription ends, and have the journal implementations (`MemoryJournal`
and the turso-backed `TursoJournal`) remove the row. `JournalRecord` is
`#[non_exhaustive]`, so adding the variant does not break other `Journal`
implementations.

## Blocked by

- `issues/resolved/resolved-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`

## Relevant files

- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-client-sdk/src/apprentice/journal.rs`
- `event-sorcerer-client-durable/src/store.rs`
- `event-sorcerer-client-durable/src/lib.rs`
