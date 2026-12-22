# Jepsen coverage of the apprentice SDKs

## Context

The ephemeral and durable apprentice tiers in `event-sorcerer-client-sdk` and
`event-sorcerer-client-durable` have no Jepsen coverage. Nothing under
`jepsen/` mentions the apprentice or the client-sdk, and the durable tier's PR
(`earlye/event-sorcerer` PR 10) changes no file under `jepsen/`.

Their current tests are ordinary Rust tests. The durable restart tests
(`event-sorcerer-client-durable/tests/restart.rs`) run against a stub WebSocket
server and simulate a crash by dropping the apprentice and reopening its
journal. Nothing runs an apprentice against a real cluster under injected
faults.

What Jepsen would check:

- Delivery guarantees of the durable tier: an event acknowledged to the caller
  (`send_events` returned `Ok`) is not lost across a client crash and restart,
  and a resend after a crash can duplicate an event already acked upstream
  (at-least-once), but never reorders or loses one.
- Positions: `next_counter` and `es-positions` stay consistent across a
  restart.
- Both tiers against cluster faults: partitions, node kills and clock skew
  between the apprentice and the cluster, including offline writes that are
  drained after a reconnect.
- The ephemeral tier's bounded window: unacked events are never dropped, and a
  full window fails with `PublishError::BufferFull`.

Open: Jepsen needs a client driver for the apprentice. It is not decided
whether the driver is a small Rust binary that Jepsen runs against, or a
different arrangement.

## Blocked by

- The durable apprentice tier PR (`earlye/event-sorcerer` PR 10), and
  `issues/resolved/resolved-01a244b0-7974-76ea-b664-cec31cbfab30-durable-apprentice-tier.md`.
- `issues/issue-01a29be7-ae4c-7769-b0f4-e13b7b5fbb07-dedupe-resent-bundles-by-group-and-bundle.md`
  decides whether the server de-duplicates resent bundles, which changes what
  the duplicate-delivery check should expect.

## Relevant files

- `jepsen/` (the existing harness: `src/event_sorcerer`, `test/event_sorcerer`,
  `docker-compose.yml`, `README.md`)
- `event-sorcerer-client-sdk/src/apprentice.rs`
- `event-sorcerer-client-sdk/src/apprentice/journal.rs`
- `event-sorcerer-client-durable/tests/restart.rs`
