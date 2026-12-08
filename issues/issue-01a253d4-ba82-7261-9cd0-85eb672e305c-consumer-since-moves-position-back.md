# Should `es-meta-since` move a consumer's position back?

## Context

Spun out of grilling durable consumers
(`issues/issue-01a246ef-fadc-736f-8d94-3469c5bf8bf4-durable-consumers.md`,
2026-12-07). There, a subscription names its consumer with
`es-meta-consumer`, and `es-meta-since` is an optional override of where
that one subscription starts. A consumer's position is the highest
acked group-log position and only moves forward
(`docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`).

So an override does not reset the stored position. A consumer at 10
that subscribes with `since=5` and acks 6 to 8 leaves its row at 10; if
it disconnects and reconnects without `since`, it resumes after 10, not
after 8. The user is not sold on this and wants it grilled properly.

## Questions to settle

- Should a `since` earlier than the stored position move the position
  back on the server, so that a rewind is remembered?
- If so, how is a move back recorded in the log so that `apply()` stays
  deterministic? An explicit event (for example a `consumer.rewound` on
  a reserved topic) rather than a side effect of subscribing, since a
  subscribe is not logged.
- How does a move back interact with the highest-ack rule: after a
  rewind to 5, does an ack of 6 count, even though 6 < the old 10?
- Does a move back race with acks still in flight from an older
  subscription of the same consumer?

## Relevant files

- `docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`
- `api/src/routes/ws.rs` — subscribe headers and resume.
