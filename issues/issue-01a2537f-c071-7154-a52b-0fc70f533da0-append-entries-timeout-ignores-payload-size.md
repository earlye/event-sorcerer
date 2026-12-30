# The append-entries timeout does not grow with the size of the entry

**Deferred until:** something runs on a link slow enough to hit it. There is
no production deployment today.

## Context

Split out of
`issues/resolved/resolved-01a24dff-7c78-7346-8119-47284d1866f5-large-bundle-replication-stalls.md`.
That issue moved the cluster tests to a multi-threaded runtime, which is
expected to remove a stall seen only in CI. The stall was not reproduced
locally, so CI will show whether the switch worked. The timeout that caused
it is unchanged; this issue tracks it.

## The problem

openraft 0.9.24 gives each append-entries call a timeout equal to
`heartbeat_interval`, which is 100 ms by default for us. It wraps our
network call in that timeout itself
(`openraft@0.9.24:src/replication/mod.rs:435-437`). When the call times out,
openraft resends the same entries straight away, with no backoff. It cannot
send a smaller batch, because `max_payload_entries` counts entries, not
bytes, and a single entry cannot be split.

A timed-out attempt is lost if the follower has not yet handed the request
to openraft's core. The follower's handler collects and decodes the whole
body before it calls `raft.append_entries`
(`event-sorcerer-sdk/src/routes.rs:114-123@840631dfed67`). When the leader gives
up, the follower drops that handler, so the work it did is thrown away.

So an entry that takes longer than `heartbeat_interval` to send and decode
can never replicate. A 3 MiB entry on a 100 Mbit/s link takes about 250 ms,
which is longer than 100 ms. The follower would stay one entry behind for
good, and every later entry would queue behind that one.

The reproduction for the parent issue showed this: with a 150 ms delay
before the follower decodes the body, the leader timed out 174 times in
20 s and the follower never caught up, on both a single-threaded and a
multi-threaded runtime.

Nothing reports a follower that is stuck like this. The health projector
flags a member as lagging only after 1,000 entries
(`event-sorcerer-sdk-metrics/src/health.rs:125@840631dfed67`). openraft does log
each failed send at warn level ("error replication to target=...").

## Possible fixes

- A per-payload timeout in our reqwest network layer
  (`event-sorcerer-sdk/src/network.rs:228-246@840631dfed67`). Because openraft's
  own timeout wraps our call, a longer timeout inside our layer cannot
  extend it on its own. It would need to let the HTTP request keep running
  in a spawned task after openraft drops the call. The follower then still
  hands the entry to its core, and openraft's next resend of that entry
  finds it already there and returns quickly.
- Raise `heartbeat_interval` for groups that carry large entries. This also
  slows leader-failure detection.
- Lower `--max-bundle-bytes` so that no single entry is slow to send.

## Relevant files

- `event-sorcerer-sdk/src/routes.rs:114-123@840631dfed67` — the follower's
  append handler.
- `event-sorcerer-sdk/src/network.rs:228-246@840631dfed67` — the leader's
  request.
- `event-sorcerer-sdk-metrics/src/health.rs:125@840631dfed67` — the lag
  threshold.
- `issues/resolved/resolved-01a22ac8-a7e8-77f5-846f-4ff5e9704d93-raft-timeouts-as-group-configuration.md`
  — related: the raft timeouts, including the heartbeat, come from the
  `raft-timeouts` group configuration key when it is set, and from
  per-member flags otherwise.
