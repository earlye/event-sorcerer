# Bypassed projection writes go through the leader, which pushes them to followers

A projection type with `consensus: bypass` (ADR 0010 decision 1) skips
the RAFT log, but it does not skip the leader. A bypassed write must
be sent to the leader; a follower refuses it with the same 503 "not
the leader" that it gives a consensus write. The leader writes the row
through the `es-source-index` ordering guard, then pushes the row to
each follower over a peer route outside the log, on a best-effort
basis. A follower that misses a push gets the row back at its next
checkpoint install, because a checkpoint carries every row in the
leader's projection tables. A follower installs a checkpoint only when
the leader has already discarded log entries that the follower still
needs, so until then it lacks the row. An install also removes rows
that were pushed to the follower after the leader built that
checkpoint, and the follower lacks those rows until its next install.
Rows that the old leader had not yet pushed can be lost when the
leader changes.

Settled while grilling
`issues/resolved/resolved-01a23f8a-5342-75fd-b32a-e6f15b063a29-per-type-consensus-bypass.md`
(2026-12-05).

## Considered Options

- **Any member accepts the write and pushes it to its peers.** This
  gives lower latency and has no leader bottleneck. It was rejected
  because many concurrent writers need the ordering guard inside one
  SQL statement, which the code does not have (the guard reads the
  stored index in Rust and then writes). Also, a checkpoint install
  drops every local projection table, so it would wipe any row that
  the leader never received, and members could disagree for a long
  time.
- **Each member keeps only what it receives, with no replication.**
  Projectors would post to every member themselves. This was rejected
  because the checkpoint install wipes those rows on any member that
  is not the leader.

## Consequences

- A single writer means that the existing guard stays correct and that
  MVCC is not needed for bypass to work.
- A bypass write saves the consensus round trip and the log fsync. It
  does not save the hop to the leader.
- Bypassed rows are durable only on members that received them, and
  are lost on a leader change if the push had not reached the new
  leader.
- A follower that installs a checkpoint loses the rows that were
  pushed to it after the leader built that checkpoint, until its next
  install.
- The push is the `bypassed` peer route. Its body is framed as
  `docs/adr/0015-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`
  describes: a digest of the stored rows without their bodies, then
  one part per row holding its body. A follower stores the push in one
  transaction, or not at all when a row's type has no table there yet.
