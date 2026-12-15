# Add large payloads to the Jepsen test

## Context

Status: not started. Blocked on the first Jepsen version (issue `54b3bf0f98a7`, `issue-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`) having a working local run. This issue extends that test and cannot start until the harness runs locally.

Add writes with entries near the `--max-bundle-bytes` limit, entries
above roughly 512 KiB, and entries just over the limit, all while faults
run.

Why it matters: large entries have already caused trouble. See
`resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability`
(resolved) and the open issue
`issue-01a2537f-c071-7154-a52b-0fc70f533da0-append-entries-timeout-ignores-payload-size`,
which says that the append-entries timeout does not scale with payload
size. Large entries under partitions or slow links are where that
timeout is most likely to cause leader churn. The Raft peer RPC is a
binary digest plus raw parts (ADR "Raft peer RPC is a binary digest plus
raw parts"), and the store keeps each bundle as logged (ADR "the store
keeps each bundle as logged and purges shred"), so large bundles should
round-trip byte for byte.

Claims to check:

- An entry over the limit is rejected cleanly and is never partially
  applied.
- An entry within the limit that is acknowledged is never lost and reads
  back identical.
- Large writes under faults do not cause unbounded leader churn or stall
  the cluster after faults heal.
- Mixed small and large writes keep a single consistent order.

Open question: whether this test is expected to fail until
`append-entries-timeout-ignores-payload-size` is fixed. If so, record it
as a known failure that links to that issue.
