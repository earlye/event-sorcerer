# Standards

Implementation-level conventions, distinct from `vision.md`'s
architecture/design decisions. This doc is for concrete rules that
apply once code exists — it should stay a short, growing list, not a
second design document.

## API URL shape

`{domain}/{version}/{path}` — e.g. `/events/v1/{group}`,
`/projections/v1/{group}/{type}/{id}` — not `{version}/{domain}/{path}`.
Versioning per-domain, rather than one shared version for the whole
API, keeps each bounded context independently evolvable.

## Rust: background task cancellation

Prefer `tokio::task::AbortHandle` over holding a bare `JoinHandle`
purely to call `.abort()` on it later. `AbortHandle` cancels a task
without needing to hold or await its join result, which matters for
long-lived background loops (RAFT heartbeats, replication loops)
spawned and torn down independently of whatever spawned them.
