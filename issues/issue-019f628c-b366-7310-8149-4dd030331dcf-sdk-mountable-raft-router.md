# embedded-sdk should own its RAFT peer-RPC routes, mountable at a caller-supplied prefix

## Context

`embedded-sdk` should take a server-side HTTP router and a route prefix, and configure that
connection to route inbound RAFT peer RPCs to its internal handlers. This allows a single SDK
instance to handle multiple groups by way of setting up with different prefixes.

Currently, the `api` crate's RAFT peer RPCs (`/raft/append`, `/raft/vote`, `/raft/snapshot` in
`api/src/routes/raft.rs`) are hardcoded axum routes merged into the same router as client-facing
routes (`api/src/routes/mod.rs`), all on one shared HTTP server/port. That's fine for the initial
3-member `tmprocs` bootstrap milestone (no auth implemented yet, only one group), but it diverges
from `vision.md`'s "Library layering" section, which flags "Where does RAFT's own peer wire
protocol live?" as a still-open question and names the expected direction as: RAFT's peer wire
protocol should be an internal detail of `embedded-sdk`, never exposed through `api`'s
port/protocol directly — specifically because peer traffic (mTLS, a different trust boundary per
`vision.md`'s "Authentication and authorization" section) and client traffic are different trust
boundaries, and because one instance can be a voting member of multiple unrelated groups at once
(`vision.md`'s `8245`/multi-raft), which the current hardcoded single set of `/raft/*` routes
doesn't account for.

## Relevant files

- `api/src/routes/raft.rs` — current hardcoded `/raft/append`, `/raft/vote`, `/raft/snapshot`
  routes.
- `api/src/routes/mod.rs` — merges `raft::router()` into the same `Router` as client/admin
  routes, all on one server.
- `vision.md` — "Library layering" section, "Open, not yet resolved" list, "Where does RAFT's
  own peer wire protocol live?" item.
- `vision.md` — `8245` (RAFT group granularity: one instance can be a voting member of several
  unrelated groups at once).

## Next steps

Design `embedded-sdk`'s API so a caller passes in a server-side router plus a route prefix, and
`embedded-sdk` wires up its own internal RAFT peer-RPC handlers under that prefix — one call per
group, so a single instance hosting multiple groups mounts one prefixed sub-router per group
instead of one fixed, single-group `/raft/*` route set.
