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
  routes; becomes `event_sorcerer_sdk::raft_router(node)`, moved into the SDK crate.
- `api/src/routes/mod.rs` — merges `raft::router()` into the same `Router` as client/admin
  routes, all on one server; becomes an explicit `.nest(prefix, event_sorcerer_sdk::raft_router(node))`
  call, one per group.
- `embedded-sdk/src/network.rs` — outbound `RaftNetwork`/`RaftNetworkFactory` impl; currently
  hardcodes `http://{addr}/raft/{uri}` in `send_rpc`, needs to use `Node.base_url`
  instead.
- `embedded-sdk/src/types.rs` — `Node = openraft::BasicNode` (bare `addr: String`); becomes a
  custom type holding `base_url: Url`.
- `api/tests/cluster.rs` — existing 3-member + single-member integration test; the acceptance
  bar for this issue, updated in place rather than replaced.
- `vision.md` — "Library layering" section, "Open, not yet resolved" list, "Where does RAFT's
  own peer wire protocol live?" item.
- `vision.md` — `8245` (RAFT group granularity: one instance can be a voting member of several
  unrelated groups at once).
- `vision.md` — "Consistency and replication" section, `rafts=` config shape (`rafts={peer-base-url},
  {peer-base-url},{peer-base-url}` — each entry is already one full URL per peer).
- `issue-019f6390-745b-76b0-9c4b-aecaf814b7fa-rename-embedded-sdk-crate.md` — tracked separately;
  this issue's implementation should land against whichever crate name is current at the time.

## Next steps

This is a refactor correcting the original implementation's blurring of the sdk/api boundary, not
new user-facing behavior. Concretely:

1. In the SDK crate, replace `Node = openraft::BasicNode` with a type holding a single
   `base_url: Url` per peer (full URL, prefix included — not a decomposed `addr`/`prefix` pair,
   not an array/fallback list). Source it from `rafts=` config at join time.
2. Update `network.rs`'s `send_rpc` to dial `Node.base_url` directly instead of hardcoding
   `http://{addr}/raft/{uri}`. No new retry/backoff logic needed — existing `Unreachable`
   classification and openraft's own replication backoff already cover a peer being down or
   misconfigured.
3. Move the RAFT peer-RPC handlers out of `api/src/routes/raft.rs` into the SDK crate, exposed as
   `raft_router(node: Arc<EventSorcererNode>) -> axum::Router` — a standalone router, one call per
   group. The SDK takes no router parameter and has no opinion on prefix, merge vs. separate
   listener, or auth (mTLS/bearer/etc.) — all of that is entirely `api`'s decision to make when it
   composes the result.
4. Update `api/src/routes/mod.rs` to call `raft_router()` per group and `.nest()` it wherever
   `api` chooses (same shared router for now, per the prior milestone's decision — nothing here
   forces a separate port).
5. Update `api/tests/cluster.rs` for the new `Node`/router shapes, and add an assertion that
   mounting at a non-default prefix actually works, so "caller-supplied prefix" is exercised, not
   just assumed. No new test file — the existing convergence/failover assertions stay the
   acceptance bar.

## Grill Log

### 2026-07-14

- Q: Is this issue only about moving route ownership into `embedded-sdk` while staying on `api`'s
  shared router/port, or does it also need to give RAFT peer traffic a genuinely separate trust
  boundary (own port, mTLS)? — A: Neither framing is quite right — `embedded-sdk` (soon
  `event_sorcerer_sdk`, see `issue-019f6390-745b-76b0-9c4b-aecaf814b7fa-rename-embedded-sdk-crate.md`)
  should have no opinion on router/port topology at all. That's entirely `api`'s decision; the SDK
  just needs to hand back a mountable route set that works either way.
- Q: Given that, should the mounting API take the caller's router as a parameter
  (`mount_raft_routes(router, prefix, node) -> Router`), or return a standalone router for the
  caller to nest itself? — A: Return a standalone router —
  `event_sorcerer_sdk::raft_router(node: Arc<EventSorcererNode>) -> axum::Router` — one call per
  group. The caller does its own `.nest(prefix, ...)` (or `.merge()`, or serves it on a dedicated
  listener) with zero involvement from the SDK.
- Q: The outbound RAFT network client (`embedded-sdk/src/network.rs send_rpc()`) currently hardcodes
  `http://{addr}/raft/{uri}`, and `Node = openraft::BasicNode` only holds `addr: String`. Once the
  inbound prefix is caller-chosen (and potentially non-homogeneous across peers), how does the
  outbound client learn the right URL per peer? — A: Replace `Node` with a type holding a single
  `base_url: Url` per peer (a full URL, prefix included) — not a decomposed `addr`/`prefix` pair,
  and not an array/fallback list per peer. Each entry in `rafts=` config (`rafts={peer-base-url},
  {peer-base-url},{peer-base-url}`) is already one full URL per peer; a URL that doesn't resolve
  is a configuration error, not a runtime condition to fail over from.
- Q: Does the `Node` change need new retry/backoff logic (e.g. exponential backoff across
  candidate URLs)? — A: No — there's exactly one URL per peer, so there's nothing to select
  between. Connection failures to that one URL are already classified as `Unreachable` in
  `network.rs`, feeding openraft's existing replication backoff — no new logic needed.
- Q: Is auth (mTLS, bearer token, etc.) in scope for this issue? — A: No. The SDK doesn't care
  about auth at all — mTLS/bearer-token/username-password is entirely an `api`-layer concern,
  layered on independently of anything `raft_router()` does.
- Q: What proves this issue is done — a new test, or updating the existing one? — A: Update the
  existing `api/tests/cluster.rs` (already spins up real axum servers per node and drives RAFT
  traffic over actual HTTP, not in-process calls) to use the new `Node.base_url` shape and the
  new `raft_router()`/`.nest()` composition instead of the old hardcoded merge — plus assert the
  mounting API works at a non-default prefix somewhere, so "caller-supplied prefix" is actually
  exercised. This issue is effectively a refactor correcting the original implementation's
  blurring of the sdk/api boundary, not new user-facing behavior — the existing convergence/
  failover assertions stay the acceptance bar, just re-plumbed.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
