# Initial development: RAFT support, running under tmprocs with 3 members

## Context

First real implementation milestone for event-sorcerer (currently pure vision — `vision.md` +
`CONTEXT.md`, no code yet). The initial development target: get RAFT support working, running
locally as 3 members under `tmprocs`, each instance pointing at its own separate log file (own
storage root), so a 3-voter group can actually be exercised end-to-end during development.

This lines up with `vision.md`'s "Consistency and replication" section (`rafts=` join-time
config, one group = one named collection of topics/projections, an instance declares which
groups it's a voting member of at startup) and "Data storage model" (storage root is always a
caller-supplied path, never discovered internally — each of the 3 local members needs its own
distinct path).

## Relevant files

- `vision.md` — "Consistency and replication" section: `rafts=` CLI shape, group membership.
- `vision.md` — "Data storage model" section: caller-supplied storage root, one per instance.
- `vision.md` — "Open questions / tradeoffs", `fab8`: RAFT library and storage engine choice —
  resolved during grill for this project (see "Crate layering and storage engine" below) and
  folded back into `vision.md` itself as part of this ticket.
- No source tree exists yet — this issue covers the first code to be written.

## Success criteria (resolved via grill)

- **Automated integration test**, not just manual smoke-testing: spin up 3
  instances (in-process or subprocess), submit writes to the leader over
  HTTP/WS, assert all 3 `turso_core`-backed stores converge, kill the leader,
  assert re-election happens and convergence continues afterward.
- **`just run` entry point**: a `justfile` target that hands off to
  `tmprocs` to boot the 3-member cluster locally — `tmprocs` owns the
  process supervision, `just run` is just the discoverable entry point.
  The `tmprocs` config itself (exact CLI invocations for the 3 members,
  their distinct storage roots/ports, plus a single-member variant) is
  **checked into the repo**, not left to ad hoc local setup — reproducible
  for anyone via `just run`.
- **Single-member mode must also work**, not just the 3-member case — per
  `vision.md`'s Data storage model section, a single-voter group should
  degenerate to a trivial local log with a permanent self-leader (no
  heartbeats/elections needed). This is what makes the same engine useful
  standalone as a dev tool, a mobile-app backend, or a remote clinic's local
  backend (Edge and intermittent-connectivity deployments) — not a separate
  code path, but a configuration this milestone needs to actually exercise
  and confirm, not just assume works because openraft handles it.

## Scope (resolved via grill)

- **Bare consensus only.** Leader election and log replication over a trivial
  state machine (opaque payloads) — no event schema, no TTL, no causal-tracing
  parent map yet. Those are a separate follow-on milestone (to be tracked as
  its own issue).
- **HTTP as the wire protocol, WebSocket where bidirectional — for both RAFT's
  own peer-to-peer traffic (AppendEntries/RequestVote between the 3 members)
  and the client-facing test harness** (submitting payloads to the leader,
  watching the toy state machine converge across all 3 storage roots). Not a
  raw-TCP/gRPC peer transport with a separate client protocol — one HTTP/WS
  surface for both.

## Crate layering and storage engine (resolved via grill)

- **Split `embedded-sdk`/`api` now**, per `vision.md`'s Library layering
  section — a workspace with `embedded-sdk` (RAFT/storage, async API) and a
  thin `api` binary crate (HTTP/WS, depends on `embedded-sdk`). Drawn now
  rather than deferred, since retrofitting the boundary later (once
  tokio/HTTP-server code is entangled with core RAFT/storage logic) costs
  more than drawing it while there's zero code to migrate.
- **`embedded-sdk`'s public API is async (Tokio)** for this milestone — no
  sync wrapper for a mobile consumer that doesn't exist yet. RAFT peer
  traffic riding over HTTP/WS means `embedded-sdk` needs an async runtime
  internally regardless.
- **`fab8` (RAFT library and storage engine) resolved on the storage half:
  `turso_core` from `github.com/earlye-forks/turso`** (a preemptive fork of
  upstream `tursodatabase/turso` — no divergent patches yet, forked ahead of
  need) is the persistent store for **all three** of the RAFT log,
  the event stream, and projections, going forward — not just this
  milestone's log/checkpoint store. This supersedes `vision.md`'s
  `redb`-leaning default and its "may need different engines for log vs.
  projection store" open question for this project. **`fab8` is fully
  resolved: `openraft` for consensus** (single-group library, no built-in
  multi-raft multiplexing — accepted as a known, deferred risk; see Grill
  Log) **+ `turso_core` for storage.** Pinned to openraft's stable `0.9.x`
  line, not the `0.10` alpha.

## Implementation-level choices (resolved via grill)

- **HTTP/WS framework: `axum`** (fits the async/Tokio decision already made).
- **Wire serialization for RAFT AppendEntries/RequestVote and the client
  harness: JSON**, for now.
- **openraft `NodeId`: `uuid::Uuid` (UUIDv7), persisted, and identical to the
  instance's own identity** (`vision.md`'s `instance={uuidv7}`) — not a
  second, RAFT-scoped identity. `Uuid` satisfies openraft's `NodeId` trait
  bounds (Copy/Eq/Ord/Hash/Display/Serde) directly.

## Grill Log

### 2026-07-13

- Q: Does this milestone mean bare RAFT consensus only, or consensus + the
  event publish API (`POST /events/v1/{group}`) already wired on top? — A:
  Bare consensus only, with HTTP (WebSocket where bidirectional) as the wire
  protocol. Event/causality schema and TTL become a follow-on issue.
- Q: Does "HTTP as protocol" apply to RAFT's own peer traffic, the
  client-facing test harness, or both? — A: Both — inter-member RAFT traffic
  and the client harness both ride over HTTP/WebSocket.
- Q: Stand up the `embedded-sdk`/`api` crate split now, or one fused crate
  for this milestone? — A: Split now.
- Q: Should `embedded-sdk` expose a sync or async API for this milestone? —
  A: Async now; no sync wrapper until a mobile consumer actually exists.
  (Raised alongside this: adopt `github.com/earlye-forks/turso`'s
  `turso_core` instead of SQLite/`redb` for the backing data store.)
- Q: Is `earlye-forks/turso` an active fork with real patches, and does it
  decide the storage engine for just this milestone's log store or more
  broadly? — A: Preemptive fork, no patches yet (forked ahead of need, not
  because of a current divergence). Decides the engine for the RAFT log,
  the event stream, and projections — all three, going forward.
- Q: `fab8`'s consensus half — commit to `openraft` now? Researched (pure
  Rust confirmed; storage integration via `RaftLogStorage`/`RaftStateMachine`
  traits, with openraft's own compliance test suite to validate a
  `turso_core`-backed implementation; learners are first-class via
  `add_learner()`) and raised a follow-up concern: openraft is a
  single-group library like `raft-rs` — no built-in cross-group
  multiplexing, so N instances in one process means N independent sets of
  background tokio tasks with no automatic sharing (TiKV's "3 goroutines
  regardless of range count" is TiKV's own layer on top of a single-group
  library, not something `raft-rs`/openraft give for free). Could matter if
  event-sorcerer ever becomes a multitenant service with thousands of small
  per-tenant/per-topic groups on one node. — A: Accepted as a known,
  deferred risk, not a blocker: current stage is pre-product ("vaporware"),
  RAFT is well-understood enough to tweak or replace openraft later if a
  multiplexing layer is ever needed. `openraft` confirmed for this milestone
  and for now generally. `fab8` is now fully resolved (consensus: openraft;
  storage: turso_core for log, event stream, and projections).
- Q: Pin to openraft's stable 0.9.x line, or track the 0.10 alpha
  (0.10.0-alpha.18 as of research)? — A: 0.9 stable.
- Q: What's the concrete, observable proof this milestone actually works —
  manual smoke test, automated integration test, or just "boots and elects a
  leader"? — A: Automated integration test (write convergence + leader
  failover, asserted programmatically). Also want a `just run` entry point
  wrapping `tmprocs`, and single-member mode to be an explicit, exercised
  requirement — not just the 3-member case — so the same engine is useful
  standalone (dev tool, mobile backend, remote-clinic backend).
- Q: Should the `tmprocs` config be checked into the repo, or left as local
  dev setup? — A: Checked in.
- Fold the `fab8` resolution (openraft + turso_core) back into `vision.md`
  itself as part of this ticket, rather than leaving `vision.md` saying
  `fab8` is still open. Done — `vision.md`'s `fab8` entry updated in place,
  preserving the original reasoning/tradeoffs as historical context with
  the actual decision and its accepted caveats layered in.
- Q: HTTP framework, wire serialization, and openraft `NodeId` shape? — A:
  `axum`; JSON for now; `NodeId` is a persisted UUIDv7 identical to the
  instance's own identity (not a separate RAFT-scoped ID).
- No further blockers identified before implementation. One due-diligence
  item to do first, not a blocker: standalone smoke test of `turso_core`
  (open/write/read/fsync a row) before building `RaftLogStorage`/
  `RaftStateMachine` on top of it, since it's BETA with no divergent
  patches yet. Confirmed `github.com/earlye-forks/turso` is a real,
  fetchable repo (`git ls-remote` succeeded) before relying on it further.
- Smoke test run (throwaway Cargo project, not committed): pulled
  `turso_core` as a git dependency (`https://github.com/earlye-forks/turso.git`,
  crate version `0.7.0`), opened a file-backed `Database` via
  `Database::open_file(PlatformIO::new(), path)`, created a table,
  inserted a row, dropped the connection/database, reopened fresh, and
  read the row back correctly. **Passed** — `turso_core` builds and works
  as a basic embedded SQL engine today. One real API shape worth carrying
  into the `RaftLogStorage`/`RaftStateMachine` design: `Statement::step()`
  is IO-driven, not blocking — callers must loop on `StepResult::IO` and
  drive `io.step()` themselves rather than calling a single blocking
  query method. This meshes naturally with the async `embedded-sdk`
  boundary already decided, but is a real shape to design the storage
  trait impls around, not just an implementation footnote.
