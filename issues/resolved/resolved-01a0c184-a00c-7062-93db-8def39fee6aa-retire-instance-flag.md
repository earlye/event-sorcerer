# Retire the `--instance` flag: identity is per-group config, supplied by the host

## Context

Surfaced while grilling
`issues/resolved/resolved-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
on 2026-09-21, chasing a split-brain hazard in group bootstrap.

`--instance` is a CLI flag (`api/src/cli.rs Cli::instance`, documented as "also
the openraft NodeId"), so it lives in a systemd unit or k8s manifest
rather than in the node's storage. A node whose disk is wiped therefore
comes back with **the same NodeId and an empty raft log** — the classic
RAFT lost-disk unsafety. Its persisted `vote` resets to
`(term=0, node=0)`, so it can vote again in a term it already voted in,
which can elect a leader that is missing committed entries. openraft's
own `initialize` docs cover re-initialization with the same config as
safe; they do not cover vote loss.

The multi-group grill added a guard for the *visible* half of this: a
node that finds its local state empty while a peer reports the group
already initialized refuses to serve that group, rather than
initializing a fork. That stops the fork but leaves the identity
problem — the remedy it prescribes is an operator editing the
deployment manifest to mint a fresh `--instance` uuid, which is exactly
the kind of step that gets skipped.

## Recommendation

**Identity is per-group configuration supplied by the host. The SDK
enforces the identity it is given against its storage; it never mints
one.**

Three separable decisions, settled 2026-09-21:

### 1. A config structure replaces positional arguments and flags

`EventSorcererNode` takes a config object rather than
`new(id, base_url, storage_root)`. Shape, expressed as *this
instance's perspective on the groups it joins*:

```
{ groups: [ { id, instance-id, storage, peers: [url] } ] }
```

The reference server owns serialization; the SDK only ever receives the
struct. The SDK therefore gains no file-format dependency and still
discovers nothing about its own deployment, which keeps
`vision.md`'s "storage root is always caller-supplied, never discovered
internally" true.

`storage` being a per-group field makes the storage backend pluggable:
an in-memory backend for a LAN-party game server, a paranoid durable
one for a banking deployment, a read-only directory baked into the
executable.

<a name="pluggable-by-composition"></a>
**Pluggable by composition, not by configuration.** The field holds a
live trait object, not a serialized description of one. The SDK
therefore never knows the set of backends; a third party supplies one
without patching the SDK. This is what forces the two-type split above:
a struct holding a trait object cannot be serialized, so the api crate
keeps a serializable *description* type — which is the thing that
deserved the name `storage-config` — and resolves it through its own
registry into the object the SDK receives. An embedded host skips the
description layer entirely.

The seam is filesystem-shaped, in the sense of Go's `fs.FS`: hand it a
real filesystem, an in-memory one, or a pointer at a directory embedded
in the binary.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
> settles the field as **`storage = { io, name }`** (its grill Q12),
> matching `Database::open_file(io, path)`. `io` is the live
> `Arc<dyn turso_core::IO>` described above; `name` is an opaque,
> IO-interpreted name (a path for `PlatformIO`, a map key for
> `MemoryIO`). turso derives the WAL by suffixing it (`{name}-wal`);
> the MVCC log is `{stem}.db-log` today and becomes `{name}-log` under
> a turso-fork option (updated 2026-09-28). The SDK documents both so a
> host copies or wipes them with the db. The SDK names no file and makes no directories;
> reference-server default for `PlatformIO`:
> `{base}/{group-id}/group.db`. If file-backed bundle storage is
> accepted, `storage` expands to `{ io, fs, name }`.

**This costs almost nothing, because the seam already exists and is
already threaded.** `turso_core` is a direct dependency
(`event-sorcerer-sdk/Cargo.toml:14@840631dfed67`) and its `IO` trait is public at the
crate root. `Database::open_file(io, path)` takes it as its first
parameter, and `turso_db.rs open()` already constructs one —
`Arc::new(turso_core::PlatformIO::new()?)` — and discards the choice.
That line is the entire hardcoding. Making `turso_db::open` accept the
IO rather than build it is a signature change at three call sites
(`log.rs LogStore::open()`, `state_machine.rs StateMachineStore::open()`, `demux.rs store()`) plus the duplicate
construction in `turso-conformance/src/lib.rs open_mvcc() :16@840631dfed67`.

The trait is small: `IO` requires only `open_file` and `remove_file`,
`File` adds seven methods, and the `Clock` supertrait adds two with
`DefaultClock` as a ready-made passthrough. `MemoryIO`
(`core/io/memory.rs`) ships in-tree as a working reference, and
`OpenFlags::ReadOnly` already exists for the embedded-directory case.

<a name="take-turso-io-itself"></a>
**The trait we take is `turso_core::IO` itself**, not one of our own
wrapping it. Decoupling from turso is explicitly not a goal of this
issue: the SDK is already turso-coupled far more deeply than a config
field would make it — `turso_core::Value` is threaded through roughly
sixty call sites, `LimboError` appears in store function signatures
(`log.rs corrupt()`, `state_machine.rs corrupt() :595@840631dfed67`) rather than only at the boundary,
and ADR 0003 exists because unverified turso behaviour needed its own
conformance crate. An abstraction erected here to avoid coupling that
already pervades the storage layer would buy nothing and cost an
adapter: turso's `File` methods are completion-based, so a synchronous
trait of ours needs inline completion, which takes the real-filesystem
path off `UnixIO` unless we add a passthrough variant — and that hatch
is most of the coupling back.

The consequence is that **`flat_files` is not reachable**. Flat files
are not a filesystem turso runs on; they are an alternative to turso.
Reaching them means a trait one level up, at the store, where turso and
flat files are siblings — six engine methods to abstract (`prepare`,
`execute`, `bind_at`, `run_with_row_callback`, `run_ignore_rows`,
`Row::get`), all transaction control currently raw SQL strings, and
`LimboError` lifted out of signatures. That is a separate issue, and
this one does not block it: when a store trait arrives, the config
field's type changes from one trait object to another and nothing
settled about identity or freshness is affected.

**The one misfit is mkdir.** `std::fs::create_dir_all` at `log.rs LogStore::open()`
and `state_machine.rs StateMachineStore::open()` are the SDK's only direct filesystem calls in
non-test code — everything else goes through turso, and snapshots never
touch disk (they are a JSON blob row in `sm_meta`). `turso_core::IO`
has no directory concept, so those two calls must become no-ops or move
behind the seam.

> **Updated 2026-09-25 (single-turso-db-per-group grill Q12):** the
> calls are **deleted**. The SDK makes no directories; a parent that
> must exist is the IO's or the host's concern.

### 2. Identity is per-group, not instance-wide

Identity is a function of storage durability; storage is per-group;
therefore identity is per-group.

The case that decides it is *mixed* loss. A node in groups A and B
loses A's storage and keeps B's. A single instance-wide uuid forces a
choice between reusing it in A — the unsafety this issue exists to
fix — and minting a new one, which needlessly makes the node a
stranger in B where nothing was lost. Per-group identity gets both
right with no special case. The same argument covers mixed
*durability*: A on disk and B in memory means A's identity survives a
restart and B's does not, which is exactly true.

openraft does not object: each group is a separate `Raft` with its own
NodeId space, the two never interact, and the network layer routes by
URL. Bootstrap discovery gets simpler rather than harder, because
`/cluster/{group}/metrics` is already per-group and so reports the
group-scoped id with no disambiguation.

### 3. `instance-id` is a required input; the SDK validates it

The SDK does not choose identities, in the same way it does not choose
event ids — `es-id` is supplied by the caller. But an input is not an
unchecked input: the multi-group bundle check (`es-event-kind:
group.created` implies `es-id == group id`) is the same shape.

<a name="sdk-validates-instance-id-on-open"></a>
The SDK enforces, on open:

| group storage | host supplies | result |
| --- | --- | --- |
| non-fresh, records `X` | `X` | start |
| non-fresh, records `X` | `Y` | **refuse to start** |
| fresh | anything | accept, and record it |

This closes a hazard the earlier draft of this issue created. The node
id is already embedded in persisted state — openraft writes
`Vote<NodeId>` under the log store's `"vote"` meta key
(`storage/log.rs save_vote() read_vote()`), every log entry's `LogId` carries a
`CommittedLeaderId` naming the proposing node, and
`sm_meta.last_membership` holds the member set by uuid
(`storage/state_machine.rs build_snapshot() applied_state()`). Without the check, a node could
come back with a fresh uuid sitting on a log, vote and membership that
all name the old one: not in its own membership, not recognising its
own vote. The check makes that state unreachable.

It requires an **explicit identity row** in group storage. openraft's
vote and membership contain ids, but nothing on disk today says *which
one of these am I*.

It also requires each storage backend to answer **"did I create this,
or open it?"**. No backend can today: `turso_db::open`
(`storage/turso_db.rs open()`) is `CREATE TABLE IF NOT EXISTS`-shaped and
reports open and create identically. Freshness becomes part of the
storage interface.

> **Updated 2026-09-25 (single-turso-db-per-group grill):** `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
> rewrites `open` to return `Created | Opened` with the db. Freshness
> is **schema presence**, checked inside the init transaction — no
> event-sorcerer tables → `Created` — not file existence, since turso
> creates the file on open. Foreign tables, or a partial set of ours,
> are an **error**. That issue reports the signal only; the identity
> row and the policy stay here.

`instance-id` is a required `Uuid`, not `Option<Uuid>`. An `Option`
puts policy back in the SDK for the `None` case and yields two code
paths where one will do; a host that wants a generated id calls
`Uuid::now_v7()` itself.

### 4. The safety property is reference-server policy

Because identity is an input, **the SDK alone does not fix the
lost-disk bug** — a host that reads `instance-id` from a GitOps-managed
file still restores a stale id over wiped storage. The fix is the
reference server's policy:

> Read the identity row from the group's storage. If the storage is
> fresh, mint one.

Storage wiped implies fresh implies new identity, with no operator
step. The multi-group peer-agreement guard (ADR 0007) becomes a
backstop rather than the primary defence. An embedded host that wants
deterministic ids in tests supplies them and the SDK does not argue,
because its storage is fresh too.

This also makes the ephemeral case correct rather than degraded: a
memory-backed group is fresh on every boot, so it mints a fresh
identity on every boot. That is the same rule as the durable case, not
an exception to it, and it is already the model's answer elsewhere —
`CONTEXT.md`'s event apprentice entry says an apprentice that "cannot
durably maintain a monotonic index must mint a fresh group id at every
start."

## Peers declared by URL alone

Generated ids cannot be named in advance, so this retires the peer-id
half of the `--group` grammar settled in the multi-group grill:
`--group G1:<peer-id>@<url>,...` becomes URL-only,
`--group G1:<url>,<url>`. That is an improvement in its own right —
one less uuid an operator has to keep consistent across manifests —
and the discovery path already exists: `/cluster/{group}/metrics`
serves the whole serialized `RaftMetrics` including the node id
(`api/src/routes/admin.rs metrics()`), and the multi-group issue is
already changing bootstrap to read that body instead of using the
endpoint as a liveness ping.

## Relevant files

- `api/src/cli.rs Cli::instance` — `#[arg(long)] pub instance: Uuid`, the flag
  to retire.
- `api/src/cli.rs PeerSpec` — `PeerSpec`, whose `id@url` grammar becomes
  URL-only.
- `api/src/cli.rs Cli::validate()` — `Cli::validate()`, which today rejects
  duplicate `--rafts` ids and a peer id equal to `--instance`; both
  checks disappear with the ids.
- `api/src/main.rs main()` — builds `self_base_url` and passes
  `args.instance` to `EventSorcererNode::new`.
- `api/src/routes/admin.rs metrics()` — the metrics handler that already
  serves the node id on the wire.
- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::new(id,
  base_url, storage)` (a `Storage`, not a path, since 2026-10-02); the
  id would come from the group db instead of the caller.

## Blocked by

> **Updated 2026-11-26:** no longer blocked. `single-turso-db-per-group` is resolved
> (`issues/resolved/resolved-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`),
> and the open question it blocked is answered under "Questions answered before the 2026-11-26
> grill".

- `issues/issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  — **the open question below depends on it.** Decision 3 requires a
  definition of "fresh" for a group's storage. With two independently
  wipeable files the rule has to be a conjunction across both stores,
  which was rejected as problematic during the 2026-09-21 grill. One
  `group.db` makes freshness a single unambiguous answer.

  > **Updated 2026-09-25 (single-turso-db-per-group grill):** still
  > blocked by it. Its `open` returns `Created | Opened` by schema
  > presence; the db is whatever `storage = { io, name }` names, not a
  > fixed `group.db`.
  >
  > **Updated 2026-09-28 (single-turso-db-per-group grill):** "storage
  > wiped implies fresh" (Decision 4) holds only if a leftover
  > `{name}-wal` beside a wiped db is not replayed. turso replays it, so
  > that issue is itself blocked on a turso-fork option that discards
  > the WAL when the db has zero pages (tracked in `earlye/nqaf`), and
  > hosts must wipe the sidecars along with the db.

## Blocking

- `issues/resolved/resolved-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
  settles a `--group` peer grammar that this issue changes. That issue
  has already recorded the sequencing in this one's favour (`resolved-019f6760-...-multi-group-instantiation-routing.md#do-retire-instance-flag-first`):
  "Do `retire-instance-flag` first. It replaces operator-declared peer
  ids with generated, storage-persisted instance ids, which deletes the
  peer-id half of the `--group` grammar below."

## Implementation plan (settled 2026-11-26)

The Grill Log has the reasoning and the alternatives that were
rejected. This section is the scope of the fix.

> **Added 2026-11-27 (self-review):** the RAFT network layer now sends
> the target member id on every request, in an `es-target-member`
> header, and `raft_router` answers 421 Misdirected Request, before
> openraft sees the request, when that id is missing or is not this
> node's. The client maps a 421 to `Unreachable`. This closes the gap
> that "Out of scope" below describes: a wiped node at its old URL no
> longer answers for its old id. Removing the old id before the restart
> is still the recommended recovery order, but it is no longer required.

### SDK (`event-sorcerer-sdk`)

- **Node config.** `EventSorcererNode::new` takes a single-group config
  struct (`instance_id: Uuid`, `base_url`, `storage`) in place of the
  positional `id`. One node is one group membership. Multi-group will
  run several nodes in one process, so the SDK gets no `groups: [...]`
  list and no group id.
- **Identity row.** Add an `instance_id` key to `es_raft_log_meta`,
  next to `vote`. No new table is needed, so the core table set and
  `classify_schema` stay unchanged.
- **Check on open.** `storage::open` takes the supplied `instance_id`:

  | db | row | result |
  | --- | --- | --- |
  | `Created` | — | insert the row **inside the init transaction**, then start |
  | `Opened` | equals the supplied id | start |
  | `Opened` | differs | refuse |
  | `Opened` | missing | refuse, and tell the operator to wipe the storage |

  The row must be written in the init transaction. A separate write
  would let a crash leave a schema with no identity, and every later
  boot would refuse that db.
- **Peek.** `storage::recorded_instance_id(&Storage) ->
  anyhow::Result<Option<Uuid>>` reads without creating the schema:
  - an empty schema returns `None`
  - an `Opened` db returns its row
  - a missing row returns an error
  - a schema that `classify_schema` refuses returns an error

### Reference server (`api`)

- Remove `--instance`. `api::member_id`, which `main.rs` calls, applies
  the minting policy:
  `recorded_instance_id(&storage)?.unwrap_or_else(NodeId::now_v7)`.
- `--rafts` becomes a URL-only list (`--rafts http://h:9002/raft,...`),
  and `PeerSpec` loses its id.
- `spawn_bootstrap` deserializes each peer's `/cluster/metrics` body
  into a minimal `PeerMetrics { id: Uuid }` and builds the member map
  from those ids. Only openraft's `id` field name becomes part of the
  contract.
- `Cli::validate()` rejects duplicate peer URLs, and rejects a peer URL
  equal to this instance's own (`Cli::self_node`).
- The admin routes (`/cluster/init`, `add-learner`,
  `change-membership`) keep taking explicit ids.

### Dev cluster and docs

- Remove the pinned uuids from `dev-cluster/tmprocs.yml` and
  `dev-single/tmprocs.yml`, and list peers by URL only.
- Rewrite the tmprocs header comment. It should say that `rm -rf data`
  is the normal reset, and that wiping a single node needs
  `change-membership` to remove the old id before the node restarts,
  then `add-learner` and `change-membership` again to make the new id a
  voter. This issue adds no recovery tooling or tests for those routes.
- Update every mention of `--instance` or `instance=` in `vision.md`,
  in the `cli.rs` doc comments, and in `node.rs`.

### Tests

1. SDK tests:
   - a fresh db records the id
   - a reopen with the same id succeeds
   - a reopen with a different id is refused
   - an `Opened` db with no row is refused
   - `recorded_instance_id` on an empty db, a db with a recorded id,
     and a db with no row
2. `api/tests/cluster.rs`: spawn a node, shut it down, and spawn it
   again on the same storage with the peeked id. It serves with the
   same id, and a different id is refused.
3. Bootstrap with URL-only peers forms a three-member cluster from ids
   that it discovers through metrics.
4. CLI tests: URL-only `--rafts`, duplicate URLs, and a self URL.

### Out of scope, tracked separately

- Tests for `/cluster/add-learner` and `/cluster/change-membership`,
  and the question of whether `change-membership` needs a form that
  takes ids to remove:
  `issues/issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.
  That issue also records a gap that this one does not close: peers
  still reach a wiped node at its old URL, and RAFT requests do not name
  their recipient (`openraft@0.9.24:src/raft/message/vote.rs:13-16`,
  `openraft@0.9.24:src/raft/message/append_entries.rs:14-27`), so the
  node answers for its old id with a fresh vote until that id is
  removed from the membership. (Closed in this PR after all; see the
  2026-11-27 note under "Implementation plan".)
- Recording the group id in the identity row, and splitting `--group`
  at the leftmost `:` only, belong to the multi-group issue.

## Questions answered before the 2026-11-26 grill

- **What makes a group's storage "fresh"?** The presence of our schema,
  checked inside the init transaction, which yields `Created` or
  `Opened`. Settled by
  `resolved-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`.
- **What `create_dir_all` becomes.** It is deleted, and the SDK makes no
  directories (same issue, Q12).
- **`RaftMetrics` becomes a protocol.** Accepted, but limited to the one
  `id` field through `PeerMetrics`.

## Grill Log

### 2026-09-21

- Q: Where is the instance id persisted — a sibling file in the storage
  root, a meta row inside an existing turso db, or the group stores? —
  A: None of those framings survived. The premise was wrong: identity
  is not something event-sorcerer persists on its own initiative. It is
  a required input on a per-group config object supplied by the host,
  which the SDK validates against an explicit identity row in that
  group's storage and refuses to contradict. The reference server's
  *policy* — mint when storage is fresh, load otherwise — is what makes
  a wiped disk safe. Rejected along the way: an instance-wide id
  (breaks on mixed loss and mixed durability), `Option<Uuid>` with
  SDK-side generation (puts policy in the SDK and doubles the code
  path), and deriving group presence from a `{base}/group-{id}/`
  directory convention (implicit schema; a declared config needs no
  disk scan).
- Q: What does the storage field abstract over, and does the SDK resolve
  a description or receive a built object? — A: A built object:
  pluggable by composition, not configuration. The seam is
  filesystem-shaped (Go `fs.FS`: real, in-memory, read-only directory
  embedded in the executable). Consequence: the config splits in two, a
  serializable description in the api crate resolved by its own registry
  into the trait object the SDK takes, since a struct holding a trait
  object cannot be serialized. Explored rather than asked: the seam is
  already threaded — `turso_core::IO` is public, `Database::open_file`
  takes it, and `turso_db.rs open()` constructs and discards the choice.
  Rejected: an SDK-side backend enum (limits pluggability to shipped
  variants and needs a standalone identity read, opening storage twice
  per boot).
- Q: Is the trait we take literally `turso_core::IO`, or one of our own?
  — A: `turso_core::IO` itself. Decoupling from turso is not a goal;
  the SDK is already coupled through `Value`, `LimboError` in store
  signatures, and ADR 0003. Accepted consequence: `flat_files` is
  unreachable, since it is an alternative to turso rather than a
  filesystem turso runs on. A store-level trait is a separate issue
  this one does not block. Rejected: our own filesystem trait adapted
  to `turso_core::IO` (needs inline completion, taking the real-fs path
  off `UnixIO`, plus a passthrough hatch that restores the coupling).
- Q (user): why are `raft_log.db` and `state_machine.db` separate files
  rather than one `group.db`? — A: An accident of openraft exposing
  `RaftLogStorage` and `RaftStateMachine` as two traits. Both files are
  present in the first code commit (`f2b73e7`), whose deliverable was
  enumerated as the two traits; the milestone issue behind it never
  mentions file count. The only written rationale, `turso_db.rs open()`,
  refutes itself — it cites `vision.md`'s "one file per group" framing
  and then does "one file per store, per node", while `vision.md#one-file-per-group-matches-8245`
  says "one file per group matches cleanly" (quoted forward into ADR
  0004). `resolved-019f67cd-...-per-group-storage-layout.md#one-file-per-group-many-tables` has
  already decided on "one shared turso file per group, many tables",
  explicitly rejecting physically separate files for losing cross-table
  atomicity, and lists these three files as "to be superseded".

  **The merge stays out of scope here.** Schema is a clean union (four
  distinct tables, zero collisions — the `meta`/`sm_meta` naming is
  already non-colliding across files that never required it). What
  blocks it is concurrency: openraft 0.9 runs log IO on the `RaftCore`
  task and the state machine on its own spawned worker
  (`openraft@0.9.24:src/core/sm/worker.rs:43-55`), so `append` and `apply` genuinely interleave.
  One file with one shared connection stays correct but puts log
  appends behind a slow `apply`, `install_snapshot`'s full
  `replace_all` included. Two connections to one file needs
  `PRAGMA journal_mode = mvcc` and `BEGIN CONCURRENT`, which is
  upstream-experimental and is why the turso-conformance crate exists
  (ADR 0003). That is `resolved-019f67cd`'s problem.

  <a name="independent-fates"></a>
  The split has one genuine virtue nobody wrote down: independent
  fates — a corrupt `state_machine.db` can be discarded and rebuilt by
  replaying the log. The freshness rule below preserves it.

  > **Updated 2026-09-25 (single-turso-db-per-group grill):** corrected
  > — independent fates never held. ADR 0007
  > (`docs/adr/0007-group-creation-requires-peer-agreement.md#no-in-place-recovery`)
  > forbids in-place recovery of a damaged member (remove and re-add with a fresh
  > identity); no code rebuilds the state machine from the local log;
  > and the default snapshot policy purges the log, leaving nothing to
  > replay after the first compaction. There is nothing for the
  > freshness rule to preserve. The merge is also no longer
  > `019f67cd`'s problem: `issue-01a0c5c3-e521-73b1-a208-57373c478240-single-turso-db-per-group.md`
  > owns it, and goes first.
- Q: Where does the identity row live, and what makes a group's storage
  fresh? — **Open.** Placement in `raft_log.db`'s `meta` next to `vote`
  was proposed; freshness as a conjunction across both stores was judged
  problematic. Deferred behind
  `issue-01a0c5c3-...-single-turso-db-per-group.md`, which collapses the
  conjunction to a single answer. Grill paused here.

### 2026-11-26

- Q: How much of Decision 1's config object lands in this issue — a
  single-group config, the full `{ groups: [...] }` shape with one
  group, or no API change? — A: Single-group. `EventSorcererNode::new`
  takes a config struct carrying `instance_id: Uuid`, `base_url` and
  `storage`, replacing the positional `id`. Multi-group will mean
  *several `EventSorcererNode`s in one process, one per group
  membership*, so the per-group config **is** the node config and the
  `groups: [...]` list is the reference server's concern, never the
  SDK's. No group id is introduced here (none exists in the code
  today); recording it in the identity row moves to the multi-group
  issue. Peers stay out of the SDK struct — only the reference
  server's bootstrap uses them.
- Q: Where does the identity row live, and how is it written? — A: An
  `instance_id` key in `es_raft_log_meta`, next to `vote` (no new
  table, so the core table set and `classify_schema` are unchanged;
  identity and vote share a table and are lost together).
  `storage::open` takes the supplied `instance_id` and, on `Created`,
  inserts the row **inside the init transaction** — a separate write
  after init would let a crash leave schema-but-no-identity, which
  the next boot would read as `Opened` and refuse forever. On
  `Opened`: match → start; mismatch → refuse; **missing row → refuse**
  with a message to wipe the storage. Wiping existing `data/`
  directories once is accepted: none matter today. Rejected: a
  separate `es_member` table (changes the core set for no gain);
  adopting the supplied id when the row is missing (leaves the hazard
  open for every pre-change db).
- Q: How does the reference server mint, given the SDK needs the id
  before `new`? — A: The SDK exposes a read-only peek,
  `storage::recorded_instance_id(&Storage) -> anyhow::Result<Option<Uuid>>`:
  empty schema → `None`; `Opened` → its row; missing row or a schema
  `classify_schema` refuses → error. It never creates the schema.
  `main.rs` does `recorded_instance_id(&storage)?.unwrap_or_else(Uuid::now_v7)`
  and passes the result in, so policy stays in the host. Accepted cost:
  storage is opened twice per boot (the 2026-09-21 objection to a
  standalone identity read was really about the backend enum's
  pluggability limit). Rejected: an `FnOnce(Option<Uuid>) -> Uuid`
  callback (one open, odder API); returning freshness from `new`
  (`Raft::new` needs the id at construction).
- Q: CLI shape, bootstrap discovery, `validate()` replacement? — A:
  `--instance` is removed; `--rafts` becomes URL-only
  (`--rafts http://h:9002/raft,http://h:9003/raft`) and `PeerSpec`
  loses its id. (`--group` does not exist yet, so the leftmost-`:`
  concern belongs to the multi-group issue.) `spawn_bootstrap`
  deserializes each peer's `/cluster/metrics` body into a minimal
  `PeerMetrics { id: Uuid }`, pinning only openraft's `id` field name
  rather than all of `RaftMetrics`, and builds the member map from
  those ids. `validate()` rejects duplicate peer URLs and a peer URL
  equal to `self_base_url`. Admin routes (`/cluster/init`,
  `add-learner`, `change-membership`) keep explicit ids. Docs and
  comments naming `--instance` (`vision.md`, `cli.rs`, `node.rs`) are
  updated in scope.
- Q: Dev cluster and tests? (final question) — A: The pinned uuids
  leave both tmprocs files. The tmprocs header comment says that
  `rm -rf data` is the normal reset, and that recovering one node needs
  `change-membership` and then `add-learner`. This issue adds no
  recovery recipe.

  > **Updated 2026-11-27 (self-review):** the shipped header does give
  > a recipe, because review found that the order matters: remove the
  > old id while the wiped node is stopped, then start it (without
  > `--bootstrap-leader` for node A), `add-learner`, and
  > `change-membership` again to make it a voter. See "Out of scope"
  > above for the gap that makes the order matter.

  Tests: SDK unit tests for the identity check and the
  peek, a node-level restart test on existing storage, URL-only
  bootstrap, and CLI URL validation. The missing tests for
  `add-learner` and `change-membership` are tracked in
  `issue-01a21b8c-d7ae-7639-9797-435ebde20d3d-test-membership-admin-routes.md`.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
