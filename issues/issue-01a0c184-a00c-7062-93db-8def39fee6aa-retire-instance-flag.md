# Retire the `--instance` flag: instance id is node-local state

## Context

Surfaced while grilling
`issues/issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
on 2026-09-21, chasing a split-brain hazard in group bootstrap.

`--instance` is a CLI flag (`api/src/cli.rs:13-14`, documented as "also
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

**Instance id becomes node-local state: generated on first boot and
persisted in the storage root, not supplied by operator config.** A
wiped disk then yields a genuinely new identity, which is the correct
RAFT semantics — the old member is simply gone and must be removed by
an ordinary membership change, and nothing can vote twice because
nothing reuses the identity. No operator action, no unsafety window,
and the guard above becomes a backstop rather than the primary defence.

## Peers declared by URL alone

Generated ids cannot be named in advance, so this retires the peer-id
half of the `--group` grammar settled in the multi-group grill:
`--group G1:<peer-id>@<url>,...` becomes URL-only,
`--group G1:<url>,<url>`. That is an improvement in its own right —
one less uuid an operator has to keep consistent across manifests —
and the discovery path already exists: `/cluster/{group}/metrics`
serves the whole serialized `RaftMetrics` including the node id
(`api/src/routes/admin.rs:88-92`), and the multi-group issue is
already changing bootstrap to read that body instead of using the
endpoint as a liveness ping.

## Relevant files

- `api/src/cli.rs:13-14` — `#[arg(long)] pub instance: Uuid`, the flag
  to retire.
- `api/src/cli.rs:121-144` — `PeerSpec`, whose `id@url` grammar becomes
  URL-only.
- `api/src/cli.rs:106-118` — `Cli::validate()`, which today rejects
  duplicate `--rafts` ids and a peer id equal to `--instance`; both
  checks disappear with the ids.
- `api/src/main.rs:28-38` — builds `self_base_url` and passes
  `args.instance` to `EventSorcererNode::new`.
- `api/src/routes/admin.rs:88-92` — the metrics handler that already
  serves the node id on the wire.
- `event-sorcerer-sdk/src/node.rs:61` — `EventSorcererNode::new(id,
  base_url, storage_root)`; the id would come from the storage root
  instead of the caller.

## Blocking

- `issues/issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
  is not blocked by this, but settles a `--group` peer grammar that
  this issue would change. Doing this one first would avoid grilling
  that grammar twice.
