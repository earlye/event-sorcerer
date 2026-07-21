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

## Naming design tiers/alternatives

Give a fixed set of design alternatives short, descriptive names, not
numbered "Option N" labels (e.g. `vision.md`'s in-process-projector
placement tiers are `Atomic`/`Durable-Relayed`/`External`, not "Option
1/2/3"). A number carries no meaning on its own and forces a reader —
especially one context-switching back into a doc after time away — to
hold a lookup table in their head just to follow the prose.

## Wire header namespace: `es-` prefix

Every event-sorcerer-specific HTTP/WebSocket/MIME-part header is
prefixed `es-` (`es-event-kind`, `es-id`, `es-topic`, `es-links`) —
not the generic `X-` convention, which RFC 6648 deprecated
specifically for signaling "unstandardized"; this is ordinary
project-specific namespacing, distinguishing our headers from standard
HTTP/MIME ones (`Content-Type`, `Content-Length`) appearing in the same
request or part. Chosen short over `event-sorcerer-` given how much
repeated per-header overhead a many-part bundle on a high-volume topic
could otherwise accumulate.

## Patching forked dependencies

When a forked dependency needs a change, patch it via
[NQAF](https://github.com/earlye/nqaf) — maintain a set of prompts
describing the intended change rather than a hand-maintained diff, so
upstream releases can be re-mirrored cleanly and the change re-applied
with AI assistance instead of resolving merge conflicts. Not a
hand-rolled patch file or a long-lived divergent branch.

Fork drift against upstream is handled by `nqaf`'s mirror-then-reapply
mechanism, not left as an implicit maintenance burden: mirror pulls a
clean upstream copy into the fork's remote, then re-apply tries a plain
merge first, falling back to resetting to fresh upstream and replaying
the fork's own recorded patch prompts through an agent to reconstruct
its changes from scratch.

### Vendored dependency: Turso

`turso`/`turso_core` (per `vision.md`'s `fab8` storage-engine
discussion) is actually depended on now — see the RAFT log/state
machine storage layer in `event-sorcerer-sdk/src/storage/` — pulled from
`github.com/earlye-forks/turso` (a fork of `tursodatabase/turso`), not
the upstream repo directly. The fork exists so that if any of the
BETA-stage caveats already flagged in `vision.md` (missing `synchronous`
pragma modes, no `wal_autocheckpoint`/`journal_size_limit`) turn into
real blockers, a fix can be applied and used immediately, then upstreamed,
rather than waiting on turso's own release cadence.

`nqaf`'s mirror/reapply mechanism above is proven so far on one other
dependency, not yet wired up for this fork specifically — wire it up
here too rather than let this fork be the one-off exception.

## Rust: background task cancellation

Prefer `tokio::task::AbortHandle` over holding a bare `JoinHandle`
purely to call `.abort()` on it later. `AbortHandle` cancels a task
without needing to hold or await its join result, which matters for
long-lived background loops (RAFT heartbeats, replication loops)
spawned and torn down independently of whatever spawned them.
