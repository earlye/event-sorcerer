# The group bootstrap bundle is supplied by the operator, not built by the server

`vision.md#group-bootstrap-metadata-projections` specified the server emitting the group's first
entries itself: `group.created {id, name, rbac}` followed by
`topic.created` for whatever topics every group should always have,
all under the `atomic` bundle policy. `POST /cluster/{group}/init`
instead accepts an optional `multipart/x-es-bundle` body, decodes it
with the existing codec, and submits it verbatim via `submit_bundle`
after — and only after — a successful `initialize()`. The server
constructs no event payloads.

The bundle is an operator artifact: a MIME document held in a
deployment's configuration, e.g. `[group.created {}, group.configured
{key: "name", value: <name>}, group.plugins-loaded {[rbac, ...]}]`.
The node that drives a group's bootstrap automatically reads the same
document from a file named by `--bootstrap-group
<group-id>[=<bundle-path>]`. Only the call that *creates* a group
carries one; `add-learner`/`promote-learners` carry none, since a
joining node receives the bootstrap entries by ordinary log
replication and must never re-announce `group.created`.

## Considered Options

- **The server builds the bundle** (`vision.md#group-bootstrap-metadata-projections`) — rejected,
  for three reasons that arrived separately.

  First, it forces `api` to *encode* bodies, which makes body encoding
  — JSON, protobuf, XML — this issue's problem. It is not: a part
  carries its own `Content-Type` untouched (`bundle/mod.rs encode() :477@840631dfed67`), so
  the encoding is self-describing on the wire, and the only open
  question is who parses a body. Decoding an already-encoded document
  and submitting it needs no answer to that question at all.

  Second, the payload's contents turned out to be per-deployment
  policy rather than a shape the server knows. `name` became a
  `group.configured {key, value}` entry on the group-topic, which an
  operator can change afterwards through the ordinary write path; RBAC
  belongs to the authorization issue; and there is no list of topics a
  group must always have, because topics are effectively auto-created
  — Gate 2 reads `es-topic` and writes it as a column with no registry
  existence check (`storage/demux.rs store_event() :487@840631dfed67`).

  Third, a server-built bundle couples group creation to whatever set
  of event kinds happens to exist when it is written. An opaque bundle
  does not: unknown kinds flow through untouched, so a deployment can
  put plugin declarations or anything else into its own bootstrap
  without this path learning about them.

## Consequences

- **The server knows exactly one event kind by name**, and only to
  check it: a part with `es-event-kind: group.created` must have
  `es-id` equal to the group being created. That catches a bootstrap
  file copied between deployments without its id edited — an error
  that would otherwise write a permanently wrong claim into a fresh
  log, which no later gate detects. Because `es-id` is the sole
  carrier of the group id (`vision.md#es-id-is-created-entity-id`; no body `id` field),
  the check is a header compare and needs no codec.
- **A group created with no bundle is legal.** It has no recorded name
  and no configuration, and both can be supplied later by submitting
  `group.configured` events through the ordinary write path.
- **There is no `Event` type in the codebase and this decision does
  not need one.** `submit_bundle` takes `Bundle { headers, parts }`
  with raw-byte parts, which is exactly what a decoded operator
  document already is.
- **What a group's first entries say is now an operator
  responsibility.** A deployment that ships no bootstrap bundle gets a
  group whose existence is recorded in its log only as the RAFT
  membership entry, and nothing in the server will notice.
