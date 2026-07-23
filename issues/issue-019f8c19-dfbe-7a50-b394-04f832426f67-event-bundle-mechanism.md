# Event/bundle mechanism (real Event type + atomic bundle policy)

## Context

Nothing in the codebase implements a real event type or the `atomic`
bundle policy vision.md's Consistency and replication section
describes. `EventSorcererNode::submit` today only takes a raw
`Vec<u8>` — `api/src/routes/client.rs`'s own doc comment calls it "this
milestone's toy state machine," with no event-kind, topic, or
bundling concept at all. Grepping the codebase for `group.created`,
`topic.created`, `atomic bundle`, or any `Event` type turns up nothing
outside vision.md's prose.

This surfaced while grilling
`issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
("Multi-group instantiation & routing"). That issue's group-bootstrap
step wants to submit a real `group.created {id: group-id, name, rbac}`
followed by `topic.created` for a group's standard topics (e.g. its
metrics topic), atomically — vision.md's "Group bootstrap is an atomic
event bundle" (Consistency and replication section, ~line 619-652).
That requires:

- A real `Event` type: kind (`es-event-kind`, e.g. `topic.created`),
  topic, payload — replacing the current raw-bytes toy state machine.
- The `atomic` bundle policy specifically (not `lenient`) — vision.md
  describes this as a `multipart/mixed` demux mechanism (~line
  1601-1605) where a bundle commits all-or-nothing.
- A state machine that actually interprets these events (today's just
  appends bytes) — likely overlapping with `per-group-storage-layout`
  and `events-api`'s scope.

This is squarely `events-api`'s and `per-group-storage-layout`'s
territory, not `multi-group-instantiation-routing`'s — which is why it
was spun out as its own issue rather than absorbed there.

## Relevant files

- `event-sorcerer-sdk/src/node.rs` — `EventSorcererNode::submit` takes
  raw `Vec<u8>`; this is what needs to grow into (or be wrapped by) a
  real event/bundle submission API.
- `api/src/routes/client.rs` — the current toy `/client/write`,
  `/client/read` harness; its doc comment already flags the state
  machine as a placeholder.
- `vision.md` (Consistency and replication section, ~line 588-670) —
  the `group.created`/`topic.created` atomic-bundle bootstrap model.
- `vision.md` (~line 1445-1605) — `es-event-kind`, `atomic` bundle
  policy, `multipart/mixed` demux mechanism.
- `issues/issue-019f6760-b87d-7a32-9da3-495ed36c6a4f-events-api.md`
- `issues/issue-019f67cd-c285-77e1-bb33-8040c3548da1-per-group-storage-layout.md`

## Blocking

- `issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`
  — that issue's group-bootstrap step wants to submit a real
  `group.created`+`topic.created` atomic bundle once this mechanism
  exists; until then it either defers group-bootstrap content
  entirely or uses a placeholder raw-byte marker.
