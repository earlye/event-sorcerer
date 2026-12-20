# Gate who may publish reserved events.* kinds

## Context

Follow-up from `resolved-019f80ab-...-events-evict-immediately.md`, whose
grill put authorization out of scope for that issue and asked for it
to be handled for every reserved kind at once.

Several event kinds tell the state machine to delete data or record
system state. Today any client that can publish can submit them:

- `events.ttl_chunk` and `projection-entry.ttl_chunk` (topic `es.ttl`),
  which `TtlManager` proposes on the leader. A client that publishes
  one with a future `cutoff` would evict events early.
- `events.evict_immediately` (topic `es.evict`), a client-facing
  request that deletes a whole causal chain. It should require an
  elevated role.
- `events.evict_chunk`, `events.evict_progress` and
  `events.evict_completed`. Only the cluster itself should produce
  these: the leader's purge loop proposes chunks, and progress and
  completion are written inside a chunk's `apply()`. A client should
  never be able to publish any of them, whatever its role.

So there are two different rules: kinds that a privileged client may
publish, and internal kinds that no client may publish at all.

### Why not fold this into an existing issue

`issue-019f6762-...-minimal-admin-scoped-authz.md` designs per-topic
RBAC: each topic has accepted roles per action, checked by set
intersection against the request's `SecurityContext`. That could cover
the client-facing case by restricting `es.evict` to an admin role. It
does not cover internal kinds: those must be refused from clients even
for admins, and `es.ttl` chunks are never stored, so a topic-level
read/write role does not obviously apply. The check also has to happen
on the publish path, before the entry is proposed. As far as I can
tell, nothing in a committed entry tells `apply()` whether a client or
the leader proposed it (not verified).

`issue-019f68f4-...-publish-path-abuse-mitigation.md` is about rate
limits and revocation, not about which kinds a client may publish.

This issue should build on the per-topic mechanism where it fits
rather than inventing a second one.

## Decided scope (grill, 2026-11-29 to 2026-11-30)

Settled in the Grill Log below and in
`docs/adr/0009-publish-checks-are-optional-middleware.md`.

- The SDK does not refuse any kind. Code that embeds the SDK can
  publish internal kinds through `submit()` or `submit_bundle()`.
  Document this on both functions and name the five internal kinds.
- `api` gets an optional event-kind allow-list layer on
  `POST /client/write`, included like middleware. It checks every
  part's `es-event-kind` against `wildmatch` patterns from config and
  refuses the whole request with a 400 if any part does not match.
  The default list is `*`, so the reference `api` allows everything
  out of the box. A deployment can narrow the list or leave the layer
  out.
- To avoid decoding the body twice, the layer decodes the bundle once
  and passes it to `submit_bundle()`.
- `events.evict_immediately` stays open. Gating it by role belongs to
  `minimal-admin-scoped-authz`, which is now noted there.
- The "not gated" consequence in ADR 0008 (chain purge) gets a note that a remedy exists
  but is opt-in.
- Tests: a narrowed allow-list refuses a kind with a 400; the default
  `*` allows everything; the TTL and purge loops are unaffected.

## Relevant files

- `issues/resolved/resolved-019f80ab-b8db-7821-91e9-bbeb5f196b1e-events-evict-immediately.md`
  — the evict kinds and their lifecycle.
- `issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`
  — per-topic RBAC and `SecurityContext`.
- `issues/issue-019f68f4-69f5-7460-ba46-9e0ee66ba8f2-publish-path-abuse-mitigation.md`
  — related publish-path concerns.
- `event-sorcerer-sdk/src/ttl.rs` `EVENTS_TTL_CHUNK`,
  `PROJECTION_ENTRY_TTL_CHUNK`, `TTL_TOPIC`, `TtlManager` — the
  existing reserved kinds and the code that proposes them.
- `vision.md#authn-authz-design` — the full authorization design.

## Grill Log

### 2026-11-29

- Q: No `SecurityContext` or roles exist yet, so what happens to
  `events.evict_immediately`? — A: Leave it open in this issue and
  note the gap in `minimal-admin-scoped-authz`. Authorization should
  be a separate layer that wraps the SDK, attaches a `SecurityContext`
  and does the gatekeeping, so that a consumer can leave it out and
  run wide open (game state, for example). This issue only refuses the
  five cluster-internal kinds.
- Q: Where are the five internal kinds refused: SDK `submit()`, SDK
  `submit_bundle()`, or the `api` route? — A: Not in the SDK. Code
  that embeds the SDK can publish them, which is a footgun to
  document, not enforce. In `api`, prefer an allow-list of event kinds
  over refusing named kinds, and put it in an optional validation
  layer that is included like middleware, the same way the authn
  layer will be. A fully trusted deployment can leave it out, and
  performance may require that. Recorded in
  `docs/adr/0009-publish-checks-are-optional-middleware.md`.

### 2026-11-30

- Q: What do the allow-list patterns look like, and what is the
  default? — A: Glob with `*`, using the `wildmatch` crate. The
  reference `api` allows everything (`*`); embedders set whatever they
  like.
- Q: Is the scope right, given that the reference `api` still accepts
  the internal kinds by default? — A: Yes: the optional layer, SDK
  docs about the footgun, a note in ADR 0008 (chain purge), and tests.
