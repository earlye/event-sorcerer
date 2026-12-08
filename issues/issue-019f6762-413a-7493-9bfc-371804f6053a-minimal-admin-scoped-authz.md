# Minimal admin-scoped authz

## Context

Blocker identified while grilling the "Implement admin UI" issue
(`resolved-019f3da9-...-implement-admin-ui.md`). vision.md's Observability
section states: "Admin-only visibility into group topology/health is a
natural, already-covered instance of the existing per-topic
authorization model (Authentication and authorization) — restrict the
metrics/health topics to admin-scoped identities the same way any
other topic gets restricted." The `implement-admin-ui` issue's own
"admin-scoped" framing relies on this existing.

vision.md's full Authentication and authorization section
(`vision.md#authn-authz-design`) is a large, mostly-resolved design (identity classes,
authenticate-outside/authorize-inside split, field-level read masks,
redaction pipeline ordering) but none of it is implemented in the
codebase yet — there's no identity/token verification, no per-topic
publish/subscribe/projection-write authz check, anywhere in `api` or
`event-sorcerer-sdk` today.

This blocker is scoped narrowly to *just* what the admin UI needs — a
minimal admin-identity gate on the metrics/health topics and admin
routes — not the full field-level redaction/masking design, which is
its own much larger concern.

Depends on the groups/topics data model and events API (sibling
blocker issues) existing first, since authz here is "may identity X
subscribe to topic Y," which needs topics to exist.

This is one of several sibling blocker issues spun out from the
admin-UI grill (groups/topics, events API, causal-tracing parent map,
projections API, `client-sdk` crate, metrics-as-events convention,
minimal admin-scoped authz) — these may get consolidated as that grill
continues.

## Relevant files

- `vision.md` (Authentication and authorization) — full identity/authz
  design plus the minimal-implementation addendum this issue resolved.
- `vision.md` (Observability section) — the specific
  admin-scoped-identity claim this issue is about.
- `issues/issue-019f68f4-...-publish-path-abuse-mitigation.md` — the
  larger, still-deferred live-revocation/anomaly-detection concern
  this issue deliberately doesn't solve.
- `issues/deferred/deferred-01a23f93-...-topic-auto-create-plugin-verdicts.md`
  — partly deferred on this issue. An RBAC verdict on topic auto-create
  runs at Gate 2, so it needs the actor inside the logged bytes. That
  conflicts with authz as a layer above the SDK that is not replicated.

## Next steps

Design work is done (see Grill Log) — remaining work is
implementation, not further grilling.

- **Gate `events.evict_immediately` (topic `es.evict`) behind an
  elevated role.** Handed over from
  `issue-01a21b94-...-reserved-kind-authorization.md` (2026-11-29).
  Today any client can publish it through `POST /events/v1/{group}`
  or a `/ws/v1` `publish`, and that issue leaves it open because no
  roles exist yet. That issue added an optional event-kind allow-list
  on publishing (ADR 0009), whose default `*` allows every kind, the
  five cluster-internal kinds included; an operator narrows it to
  refuse them. When this issue lands, give `es.evict` an accepted-role
  list for write. Which role is still to be decided here.
- **Layering (user direction, 2026-11-29):** authorization should be a
  separate layer that wraps the SDK. That layer attaches a
  `SecurityContext` to each request and does the gatekeeping; the SDK
  itself does not check roles. A consumer that wants the cluster wide
  open (game state, for example) leaves the authn/authz layer out.
  This fits `vision.md#authn-authz-design`: the SDK can still define
  the `SecurityContext` type, while the wrapper layer is what accepts
  and enforces it.
- **Bypassing consensus on one write may need its own permission.**
  Handed over from
  `issue-01a22ad3-...-per-write-consensus-bypass-opt-out.md`
  (2026-12-07). A projection type with `consensus: optional` lets each
  write ask to bypass consensus with the request header
  `es-consensus: bypass`
  (`docs/adr/0023-optional-consensus-lets-each-write-choose.md`).
  Today anyone who can write to such a type can bypass consensus on
  any write to it. Decide here whether asking for a bypass should
  need a permission beyond write access to the type.

## Grill Log

### 2026-07-17

- Q: Where does identity verification happen, and how is the signer
  key managed? — A: An `api`-level Axum middleware layer validates a
  bearer token and attaches a resolved identity to the request before
  any handler runs. Signer-key management (rotation, a real protocol
  talking to an authz provider) is a real, acknowledged future need,
  but explicitly out of scope for this ticket — not a separate tracked
  issue, since it's just a future evolution of the same trait
  described below, not a new architectural fork.
- Q: `event-sorcerer-sdk` calls the resolution trait itself (raw
  bearer token in, decision made inside the core), or does `api`
  resolve first and hand the core an already-resolved value? — A: The
  core calls the trait itself, but the resolved *value* — not the raw
  token — is what gets threaded through the rest of the call stack:
  `event-sorcerer-sdk` defines a `SecurityContext` type and depends on
  an injected `fn(bearer_token) -> SecurityContext` trait; `api`
  supplies the concrete implementation. Resolving once per request and
  threading the single resolved value through avoids a real hazard —
  re-resolving partway through a call stack risks two calls
  disagreeing if the underlying mapping changes in between. `api`'s
  initial implementation is a dumb, literal `bearer-token -> roles` map
  loaded from a YAML file for development purposes. `SecurityContext`
  wraps the roles (not a bare `Vec<Role>` directly) specifically so the
  type isn't married to that shape once something richer is needed.
  This is a third instance of the pluggable native-callback pattern
  already used for in-process projectors and the current-health
  projector (which lives in `event-sorcerer-sdk-metrics`, not `api`).
- Q: What's the minimal topic-level RBAC check shape? — A: A topic's
  RBAC (already established as entity data in its own Atomic-tier
  metadata) is a flat set of opaque accepted-role strings per action
  (read/write/delete); `SecurityContext` is a flat set of opaque role
  strings; the check is a plain set-intersection. Considered and set
  aside for now: a structured, wildcard-matching
  `{topic-id}:{entity-id}:{perms}` scheme supporting entity-level
  scoping — genuinely useful later (e.g. "read only your own
  inventory record" for a projection type), but nothing needs that
  granularity yet, and localizing RBAC to the topic's own metadata
  (rather than encoding it into every issued role) keeps "who has
  access to topic X" answerable in one place. Not a dead end — richer
  matching could layer on top of the same mechanism later.
- Q: Is live revocation-checking needed now? — A: No — a request's
  roles are already freshly resolved every time (no caching across
  requests), which covers "an operator changed the YAML file" for
  free. Actually revoking a specific identity mid-session (not just
  waiting for natural token expiry) is the larger,
  already-deferred anomaly-detection/revocation concern
  (`issue-019f68f4-...-publish-path-abuse-mitigation.md`), not
  something this narrow issue needs to solve.
- Q: Is this mechanism general, or admin-route-specific? — A: General
  — any topic can carry an accepted-role list, checked the same way
  for any publish/subscribe/projection-write. "Admin-scoped" is this
  same mechanism exercised for the metrics/health topics specifically
  (their accepted-role lists just require an `admin` role), not a
  special-cased bolt-on — matching `vision.md`'s own framing.

Recorded in `vision.md`'s Authentication and authorization section.
This closes out `minimal-admin-scoped-authz`'s design work — the last
of the original chain of blockers spun out from grilling
`resolved-019f3da9` (implement admin UI).

### 2026-09-03

- Thread handed over from
  `issue-019f6761-...-causal-tracing-links.md`'s grill, **narrower than
  it first looked.** An earlier form of that design gated provenance
  entries behind a `replicate` scope; that collapsed, because an
  **Event apprentice** pushing its own copy upstream and a replicator
  forwarding a third party's are the same operation (`vision.md#upstream-never-dials`:
  "both are just the clinic acting as an ordinary outbound client
  of the upstream"). There is no publisher class to gate on, so
  provenance falls under ordinary per-topic publish authz.
- What survives for this issue: whether a topic can be **configured to
  refuse client-supplied provenance outright**, for an operator who
  would rather store nothing unverifiable.
- Scope assumption now recorded in `vision.md`: the provenance design
  presumes group-to-group mutual authn/authz will be settled before
  real adoption, and deliberately is *not* built to stay trustworthy
  against anonymous peers pushing into mirror topics. Open question
  `4d36` is correspondingly narrowed — not "can anyone forge
  provenance" but "does an authenticated group's claim about another
  group's position need signing on top of that."
