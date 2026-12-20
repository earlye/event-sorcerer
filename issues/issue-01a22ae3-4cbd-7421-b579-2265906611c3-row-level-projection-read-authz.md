# Row-level read authorization for projections

## Context

This came up on 2026-11-29 while grilling
`issues/resolved/resolved-019f6c82-...-topic-projection-unification-consequences.md`
(consequence #3, subscribing to a projection type).

A projection holds every patient in a health
system, and a client represents one clinic. The clinic may see only its
own patients. In a real medical-history platform, HIPAA would make
that an authorization requirement, not a convenience.

That makes it **authz, not filtering**. vision.md df4b says that
filtering runs after the security layer, over the redacted view, so a
`?query=` filter only narrows what the client asks for. It is never a
boundary. vision.md designs **field**-level read masks, which are
carried in the JWT (vision.md:2536-2548@840631dfed67). Nothing yet designs
**row**-level (per-entity) read authz for projection reads or
projection subscriptions.

Decision: this belongs with RBAC. RBAC is implemented as
optional middleware, so a deployment that doesn't need authz leaves it
out and a deployment that needs RBAC includes it. That framing is
described in `issue-01a21b94-...-reserved-kind-authorization.md`
(proposed `docs/adr/0009-publish-checks-are-optional-middleware.md`),
which is on its own branch, not merged as of 2026-11-29.

Questions to settle:

- How a row-level decision applies to `GET /topics/v1/...` reads,
  collection reads, and projection subscriptions (the current rows,
  then live `upserted` / `deleted` / `left-view`).
- When a row's authz changes (the patient transfers clinics), whether
  the subscriber gets `projection-entry.left-view` or something
  distinct. Filtering and authz both remove rows from a view.
- Where the per-row decision data lives (in the row, in the token, or
  in a separate Atomic-tier projection).

## Relevant files

- `vision.md` — df4b (filter after security), field-level read masks.
- `issues/issue-019f6762-413a-7493-9bfc-371804f6053a-minimal-admin-scoped-authz.md`
  — topic-level RBAC check shape.
- `issue-01a21b94-1d8c-7472-871e-2f1233402af4-reserved-kind-authorization.md`
  — RBAC as optional middleware (branch
  `earlye/2f1233402af4/reserved-kind-authorization`).
- `issues/resolved/resolved-019f6c82-f6e7-7a22-aa95-fcd03612136d-topic-projection-unification-consequences.md`
  — where this came up.
