# Two ADRs share the number 0008

## Context

`docs/adr/` on `main` has two ADRs numbered 0008:

- `docs/adr/0008-chain-purge.md`
- `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`

Every other number from 0001 to 0014 is used once. (0014,
`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`,
is added by PR 46.)

A citation that gives the full file name is unambiguous. A plain-text
citation such as "ADR 0008" is not: the reader has to work out from
context which ADR it means. For example,
`issues/issue-01a23f93-f437-7217-bb3c-642501e989a9-ttl-recalculate-existing.md`
says "ADR 0008's pattern fits", and only the link at
`issues/resolved/resolved-01a23f93-f437-7217-bb3c-642501e989a9-ttl-recalculate-existing.md:136@840631dfed67`
shows that it means the chain-purge ADR.

This was found while working on metrics-as-events-convention (PR 46). It
predates that PR.

## Citations of each ADR

Counted with `git grep` over the whole repository (code comments,
`vision.md`, `CONTEXT.md`, `standards.md`, `docs/`, `issues/` including
`issues/resolved/`) at `0346b77`. `standards.md` cites neither.

### `0008-chain-purge.md`: 17 citations (12 by file name, 5 plain)

By file name:

- `CONTEXT.md:454@840631dfed67`
- `vision.md:608@840631dfed67`
- `api/src/routes/admin.rs:498@840631dfed67`
- `event-sorcerer-sdk/src/evict.rs:10@840631dfed67`
- `event-sorcerer-sdk/src/node.rs:256@840631dfed67`
- `event-sorcerer-sdk/src/node.rs:1264@840631dfed67`
- `event-sorcerer-sdk/src/storage/demux.rs:1569@840631dfed67`
- `event-sorcerer-sdk/src/storage/demux.rs:3578@840631dfed67`
- `turso-conformance/tests/claim_recursive_cte_chain_delete.rs:3@840631dfed67`
- `issues/resolved/resolved-01a23f93-f437-7217-bb3c-642501e989a9-ttl-recalculate-existing.md:136@840631dfed67`
- `issues/resolved/resolved-01a21b94-1d86-72f3-a9f8-536c90d07587-evicted-copies-cleanup.md:95@840631dfed67`
- `issues/resolved/resolved-01a23a50-8ef4-76fa-ab0a-21a7f6b76b17-retire-client-routes.md:33@840631dfed67`

Plain "ADR 0008":

- `issues/issue-01a23f93-f437-7217-bb3c-642501e989a9-ttl-recalculate-existing.md`
  ("ADR 0008's pattern fits")
- `issues/resolved/resolved-01a21b94-1d86-72f3-a9f8-536c90d07587-evicted-copies-cleanup.md:82@840631dfed67`
  ("ADR 0008 (chain purge)")
- `issues/resolved/resolved-01a21b94-1d86-72f3-a9f8-536c90d07587-evicted-copies-cleanup.md`
  (residual-copies section)
- `issues/resolved/resolved-01a21b94-1d8c-7472-871e-2f1233402af4-reserved-kind-authorization.md`
  (the "not gated" consequence, which is in the chain-purge ADR)
- `issues/resolved/resolved-01a21b94-1d8c-7472-871e-2f1233402af4-reserved-kind-authorization.md`

### `0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`: 8 citations (6 by file name, 2 plain)

By file name:

- `docs/adr/0011-checkpoints-stream-as-mime-documents.md`
- `event-sorcerer-sdk/src/network/frame.rs`
- `event-sorcerer-sdk/src/network/frame.rs`
- `event-sorcerer-sdk/src/storage/log.rs`
- `issues/resolved/resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
- `issues/resolved/resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`

Plain "ADR 0008":

- `event-sorcerer-sdk/src/network/frame.rs`
- `issues/resolved/resolved-01a21b92-7472-768d-af12-07e626c06a5c-snapshot-contents-format.md`
  ("The large-entry fix (ADR 0008)")

## Proposed scope

- Renumber `0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md` to
  the next free number at the time of the fix. The counts above decide
  this: it has 8 citations, against 17 for the chain-purge ADR.
- Fix every link and plain-text citation of the renumbered ADR, using the
  lists above as a starting point. Re-run the grep first, because later
  work may have added citations.
- Disambiguate each plain "ADR 0008" that refers to the chain-purge ADR,
  which keeps the number. For example, write "ADR 0008 (chain purge)" or
  cite the file name.
- Optionally, add a check that fails when two ADRs share a number. One
  place for it is `.github/scripts/check-citations.sh`, which
  `just check-citations` runs (see `justfile`) and CI runs in its
  `citations` job.

## Relevant files

- `docs/adr/0008-chain-purge.md`
- `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`
- `.github/scripts/check-citations.sh`
- `justfile`

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
