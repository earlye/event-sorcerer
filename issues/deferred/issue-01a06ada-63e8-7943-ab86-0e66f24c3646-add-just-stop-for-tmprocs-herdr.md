# Add `just stop` for both dev clusters once tmprocs supports herdr

**Deferred until:** 2026-12-15. Not planned before mid-December 2026.

## Context

Hand-off from
`~/tmprocs/issues/issue-01a067af-5848-7abb-a6cb-56acf4662efe-support-herdr-alongside-tmux.md`.

tmprocs is gaining a herdr arm. When it runs under herdr (`HERDR_ENV=1`)
it creates one herdr tab per proc in the current workspace, records them
under `~/.local/state/tmprocs/<cwd-slug>/`, and **exits** — it is no
longer a blocking dashboard, and there is no `q` to stop everything.
Teardown moves to a new `tmprocs stop` subcommand.

Both run recipes are affected (`justfile:1-5@840631dfed67`):

```just
run:
    cd dev-cluster && tmprocs

run-single:
    cd dev-single && tmprocs
```

## What needs to change

- Add `stop` and `stop-single` recipes running `tmprocs stop` from
  `dev-cluster` and `dev-single` respectively.
- The state is keyed by **cwd**, so `dev-cluster` and `dev-single` get
  separate state directories and can be started and stopped
  independently. Each stop recipe must `cd` to the same directory its run
  recipe uses, or it will find nothing.
- Under tmux nothing changes: `tmprocs` still blocks and `q` still tears
  down. Recipe changes must not assume herdr.

## Caveat

`tmprocs stop` is the only reaper on the herdr arm — closing a tab or the
workspace kills the wrapper but not the child's process group. Deliberate
trade-off, recorded in the tmprocs issue and `~/tmprocs/docs/adr/0001-*`.

## Blocked by

- tmprocs issue `01a067af-5848-7abb-a6cb-56acf4662efe` — nothing to call
  until `tmprocs stop` exists.

## Relevant files

- `justfile:1-5@840631dfed67` — `run` and `run-single`.
- `dev-cluster/tmprocs.yml` — the cluster proc list.
- `dev-single/` — the single-node equivalent.
