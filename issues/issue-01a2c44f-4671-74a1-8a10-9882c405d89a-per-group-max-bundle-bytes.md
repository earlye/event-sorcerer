# Replace `--max-bundle-bytes` with per-group configuration

## Context

Raised on 2026-12-29 during the grill of
`resolved/resolved-01a22ac8-a7e8-77f5-846f-4ff5e9704d93-raft-timeouts-as-group-configuration.md`.

`--max-bundle-bytes` is one flag for the whole process, and its value applies to
every group that the process serves. The user wants it to be group configuration
instead, set per group.

The reason: the groups in one process can have very different network links. For
example, group A may replicate over a high-speed connection while group B
replicates over a slow one. Settings that depend on the speed of the link, such as
the RAFT timeouts and the bundle size limit, therefore need to be per group.

The raft-timeouts issue already makes the *default* limit (the one in force when
the flag is not given) follow each group's effective heartbeat interval. An
explicit `--max-bundle-bytes` still applies to every group. This issue is about
replacing the flag itself.

## Relevant files

- `api/src/cli.rs:220@07a7335` — the flag.
- `api/src/cli.rs:469@07a7335` — the default, scaled by the heartbeat interval.
- `api/src/main.rs:55@07a7335` — each node's Gate 1 limit (`SubmissionLimits`).
- `api/src/routes/events.rs:95@07a7335` — the HTTP body limit.
- `api/src/routes/mod.rs:216@07a7335` — the router takes one limit for all groups.
- `api/src/routes/ws.rs:501@07a7335` — the `/ws/v1` limit.
