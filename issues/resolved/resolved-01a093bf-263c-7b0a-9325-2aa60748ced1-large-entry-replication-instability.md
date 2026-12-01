# Large entries destabilize replication (peer RPC is JSON; openraft cancels slow appends)

## Context

Found while adding a large-bundle regression test for
`resolved-019f8c19-...-event-bundle-mechanism.md`'s increment one. A bundle
past roughly half a megabyte cannot be published to a healthy 3-node
group: the write returns 503 "not the leader" or never returns at all,
with no kill and no fault injected.

**Pre-existing, newly reachable.** Nothing here is caused by the bundle
work. Before it, an entry's payload was a toy string (`b"hello"`), so no
entry was ever large enough to hit this. Now a client chooses the
payload, so the ceiling is a real operational limit — and notably it
sits *below* anything `--max-bundle-bytes` would sensibly be set to,
which makes that flag's documented meaning misleading in practice.

## Measured, not assumed

Single node (no replication), via `submit_bundle` on a bootstrapped
one-member group:

| payload | commit time |
| ------- | ----------- |
| 64 KiB  | 26 ms       |
| 256 KiB | 92 ms       |
| 1 MiB   | 367 ms      |
| 3 MiB   | 1.18 s      |

Three nodes is where it breaks:

- **128 KiB** — replicates and converges normally.
- **640 KiB** — the `POST` comes back **503 "not the leader; forward
  to: …"**, naming a *different* node than the one that was leader
  moments earlier. Leadership moved with no kill and no partition.
- **1 MiB** — the `POST` never returns at all within 30 s.

JSON cost of a `Vec<u8>` payload, measured directly with `serde_json`:

| payload | as JSON  | ratio | encode | decode |
| ------- | -------- | ----- | ------ | ------ |
| 128 KiB | 512 KiB  | 4.0x  | 19 ms  | 12 ms  |
| 1 MiB   | 4 MiB    | 4.0x  | 131 ms | 97 ms  |
| 3 MiB   | 12 MiB   | 4.0x  | 396 ms | 292 ms |

The single-node commit times above include the same JSON cost, because
the raft log on disk also stores each entry as serde_json.

### Grill experiment, 2026-11-26

Three nodes over real HTTP, one `POST` per cell, debug build, one run
per cell (indicative only). "hb" is `heartbeat_interval` in ms. ✗ means
the write hung for 30 s or returned 503.

| payload | JSON, hb 100 (current) | JSON, hb 50 (openraft default) | JSON, hb 500 | base64, hb 100 | base64, hb 500 |
| ------- | ------ | ------ | ------ | ------ | ------ |
| 256 KiB | 194 ms | ✗      | 212 ms | 53 ms  | 58 ms  |
| 640 KiB | ✗      | ✗      | 483 ms | 135 ms | 128 ms |
| 1 MiB   | ✗      | ✗      | 760 ms | 242 ms | 221 ms |
| 3 MiB   | ✗      | ✗      | ✗      | ✗      | 648 ms |

At 512 KiB to 1 MiB with the current settings the raft term did not
change: the write hung without any election.

## Mechanism (corrected by the grill)

The original write-up blamed short election timeouts. That was mostly
wrong.

1. **openraft cancels every `append_entries` call after
   `heartbeat_interval`.** In openraft 0.9.24 the replication task wraps
   each call in a timeout of `heartbeat_interval` (100 ms here). A
   timeout is not retried with backoff. On the next heartbeat tick the
   leader sends the same unacknowledged entry again, and that call is
   cancelled too. An entry that takes longer than `heartbeat_interval`
   to encode, send, decode and append is therefore retried forever.
   That is the "never returns" case.
2. **Elections are a side effect.** A follower resets its election timer
   only when a complete request reaches its raft engine. If no attempt
   ever arrives whole, the follower calls an election, and the client
   sees the 503.
3. **JSON makes every entry slow.** `send_rpc` in `network.rs` sends
   `.json(&req)`, and serde_json renders `AppRequest.message: Vec<u8>`
   as an array of decimal numbers: 4x the size, about 100 ms per MiB to
   encode and the same to decode.
4. **Our timeouts are not short.** openraft's defaults are 50 / 150 /
   300 ms. Ours are 100 / 300 / 600, twice openraft's. The comment in
   `EventSorcererNode::new` that calls them "Shortened from openraft's
   defaults" is wrong.

No openraft setting limits bytes per RPC, and none can split one entry.
`max_payload_entries` counts entries. `heartbeat_interval` is both the
heartbeat period and the per-call time limit, and 0.9.24 cannot set them
separately. So any fixed `heartbeat_interval` implies some largest entry
that can replicate.

## Decided fix

See the grill log below for the reasoning, and
`docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md` for
the wire format decision.

1. **Append RPC framing.** The body is a **digest**, encoded with
   bincode 1.3.3 (fixed-width little-endian integers, through serde),
   that holds the vote, `prev_log_id`, `leader_commit`, and for each
   entry its log id, kind and payload length. Each entry's payload
   follows as a length-delimited part with its own `Content-Type` and
   `Content-Length`. A bundle payload is the multipart MIME message
   exactly as stored in `AppRequest.message`. The follower slices parts
   out of the request body without copying.
2. **`AppRequest.message` becomes `bytes::Bytes`,** so the bytes can be
   shared from the request body into the log entry without a copy.
3. **The raft log on disk splits the same way.** Entry metadata goes in
   one column and the raw payload in a separate BLOB column, so the
   payload never passes through serde on disk either. No migration: the
   project is pre-release, so existing logs are wiped.
4. **Snapshot RPC framing.** `InstallSnapshotRequest` uses the same
   framing: a digest of the snapshot metadata, then the chunk as one raw
   part. The snapshot *contents* (the whole event store as JSON) are out
   of scope; see the follow-up issue below.
5. **The vote RPC stays JSON.** It is small and carries no payload.
6. **`--max-bundle-bytes` gets a default.** After the encoding change,
   measure the largest bundle that replicates on a 3-node release build,
   and set the default to about a quarter of that, rounded. The flag's
   docs explain that `heartbeat_interval` sets the ceiling. An oversized
   bundle then gets a clean Gate 1 rejection instead of a write that
   hangs.
7. **Correct the `node.rs` timeout comment.** The timeouts stay
   hardcoded.
8. **Regression test** in `api/tests/cluster.rs` at 1 MiB and 3 MiB. If
   the measured ceiling is below 3 MiB, test at or under the new default
   instead, and replace the comment that explains the 128 KiB limit.

## Out of scope, filed separately

- `resolved/resolved-01a21b92-7472-768d-af12-07e626c06a5c-snapshot-contents-format.md`
  — snapshot contents are the whole event store as one JSON document.
- `issue-01a21b92-7476-7287-9f18-a4993c261f53-operator-set-raft-timeouts.md`
  — timeouts set by the operator rather than hardcoded.

This fix also resolves
`resolved-01a210ce-4f49-7406-8148-8c86f0b91acc-raft-log-json-payload-encoding.md`
(JSON number arrays in the raft log and on the wire). Its migration
concern does not apply, because no migration is needed.

## Relevant files

- `event-sorcerer-sdk/src/network.rs` — `send_rpc`, `.json(&req)` on the
  peer RPC path; ignores openraft's `RPCOption`.
- `event-sorcerer-sdk/src/routes.rs` — the `Json<…>` extractors for
  append, vote and snapshot.
- `event-sorcerer-sdk/src/types.rs` — `AppRequest { message: Vec<u8> }`.
- `event-sorcerer-sdk/src/storage/log.rs` — `es_raft_log` table; entries
  stored with serde_json.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — `build_snapshot`.
- `event-sorcerer-sdk/src/node.rs` — the hardcoded `Config` timeouts and
  the wrong comment.
- `api/src/cli.rs` — `--max-bundle-bytes`.
- `api/tests/cluster.rs` — the 128 KiB test and the comment explaining
  why it is not larger.
- `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` — where this
  surfaced.

## Grill Log

### 2026-11-26

- Q: Do existing on-disk logs need a migration or a dual-format reader if the entry encoding changes? — A: No. The project is pre-release; wipe logs and start over.
- Q: What should the peer encoding optimise for? — A: Parse speed, avoiding copies, avoiding branches, simplicity, and debuggability (the motivation behind a MIME/HTTP-header proposal).
- Q: What shape should the peer RPC take? — A: A binary digest (vote, prev_log_id, leader_commit, and per entry its log_id and payload length) followed by each entry's payload as a length-delimited part that carries its own `Content-Type`/`Content-Length`. The payload is the bundle's multipart MIME bytes, unchanged from the client POST through the raft log, the wire, and the follower's disk. JSON is rejected because it is slow to parse and to generate, not only because of its size.
- Q: Which encoding for the digest? — A: bincode-family, with fixed-width little-endian integers, which are native on amd64 and arm64, so a decode is a plain load. postcard is rejected because LEB128 varints add a branch per byte. bincode 1.x is unmaintained (RUSTSEC-2025-0141), so take it through the user's nqaf fork collection, or use wincode if it handles openraft's serde-only types (being checked).
- Q: bincode 1.3.3, wincode, or a hand-rolled fixed layout? — A: bincode 1.3.3 from crates.io, unchanged, through serde. nqaf carries only changes to crates, so it is not needed for an unchanged dependency. wincode has no serde bridge, so openraft's types would need mirror structs. If we ever need wincode with serde support, take wincode through nqaf then. Recorded in `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`.
- Q: Snapshots also travel through JSON twice: the contents are the whole event store as JSON, and the RPC wraps that in JSON again. What is in scope? — A: In this fix, the snapshot RPC uses the same framing (a digest of the snapshot metadata, then the chunk as one raw part). The snapshot contents format goes to a separate issue. The vote RPC stays JSON: it is small and carries no payload.
- Q: What default should `--max-bundle-bytes` have? — A: A fixed default set from a measurement: about a quarter of the measured 3-node ceiling on a release build, rounded. The flag's docs explain that `heartbeat_interval` sets the ceiling. The timeouts stay hardcoded, operator-set timeouts get their own issue, and the wrong `node.rs` comment is corrected.
