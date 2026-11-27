# Large entries destabilize replication (peer RPC is JSON; election timeouts are short)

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

So the write path itself is fine. Three nodes is where it breaks:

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

## Mechanism

Two things compound:

1. **The peer RPC encodes entries as JSON.** `network.rs send_rpc() :91@5e65538` sends
   `.json(&req)`, and `AppRequest.message` is a `Vec<u8>`, which
   `serde_json` renders as a decimal array — about 4 bytes on the wire
   per payload byte, plus the encode/decode cost above, paid once per
   follower per attempt.
2. **The election timeouts are deliberately short.**
   `EventSorcererNode::new` sets `heartbeat_interval: 100`,
   `election_timeout_min: 300`, `election_timeout_max: 600`, with the
   comment "Shortened from openraft's defaults so the dev/test cluster
   converges and re-elects quickly." openraft's own defaults are several
   times larger.

Replicating one large entry therefore occupies the leader long enough
that a follower's election timer expires mid-flight, and the resulting
election costs the in-progress write. Larger entries make the window
worse, which is why 640 KiB churns and 1 MiB simply never settles.

## Not fixed here, and not worked around

The bundle-mechanism branch scoped its regression test to 128 KiB and
documented the ceiling in a comment rather than tuning consensus
parameters to make a test pass. Raising the timeouts to get a green test
would trade a visible failure for an invisible one.

## Candidate directions, none decided

- **A non-JSON peer encoding.** The 4x expansion and the per-entry
  encode/decode cost both come from rendering opaque bytes as a decimal
  array. A binary codec for the peer RPC removes most of it and is
  probably the highest-value change; it touches only `network.rs` and
  `routes.rs`, since the log entry itself already holds raw bytes.
- **Timeout configuration.** The current values are a dev-convenience
  choice hardcoded in the constructor. They plausibly want to be
  operator-set, with production defaults closer to openraft's, and the
  short values confined to the dev cluster.
- **Bounding entry size on purpose.** If a group's timeouts imply a
  maximum workable entry size, `--max-bundle-bytes` could default to
  something derived from them rather than to "no limit", so the failure
  is a clean Gate 1 rejection instead of a stalled write.
- **openraft's own knobs** (`max_payload_entries`, replication
  chunking, snapshot thresholds) have not been examined and may address
  part of this without a wire change.

## Relevant files

- `event-sorcerer-sdk/src/network.rs` — `.json(&req)` on the peer RPC
  path.
- `event-sorcerer-sdk/src/routes.rs` — the `Json<AppendEntriesRequest>`
  extractors on the receiving side.
- `event-sorcerer-sdk/src/node.rs` — the hardcoded `Config` timeouts.
- `api/src/cli.rs` — `--max-bundle-bytes`, whose documented "no limit"
  is bounded in practice by this.
- `api/tests/cluster.rs` — the 128 KiB test and the comment explaining
  why it is not larger.
- `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` — where this
  surfaced.

## Next steps

- Establish whether the instability is genuinely the election window by
  testing the same payload sizes against openraft's default timeouts;
  that decides whether the wire encoding or the tuning is the primary
  lever.
- Only then pick between a binary peer encoding and operator-set
  timeouts — doing the tuning first would mask how much the encoding
  costs.

## Grill Log

### 2026-11-26

- Q: Do existing on-disk logs need a migration or a dual-format reader if the entry encoding changes? — A: No. The project is pre-release; wipe logs and start over.
- Q: What should the peer encoding optimise for? — A: Parse speed, avoiding copies, avoiding branches, simplicity, and debuggability (the motivation behind a MIME/HTTP-header proposal).
- Q: What shape should the peer RPC take? — A: A binary digest (vote, prev_log_id, leader_commit, and per entry its log_id and payload length) followed by each entry's payload as a length-delimited part that carries its own `Content-Type`/`Content-Length`. The payload is the bundle's multipart MIME bytes, unchanged from the client POST through the raft log, the wire, and the follower's disk. JSON is rejected because it is slow to parse and to generate, not only because of its size.
- Q: Which encoding for the digest? — A: bincode-family, with fixed-width little-endian integers, which are native on amd64 and arm64, so a decode is a plain load. postcard is rejected because LEB128 varints add a branch per byte. bincode 1.x is unmaintained (RUSTSEC-2025-0141), so take it through the user's nqaf fork collection, or use wincode if it handles openraft's serde-only types (being checked).
- Q: bincode 1.3.3, wincode, or a hand-rolled fixed layout? — A: bincode 1.3.3 from crates.io, unchanged, through serde. nqaf carries only changes to crates, so it is not needed for an unchanged dependency. wincode has no serde bridge, so openraft's types would need mirror structs. If we ever need wincode with serde support, take wincode through nqaf then. Recorded in `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`.
- Q: Snapshots also travel through JSON twice: the contents are the whole event store as JSON, and the RPC wraps that in JSON again. What is in scope? — A: In this fix, the snapshot RPC uses the same framing (a digest of the snapshot metadata, then the chunk as one raw part). The snapshot contents format goes to a separate issue. The vote RPC stays JSON: it is small and carries no payload.
