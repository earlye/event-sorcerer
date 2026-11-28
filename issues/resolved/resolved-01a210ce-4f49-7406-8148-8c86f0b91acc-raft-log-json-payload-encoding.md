# Raft log and replication encode event payloads as JSON number arrays

## Context

Split out of `issues/issue-01a08ebe-eea3-7d74-9f1a-31a16f9d4ca6-zero-copy-event-payload-path.md`
with the user's approval, while that issue was being worked.

The openraft entry data is `AppRequest { message: Vec<u8> }`. The log
store and the replication path both serialize entries with serde_json,
and serde_json writes a `Vec<u8>` as an array of decimal numbers
(`[123,34,...]`). As a result:

- each payload grows roughly 2-4x, both on disk in the raft log and on
  the wire during replication;
- every log read rebuilds the payload from that number array.

Nobody has measured the cost yet.

Fixing it changes the stored log format, so the fix needs a migration
or compatibility plan for existing logs.

Related: `issues/resolved/resolved-01a093bf-263c-7b0a-9325-2aa60748ced1-large-entry-replication-instability.md`
(peer RPC is JSON; large entries destabilize replication). The two
issues overlap on the replication wire format.

## Relevant files

- `event-sorcerer-sdk/src/types.rs AppRequest :74-77@c0ad508`: `AppRequest { message: Vec<u8> }`,
  the openraft entry data.
- `storage/log.rs append_entries() :261@c0ad508`: the log store writes `serde_json::to_vec(&entry)`
  as a blob.
- `storage/log.rs query_entries() :133@c0ad508`: it reads the entry back with `serde_json::from_slice`.
- `network.rs send_rpc() :76-95@c0ad508`: replication sends `.json(&req)`.
- `routes.rs append() :35-39@c0ad508`: replication receives `Json<AppendEntriesRequest<TypeConfig>>`.

(The file/line references come from the zero-copy session's analysis.
Check them against the current tree before relying on them.)
