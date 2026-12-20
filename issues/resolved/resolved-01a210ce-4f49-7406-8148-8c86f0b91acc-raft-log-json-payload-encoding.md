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

- `event-sorcerer-sdk/src/types.rs AppRequest`: `AppRequest { message: Vec<u8> }`,
  the openraft entry data.
- `storage/log.rs append_entries()`: the log store writes `serde_json::to_vec(&entry)`
  as a blob.
- `storage/log.rs query_entries()`: it reads the entry back with `serde_json::from_slice`.
- `network.rs send_rpc()`: replication sends `.json(&req)`.
- `routes.rs append()`: replication receives `Json<AppendEntriesRequest<TypeConfig>>`.

(The file/line references come from the zero-copy session's analysis.
Check them against the current tree before relying on them.)

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
