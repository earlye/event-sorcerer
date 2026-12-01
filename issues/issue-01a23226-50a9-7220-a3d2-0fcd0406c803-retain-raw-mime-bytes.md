# Raw MIME bytes are not retained after apply

## Context

Raised on 2026-11-30 while grilling
`issue-01a21b92-7472-768d-af12-07e626c06a5c-snapshot-contents-format.md`.

`demux::apply_bundle` parses each bundle into events and stores, per
event, its headers as a JSON-encoded ordered list of pairs plus its
body. The module doc of `event-sorcerer-sdk/src/storage/state_machine.rs`
(lines 5-8) says that nothing retains the raw multipart message after
apply, because the RAFT log already holds the stamped bundle. The log's
copy disappears when the log is compacted.

Rendering a stored event back to MIME keeps header order, duplicates,
names and the body bytes, but loses the original whitespace and line
folding. The user considers losing the raw bytes likely unintended:
events should be able to hold arbitrary data and formatting.

ADR 0011 streams checkpoints as rendered MIME documents and does not
depend on this issue. If raw bytes are retained, a checkpoint could
send them verbatim instead of rendering them.

Open questions:

- Retain the raw bytes per part, per bundle, or both?
- How does this interact with
  `issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`,
  which proposes storing bundle bytes as files?
- What does crypto-shredding or purge do to retained raw bytes?

## Relevant files

- `event-sorcerer-sdk/src/storage/demux.rs` — `apply_bundle`,
  `store_event`.
- `event-sorcerer-sdk/src/storage/event_store.rs` — `StoredEvent`,
  `es_events` schema.
