# Crypto-shred event data

## Context

Raised on 2026-12-04 while grilling
`issue-01a23226-50a9-7220-a3d2-0fcd0406c803-retain-raw-mime-bytes.md`.

Crypto-shredding is not needed in the foreseeable future. It will
matter if medical-record use cases materialize, which the user hopes
they will.

Today nothing is encrypted. Headers and bodies are plaintext BLOBs in
`es_events`, and a purge is a plain `DELETE` of rows. As CONTEXT.md
("Chain purge") says, an evicted event is not physically erased:
copies survive in the RAFT log until compaction, in abandoned
checkpoint staging, in checkpoint sends already running, and in free
pages.

An earlier exploratory idea: encrypt each part under its own key,
hold the key in the event's row, and have the leader generate the key
and carry it in the entry. Deleting the row then destroys the key.
See `issue-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
and `resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
(around lines 245–275).

## Interactions

- The retain-raw-mime-bytes work makes the log and the store hold the
  client's bytes verbatim. Shredding must cover those raw bytes, not
  only a parsed copy.
- If the key travels in the entry, or the entry holds plaintext, the
  plaintext or the key survives in the log until compaction. Shredding
  only helps against the log if the entry itself carries ciphertext
  and the key lives somewhere that a purge can destroy.

## Relevant files

- `event-sorcerer-sdk/src/storage/event_store.rs` — `es_events`
  schema, purge `DELETE`s (`chunk`, `chain_chunk`).
- `event-sorcerer-sdk/src/node.rs` — `submit_bundle`, where the
  leader stamps the bundle.
- `docs/adr/0008-chain-purge.md` — "Residual copies".
