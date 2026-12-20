# Crypto-shred event data

## Context

Raised on 2026-12-04 while grilling
`resolved/resolved-01a23226-50a9-7220-a3d2-0fcd0406c803-retain-raw-mime-bytes.md`.

Crypto-shredding is not needed in the foreseeable future. It will
matter if medical-record use cases materialize.

Today nothing is encrypted. Each bundle's bytes, as logged, are a
plaintext BLOB in `es_bundles`, and each `es_events` row points into
them by byte range and keeps its parsed headers as plaintext JSON. A
purge overwrites the event's range with a fixed byte and then deletes
its row, in one transaction (ADR 0016, and **Shred** in CONTEXT.md).
That overwrite gives the same guarantee as a `DELETE`: as CONTEXT.md
("Chain purge" and "Shred") says, an evicted event is not physically
erased. Copies survive in the RAFT log until compaction, in abandoned
checkpoint staging, in checkpoint sends already running, in the WAL
and in free pages.

An earlier exploratory idea: encrypt each part under its own key,
hold the key in the event's row, and have the leader generate the key
and carry it in the entry. Deleting the row then destroys the key.
See `resolved-01a09fd3-9df9-7109-8171-d366f0da3aff-file-backed-bundle-storage.md`
and, in `resolved/resolved-019f8c19-dfbe-7a50-b394-04f832426f67-event-bundle-mechanism.md`
under "Decided design", the paragraph that begins "The retention
objection has an answer".

## Interactions

- The retain-raw-mime-bytes work makes the log and the store hold the
  client's bytes verbatim. Crypto-shredding must cover those raw
  bytes, not only a parsed copy, and the parsed `headers` JSON too.
- If the key travels in the entry, or the entry holds plaintext, the
  plaintext or the key survives in the log until compaction.
  Crypto-shredding only helps against the log if the entry itself
  carries ciphertext and the key lives somewhere that a purge can
  destroy.

## Relevant files

- `event-sorcerer-sdk/src/storage/event_store.rs` — `es_bundles` and
  `es_events` schema, and the purges that shred (`chunk`,
  `chain_chunk`).
- `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`.
- `event-sorcerer-sdk/src/node.rs` — `submit_decoded`, where the
  leader prepends its stamps to a client's bytes, and
  `submit_bundle`, for bundles that the cluster builds.
- `docs/adr/0008-chain-purge.md` — "Residual copies".
