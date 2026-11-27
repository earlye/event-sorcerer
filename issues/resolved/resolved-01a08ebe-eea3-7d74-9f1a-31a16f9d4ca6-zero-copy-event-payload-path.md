# Zero-copy event payload path (bundle parse → storage bind)

## Context

Surfaced while implementing `resolved-019f8c19-...-event-bundle-mechanism.md`'s
first increment (the bundle MIME codec). Deliberately deferred: this is
an optimization, not a correctness gap.

A published event's payload bytes currently get copied more than once
on their way from the wire into storage, and again on every replica's
apply. Two independent causes, tracked together because **the win only
materializes if the whole path avoids copies** — fixing either alone
leaves a copy in the middle and buys close to nothing.

## Cause 1: `turso_core::Value::Blob` takes an owned `Vec<u8>`

`state_machine.rs`'s insert binds `turso_core::Value::Blob(bytes)`,
which requires ownership, so every event body must be materialized as
its own `Vec<u8>` at the bind point even when the bytes already exist
contiguously inside the log entry being applied.

Not verified whether this is essential to turso's value model or merely
the shape of its current API — that's the first question to answer. If a
borrowing or `Cow`-style blob variant is feasible, this is a good
**NQAF** candidate against `earlye-forks/turso` (`standards.md`),
consistent with the project's existing practice of patching the fork
rather than working around it.

## Cause 2: no borrowing MIME parse

Surveyed while choosing the bundle codec (all findings verified against
the crates, not assumed):

- **`multer` 3.1.0** — copies twice. `StreamBuffer::poll_stream`
  unconditionally does `self.buf.extend_from_slice(&data)`
  (`multer@3.1.0:src/buffer.rs:48`), so the whole body lands in multer's own
  `BytesMut` regardless of input; its internal slicing after that is
  zero-copy (`split_to().freeze()`), but `Field::bytes()` then builds a
  fresh `BytesMut` and copies each chunk in again
  (`multer@3.1.0:src/field.rs:125-130`). `.chunk()` can dodge the second copy only
  when the field happens to be contiguous.
- **`mailparse`** — headers borrow from the input; `get_body_raw()`
  allocates.
- **`mail-parser`** — `Cow`-based and genuinely zero-copy where no
  transfer-decoding is needed, but the most email-flavoured of the
  three (transfer-decoding, header unfolding, RFC 2047 words, charset
  conversion), which is a real risk for a format whose core guarantee is
  that the log holds exactly the bytes the client sent.
- **The hand-rolled codec as shipped** — also copies: `body.to_vec()`
  and owned `String` header values.

**Where it actually costs something:** Gate 1 on the leader parses a
bundle purely to validate and then throws the result away, so it
allocates every part body for nothing, on every submission. The apply
path is less affected, since Cause 1 forces an owned `Vec` at the bind
regardless.

**Shape of the fix:** `Bundle<'a>` borrowing from the input —
`Part<'a> { headers: Headers<'a>, body: &'a [u8] }` with
`Cow<'a, str>` header values, so percent-decoding and the leader's
`es-ingested-at` stamp can produce owned values without forcing
everything else to. The obstacle in the current code is only the
`Serialize`/`Deserialize` derives on `Bundle`, which are unnecessary:
`AppRequest` holds raw bytes deliberately, so `Bundle` never crosses a
serde boundary.

An **NQAF patch against `multer`** (accept `Bytes` directly rather than
a stream; stop re-copying in `.bytes()`) is a plausible alternative to
hand-rolling. Partial, though: it still would not parse the outer
message headers or recognize this project's reserved envelope media
type, so the seam stays partly ours either way.

## Why this defers cheaply

`AppRequest` carries the bundle as raw bytes, so the parsed
representation never crosses a serde boundary. It does leave `bundle/`,
though: `Bundle` is public and used by `node.rs`, `ttl.rs`,
`validate.rs`, `demux.rs` and the api integration tests, so switching
owned→borrowed touches those callers too. The change is still low-regret.

## Relevant files

- `event-sorcerer-sdk/src/bundle/mod.rs` — the codec, currently copying.
- `event-sorcerer-sdk/src/bundle/validate.rs` — Gate 1, the call site
  that allocates purely to validate.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — the
  `Value::Blob` bind.
- `standards.md` (Vendored dependency: Turso; Patching forked
  dependencies via NQAF).
- `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` — where this
  surfaced.

## Plan (settled by the 2026-11-24 grill)

The turso question is answered: turso copies blobs internally regardless
of ownership, so the owned `Vec` at the bind stays, and the turso-side
saving is tracked in earlye/nqaf.

1. Apply path: build `StoredEvent` by moving the body and headers, and
   bind by move in `event_store.rs`, removing both clones.
2. Parser: `Bundle<'a>`, `Part<'a>` with `body: Cow<'a, [u8]>`, and
   `Headers<'a>` with `Cow<'a, str>` names and values. Drop the unused
   serde derives on `Bundle` and `Part`; keep `Headers` serializing to
   exactly the same JSON for the `events.headers` column.
3. When a header name is lowercased, log `tracing::warn!` along the lines
   of `header XYZ was renamed to header xyz`. No client identity in the
   log line for now.
4. Tests: decoded bodies and unchanged header values are `Cow::Borrowed`
   and point into the input buffer; the apply path moves rather than
   clones; the rename warning fires on the leader's decode and not again
   on the re-encoded log entry. No benchmark.

## Grill Log

### 2026-11-24

Research before the grill (turso_core at `4b59a37`, read over raw GitHub):
turso copies a bound blob three times internally no matter who owns it
(`op_variable` clones the parameter into a register, `make_record`
serializes it, the btree copies the record into page cells). A borrowing
bind would save only the caller's owned `Vec`. Our apply path adds three
copies of its own: `decode`'s `to_vec()`, `part.body.clone()` into
`StoredEvent` (`demux.rs`), and `event.body.clone()` at the bind
(`event_store.rs`). The last two are pure waste. Two corrections to the
context above: `Bundle` is public and used outside `bundle/` (`node.rs`,
`ttl.rs`, `demux.rs`, `BundleValidator`, api tests), and `Headers`'
`Serialize` writes the `events.headers` column. Separately, the raft log
and replication encode `AppRequest.message: Vec<u8>` as JSON, so each
payload becomes a JSON number array.

- Q: What should this issue cover? — A: Remove the two needless body
  clones on the apply path, and make the parser borrow (`Bundle<'a>` with
  `Cow` bodies and header values) so the leader's validation stops
  allocating, accepting the public API change. File the JSON encoding of
  the raft log and the turso `op_variable` clone as separate issues.
  (Filed: `issues/resolved/resolved-01a210ce-4f49-7406-8148-8c86f0b91acc-raft-log-json-payload-encoding.md`
  here, and `issues/issue-01a210ce-5a8a-7422-b909-9efaaf498bbd-turso-op-variable-clones-params.md`
  in earlye/nqaf.)
- Q: Borrowing hand-rolled parser, or an NQAF-patched `multer`? — A: Keep
  the hand-rolled codec and make it borrow. Bodies become `Cow<'a, [u8]>`
  (borrowed when parsed from the wire, owned when built from scratch, as
  in TTL chunking and tests), and header names and values become
  `Cow<'a, str>`, owned only when lowercasing, percent-decoding, lossy
  UTF-8 replacement, or the leader's stamp has to produce a new value.
  `multer` would still leave the outer headers and the reserved envelope
  media type to us, and it would add a dependency and a fork.
- Addendum (user): when the parser lowercases a header name that wasn't
  lowercase, it logs a warning such as `header XYZ was renamed to header
  xyz` (via `tracing::warn!`), so that clients sending uppercase names can
  be found. The leader re-encodes the stamped bundle with lowercase names
  (`node.rs`, `bundle::encode`), so replicas decoding the log will not
  repeat the warning; it fires once per submission, on the leader.
- Q: How do we prove the copies are gone? — A: Unit tests that assert
  borrowing (`Cow::Borrowed`, pointers inside the input buffer) and that
  the apply path moves instead of cloning. No criterion benchmark. A
  request span to put client identity in the warning was offered and not
  taken.

---

_On 2026-11-25, after this issue was resolved, its citations were
converted to anchors and sha-pinned line numbers (see
`standards.md#cite-by-anchor-not-line`). The conversion is tracked in
`issues/resolved/resolved-01a0ab3e-6955-77a1-83c0-64c535e21d69-citations-by-anchor-not-line.md`._
