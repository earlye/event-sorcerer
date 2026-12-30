//! The wire codec that `event-sorcerer-sdk` and `event-sorcerer-client-sdk` depend on: the bundle
//! format, the MIME documents of checkpoints and the WebSocket ([`document`]), Gate 1 ([`validate`]),
//! the topic control events ([`topic`]), the closed list of system event kinds ([`kinds`]) and
//! the names that the client WebSocket uses ([`socket`]).
//! It does not depend on the engine, so a thin client never compiles turso or openraft.
//! `event_sorcerer_sdk::bundle` re-exports this crate, which is how `api` uses it.
//!
//! The bundle wire format: a **bundle** is one multipart MIME message carrying 1 or more
//! events, and is applied as exactly one RAFT log entry. See
//! `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` for the design this
//! implements, and `CONTEXT.md` (Bundle, Event position) for the vocabulary.
//!
//! A bundle is a *complete* MIME message — outer headers, a blank line, then the multipart
//! body — rather than a bare body with its headers carried alongside. That matters because the
//! encoded form is what gets replicated: `AppRequest` holds these bytes verbatim, so anything
//! not inside them (the outer `es-atomic`, the leader's `es-ingested-at` stamp) would be lost
//! on the way to a follower.
//!
//! Encoding is canonical and always wraps, even for one event. Decoding is tolerant and
//! accepts an unwrapped single event, because that is what a plain `POST` of one event looks
//! like on the wire.
//!
//! A client's submission is not re-encoded. The leader prepends its stamp headers to the bytes
//! that the client sent ([`prepend_headers`]), so the log entry, and the `es_bundles` row that
//! `apply()` writes from it, keep the client's own formatting. Only bundles that the cluster
//! builds itself (TTL and evict chunks, bootstrap bundles) are encoded with [`encode`].

use std::borrow::Cow;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;

pub mod document;
pub mod duration;
pub mod kinds;
pub mod read;
pub mod socket;
pub mod topic;
pub mod validate;

/// A group's id. `event_sorcerer_sdk::types::GroupId` is the same type.
pub type GroupId = uuid::Uuid;

/// The envelope's own media type, deliberately **not** `multipart/mixed`.
///
/// A bundle's parts carry arbitrary payloads, including payloads that are themselves MIME
/// documents. If the envelope and a lone part's own `Content-Type` could both be
/// `multipart/mixed`, an unwrapped single event whose payload happens to be a MIME document
/// would be indistinguishable from a real N-part envelope on decode, and would be silently
/// torn apart into its payload's parts. `~/c3` hit exactly this (`crates/hub-proto/src/webhook.rs`)
/// and reserved a distinct token for the envelope; this does the same.
pub const ENVELOPE_MEDIA_TYPE: &str = "multipart/x-es-bundle";

/// Outer-only: bundle-at-a-time (`true`, the default) vs. event-at-a-time (`false`) validation.
/// Rejected by [`validate`] if it appears on a part — silently ignoring it would let a caller
/// believe they had set per-part atomicity.
pub const ES_ATOMIC: &str = "es-atomic";
/// Outer-only: whether the publish response reports where a `duplicate` part's stored copy sits
/// (`true`, the default) or skips that lookup and reports the bare outcome (`false`). It shapes
/// only the response, so `apply()` ignores it. Gate 1 checks its value and placement as it does
/// [`ES_ATOMIC`]'s, so that a caller who sets it on a part, or misspells a value, is told rather
/// than ignored; see [`GATE_ONE_OUTER_ONLY_HEADERS`] for why only Gate 1 does.
pub const ES_GET_DUPLICATE_POSITION: &str = "es-get-duplicate-position";
/// Outer-only: the leader's single clock reading, stamped before the bundle is parsed so the
/// replicated bytes carry it. Every replica derives per-event `observed-at` and `delete_after`
/// from this one value rather than reading its own clock, which would diverge.
pub const ES_INGESTED_AT: &str = "es-ingested-at";
/// Outer-only: the group's governing TTL as an ISO 8601 duration (`P90D`), or the text `null`
/// when the group has no ceiling. The leader always stamps it, and a bundle without it is
/// rejected: a missing value is an error, not "unlimited".
///
/// Stamped by the leader alongside [`ES_INGESTED_AT`], and for the same reason: `delete_after`
/// is computed at apply time, so every member must clamp against one value or they compute
/// different retentions for the same event and diverge. It is a *ceiling* — `effective =
/// min(requested, governing)`, a `null` TTL counting as infinity — not a flat override, so a
/// metrics topic wanting one hour under a 90-day governing TTL still gets one hour.
pub const ES_GOVERNING_TTL: &str = "es-governing-ttl";

pub const ES_EVENT_KIND: &str = "es-event-kind";
pub const ES_ID: &str = "es-id";
pub const ES_TOPIC: &str = "es-topic";
pub const ES_LINKS: &str = "es-links";
pub const ES_POSITIONS: &str = "es-positions";
pub const ES_HOP_COUNT: &str = "es-hop-count";
/// Per-event: the retention this event asks for, from ingestion, as an ISO 8601 duration
/// (`PT1H`), or the text `null` for "no request", which counts as infinity and so clamps to
/// [`ES_GOVERNING_TTL`]. Required on every event: a missing value is an error, so that a caller
/// states what it means. Gate 1 rejects it on `projection-entry.upserted` and
/// `projection-entry.deleted`: a row's lifetime comes from its projection type.
pub const ES_TTL: &str = "es-ttl";
/// Per-event, required on every `projection-entry.upserted` and `projection-entry.deleted` part:
/// the position of the source event that the write was derived from, a non-negative integer. It
/// orders writes to one entity: a write whose source index does not exceed the stored row's is a
/// no-op (`event_sorcerer_sdk::storage::projection`).
pub const ES_SOURCE_INDEX: &str = "es-source-index";
/// Per-event, required on every `projection-entry.deleted` part: the id of the source event that
/// triggered the delete, a UUID. The projector supplies it, and the delete's tombstone keeps it
/// (`event_sorcerer_sdk::storage::projection`). It is not an `es-links` entry, because a link names a local
/// event (ADR 0001). Gate 1 rejects it on `projection-entry.upserted`; other kinds ignore it.
pub const ES_DELETED_BY: &str = "es-deleted-by";
/// The [`ES_DELETED_BY`] of a tombstone that the TTL time check left: a projection TTL chunk
/// turns a live row that has passed its type's TTL into a tombstone with this value, and
/// announces it as a `projection-entry.deleted` (ADR 0018). A fixed UUID in the version 7 layout
/// with a zero timestamp, which no UUIDv7 generator produces. Gate 1 rejects a
/// `projection-entry.deleted` that carries it, so only the TTL time check produces it. Gate 1
/// does not refuse it as an `es-id`, so a client can name an event with it, but a delete that
/// names that event is then refused.
pub const ES_TTL_TIME_CHECK: &str = "00000000-0000-7000-8000-000000000000";
/// A server-set marker on stored rows, and a client request on writes to an `optional` type.
///
/// On a stored projection row or tombstone, [`ES_CONSENSUS_BYPASS`] marks a row that a write made
/// without going through the RAFT log (a **Bypassed write**,
/// `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`), and so is present
/// wherever that row is read (`GET`, `/ws/v1`, pushes, checkpoints). Absent means that the write
/// went through consensus. The server sets the marker, and never stores the header that a client
/// sent.
///
/// On a projection write to a type with `consensus: optional`, the client may send it as a
/// request: [`ES_CONSENSUS_BYPASS`] asks to bypass consensus, and [`ES_CONSENSUS_REQUIRED`], like
/// no header, asks for consensus
/// (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`). Gate 1 refuses any other value,
/// and refuses the header on the outer message and on a part that is not a projection write. The
/// publish path refuses it on a write to a type that is not `optional` in the registry that the
/// leader has applied. A type declared in the same bundle is not applied yet, so a write to it is
/// refused too.
/// `EventSorcererNode::submit_bundle` refuses it on every type.
pub const ES_CONSENSUS: &str = "es-consensus";
/// The value of [`ES_CONSENSUS`] that marks a bypassed row, or asks for a bypassed write.
pub const ES_CONSENSUS_BYPASS: &str = "bypass";
/// The value of [`ES_CONSENSUS`] that asks for a write to go through consensus. It stays in the
/// log entry, but a stored row never carries it.
pub const ES_CONSENSUS_REQUIRED: &str = "required";

/// Per-event, required on every `ack` and `nack` part: the **consumer** that sent it, a UUID of
/// any version that the client chose (CONTEXT.md, Consumer). Gate 1 rejects it on every other
/// kind. `apply()` raises the consumer's row in the reserved projection type `es.consumers` to
/// the acked event's position when it applies an `ack` that carries it
/// (`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`). The row's `es-id` is
/// the UUID in its hyphenated lowercase form, whatever form the ack used, so a read of the row
/// by id must use that form.
pub const ES_CONSUMER: &str = "es-consumer";

/// What an event is about, chosen by its publisher. A newer event with the same topic,
/// [`ES_EVENT_KIND`] and key supersedes an older one, for a subscriber that asks for batched
/// delivery. The log keeps both
/// (`docs/adr/0036-publishers-name-what-supersedes-with-es-compaction-key.md`).
pub const ES_COMPACTION_KEY: &str = "es-compaction-key";

/// The consumer that an [`ES_CONSUMER`] or `es-meta-consumer` value names, if it is a UUID.
/// Gate 1, `apply()` and the WebSocket's subscribe all parse a consumer with it, so that they
/// agree on which values name which consumer.
pub fn parse_consumer(value: &str) -> Option<uuid::Uuid> {
    uuid::Uuid::parse_str(value.trim()).ok()
}

/// Publish response only: what became of one submitted part, `applied`, `duplicate` or
/// `rejected`.
pub const ES_OUTCOME: &str = "es-outcome";
/// Publish response only: why a part was rejected, percent-encoded, since it is free text.
pub const ES_REASON: &str = "es-reason";
/// Reverse-link reads only: the link key under which a returned event links to the target.
pub const ES_LINK_KEY: &str = "es-link-key";

/// Responses and WebSocket documents only: one thing in an entry that the request's query could
/// not use as written, such as a comparison against a value of the wrong type. A response carries
/// one header per distinct warning, percent-encoded since it is free text. The query language
/// produces the text and knows no header name; `api` writes it here.
pub const ES_QUERY_WARNING: &str = "es-query-warning";

pub const CONTENT_TYPE: &str = "content-type";

/// On a topic read or a WebSocket `subscribe`: how consistent the read has to be, as one of
/// [`read::ReadMode`]'s names. Without it, the read is `local`
/// (`docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`).
pub const ES_READ_MODE: &str = "es-read-mode";
/// On a WebSocket `subscribe` with a read mode other than `local`: how long the subscription's
/// topic may be silent before the member checks the leader again, as an ISO 8601 duration.
pub const ES_READ_IDLE_CHECK: &str = "es-read-idle-check";
/// How long a read may wait for the leader check and for the member to catch up, as an ISO 8601
/// duration.
pub const ES_READ_CATCHUP_TIMEOUT: &str = "es-read-catchup-timeout";

/// Reserved for the store's own bookkeeping, which a checkpoint carries beside each event's
/// stored headers (`event_sorcerer_sdk::storage::checkpoint`). [`validate`] rejects a part with any header
/// under this prefix, so that a follower can tell the two apart by name alone.
pub const ES_META_PREFIX: &str = "es-meta-";

/// Header names that are only meaningful on the outer message. `apply()` re-checks their
/// placement on every entry, so this list must not grow: a name added here would reject, on
/// replay, an older committed entry that carried it on a part. A new outer-only header goes in
/// [`GATE_ONE_OUTER_ONLY_HEADERS`] instead.
pub const OUTER_ONLY_HEADERS: &[&str] = &[ES_ATOMIC, ES_INGESTED_AT, ES_GOVERNING_TTL];

/// Outer-only headers whose placement only Gate 1 checks. `apply()` never checks their placement,
/// but [`decode`] sorts them to the outer message of an unwrapped event, as it does
/// [`OUTER_ONLY_HEADERS`], and the leader logs an unwrapped event as the client sent it. So adding
/// a name here changes how a logged unwrapped event replays: a member that replays an older entry
/// that carries the header stores the event without it, while a member that applied the entry
/// earlier stored it with it. Treat an addition here like one to [`OUTER_ONLY_HEADERS`].
pub const GATE_ONE_OUTER_ONLY_HEADERS: &[&str] = &[ES_GET_DUPLICATE_POSITION];

/// Header names that describe one event, and so belong on a part rather than on the envelope.
///
/// The mirror of [`OUTER_ONLY_HEADERS`], and named for the same reason: these are two halves of
/// one fact about the header vocabulary, and a new header that lands in only one of them is a
/// silent gap. [`validate`] rejects either misplacement rather than ignoring it, so a caller who
/// set `es-topic` once on the envelope expecting it to apply to every part is told so.
pub const PART_ONLY_HEADERS: &[&str] = &[
    ES_TOPIC,
    ES_ID,
    ES_EVENT_KIND,
    ES_LINKS,
    ES_POSITIONS,
    ES_HOP_COUNT,
    ES_TTL,
];

/// One element of [`ES_POSITIONS`]: an **Event position** and its two timestamps
/// (`CONTEXT.md`, Event provenance). Every field is required, because an entry travels complete
/// or not at all; Gate 1 ([`validate::gate_one`]) rejects a part whose entries do not all parse
/// as this.
///
/// Both timestamps are integer milliseconds since the Unix epoch, the same reading
/// [`ES_INGESTED_AT`] carries. Fields serialize in the order the wire documents them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PositionEntry {
    pub group: GroupId,
    pub index: u64,
    pub part: u32,
    pub topic: String,
    /// The observing group's own reading.
    pub observed_at: i64,
    /// The owning group's reading for this position, set once and forwarded unchanged.
    pub group_observed_at: i64,
}

/// Case-insensitive, order-preserving header list.
///
/// Not a `HashMap`: MIME header order is preserved on re-encode so that the bytes a leader
/// replicates are stable, and duplicate names are representable rather than silently collapsed
/// (a duplicate is a caller error [`validate`] reports, not something to paper over here).
///
/// Decoded names and values borrow from the message, and are owned only where lowercasing,
/// unfolding or lossy UTF-8 replacement had to produce new text. Values pushed by a caller stay
/// borrowed or owned as they were passed in.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Headers<'a>(Vec<(Cow<'a, str>, Cow<'a, str>)>);

fn trimmed(s: Cow<'_, str>) -> Cow<'_, str> {
    match s {
        Cow::Borrowed(s) => Cow::Borrowed(s.trim()),
        Cow::Owned(s) if s.trim().len() == s.len() => Cow::Owned(s),
        Cow::Owned(s) => Cow::Owned(s.trim().to_string()),
    }
}

fn lowercased(s: Cow<'_, str>) -> Cow<'_, str> {
    if s.bytes().any(|b| b.is_ascii_uppercase()) {
        let mut s = s.into_owned();
        s.make_ascii_lowercase();
        Cow::Owned(s)
    } else {
        s
    }
}

impl<'a> Headers<'a> {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// First value for `name`, compared case-insensitively.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| &**v)
    }

    pub fn count(&self, name: &str) -> usize {
        self.0
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .count()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Appends without replacing, preserving order.
    ///
    /// Names are lowercased and values trimmed, because that is what a decode of the encoded
    /// form produces: `split_headers` trims every value it reads. Normalizing on the way *in*
    /// makes `decode(encode(b)).parts == b.parts` hold by construction rather than by a check —
    /// a value with surrounding whitespace simply is not representable on the wire, so letting
    /// one into the type would mean the leader's parse and every follower's differ.
    pub fn push(&mut self, name: impl Into<Cow<'a, str>>, value: impl Into<Cow<'a, str>>) {
        self.0
            .push((lowercased(trimmed(name.into())), trimmed(value.into())));
    }

    /// Replaces every existing occurrence of `name` with a single entry, appending if absent.
    pub fn set(&mut self, name: impl Into<Cow<'a, str>>, value: impl Into<Cow<'a, str>>) {
        let lower = lowercased(trimmed(name.into()));
        let value = trimmed(value.into());
        // Matched against the *normalized* name, not the caller's: `push` normalizes too, so
        // comparing against a padded `name` here would fail to find the entry it just stored and
        // append a second one under the same key.
        if let Some(pos) = self
            .0
            .iter()
            .position(|(k, _)| k.eq_ignore_ascii_case(&lower))
        {
            self.0.retain(|(k, _)| !k.eq_ignore_ascii_case(&lower));
            self.0.insert(pos, (lower, value));
        } else {
            self.0.push((lower, value));
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (&**k, &**v))
    }

    /// Splits into (outer-only headers, everything else), preserving order within each.
    ///
    /// An unwrapped single event arrives with both kinds flattened together at the top level —
    /// `es-atomic` describes the submission while `es-topic` describes the event — so decoding
    /// one has to separate them. Duplicating the whole set into both places instead would put a
    /// caller's `Content-Type` on the outer message, where [`encode`] must overwrite it with the
    /// envelope type, making a decoded bundle fail to survive a re-encode.
    pub fn partition_outer_only(self) -> (Headers<'a>, Headers<'a>) {
        let (outer, rest): (Vec<_>, Vec<_>) = self.0.into_iter().partition(|(k, _)| {
            OUTER_ONLY_HEADERS
                .iter()
                .chain(GATE_ONE_OUTER_ONLY_HEADERS)
                .any(|o| k.eq_ignore_ascii_case(o))
        });
        (Headers(outer), Headers(rest))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One event within a bundle: its `es-*` headers plus its raw payload, untouched.
///
/// A decoded part's body borrows from the message it was decoded from; one built from scratch
/// owns its bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Part<'a> {
    pub headers: Headers<'a>,
    pub body: Cow<'a, [u8]>,
}

impl<'a> Part<'a> {
    pub fn new(headers: Headers<'a>, body: impl Into<Cow<'a, [u8]>>) -> Self {
        Self {
            headers,
            body: body.into(),
        }
    }
}

/// One multipart MIME message carrying 1+ events; one RAFT log entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bundle<'a> {
    /// Outer-message headers: those describing the *submission* ([`OUTER_ONLY_HEADERS`] and
    /// [`GATE_ONE_OUTER_ONLY_HEADERS`]) rather than any one event. Headers describing an event
    /// always live on its part, including for an unwrapped single event, which [`decode`] splits
    /// by role.
    pub headers: Headers<'a>,
    pub parts: Vec<Part<'a>>,
}

impl<'a> Bundle<'a> {
    pub fn new(headers: Headers<'a>, parts: Vec<Part<'a>>) -> Self {
        Self { headers, parts }
    }

    /// A bundle of one, with no outer headers of its own.
    pub fn single(part: Part<'a>) -> Self {
        Self {
            headers: Headers::new(),
            parts: vec![part],
        }
    }

    /// `es-atomic`, defaulting to `true`. An unparseable value is *not* silently treated as the
    /// default — [`validate`] rejects it — so this is only meaningful on a validated bundle.
    pub fn is_atomic(&self) -> bool {
        self.outer_flag(ES_ATOMIC)
    }

    /// `es-get-duplicate-position`, defaulting to `true`. Like [`Self::is_atomic`], only
    /// meaningful on a validated bundle.
    pub fn gets_duplicate_position(&self) -> bool {
        self.outer_flag(ES_GET_DUPLICATE_POSITION)
    }

    /// An outer boolean header that defaults to `true`: anything but `false` reads as `true`.
    fn outer_flag(&self, name: &str) -> bool {
        match self.headers.get(name) {
            Some(v) => !v.trim().eq_ignore_ascii_case("false"),
            None => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BundleError {
    /// No blank line terminating the header section.
    UnterminatedHeaders,
    MalformedHeaderLine(String),
    /// `Content-Type` named the envelope type but carried no usable `boundary` parameter.
    MissingBoundary,
    /// The closing `--boundary--` delimiter never appeared.
    UnterminatedBody,
    /// A part's own header section was malformed.
    MalformedPart {
        part: usize,
        reason: String,
    },
    /// The envelope declared itself multipart but contained no parts at all.
    EmptyBundle,
    /// [`decode_mixed`] was given a `Content-Type` that is not `multipart/mixed` with a
    /// boundary.
    NotMixed(String),
}

impl fmt::Display for BundleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnterminatedHeaders => {
                write!(f, "message has no blank line terminating its headers")
            }
            Self::MalformedHeaderLine(line) => write!(f, "malformed header line: {line:?}"),
            Self::MissingBoundary => write!(
                f,
                "content-type is {ENVELOPE_MEDIA_TYPE} but has no boundary parameter"
            ),
            Self::UnterminatedBody => write!(f, "multipart body has no closing delimiter"),
            Self::MalformedPart { part, reason } => write!(f, "part {part}: {reason}"),
            Self::EmptyBundle => write!(f, "multipart bundle contains no parts"),
            Self::NotMixed(content_type) => write!(
                f,
                "content-type {content_type:?} is not {MIXED_MEDIA_TYPE} with a boundary"
            ),
        }
    }
}

impl std::error::Error for BundleError {}

/// Extracts the `boundary` parameter from an [`ENVELOPE_MEDIA_TYPE`] content-type value.
///
/// Returns `None` for any other media type, including `multipart/mixed` — see
/// [`ENVELOPE_MEDIA_TYPE`] for why that distinction is load-bearing rather than cosmetic.
pub fn parse_envelope_boundary(content_type: &str) -> Option<String> {
    boundary_of(content_type, ENVELOPE_MEDIA_TYPE)
}

/// The `boundary` parameter of `content_type`, if its media type is `media_type`.
fn boundary_of(content_type: &str, media_type: &str) -> Option<String> {
    let mut params = content_type.split(';');
    if !params.next()?.trim().eq_ignore_ascii_case(media_type) {
        return None;
    }
    params.find_map(|param| {
        let (key, value) = param.trim().split_once('=')?;
        if !key.trim().eq_ignore_ascii_case("boundary") {
            return None;
        }
        let value = value.trim().trim_matches('"');
        (!value.is_empty()).then(|| value.to_string())
    })
}

/// Assembles a complete MIME message from a header set and an entity body.
///
/// What an HTTP transport needs: a request carries its headers out-of-band from its body, but
/// [`decode`] takes one self-contained message. Composing here rather than in each transport
/// keeps a single definition of what "a complete message" means.
pub fn compose_message(headers: &Headers, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 128);
    write_headers(&mut out, headers);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    out
}

/// Encodes a bundle as a complete MIME message, always wrapping even for a single event.
///
/// The outer `Content-Type` is the encoder's to own — it names the envelope and carries the
/// boundary chosen here — so any existing one in `bundle.headers` is replaced. That is only safe
/// because the outer header set holds nothing else of the caller's: [`decode`] routes a caller's
/// own `Content-Type` to the *part*, where it survives untouched.
///
/// Together with [`decode`] this gives `decode(encode(b)).parts == b.parts`, and outer headers
/// preserved except for `Content-Type`. `event_sorcerer_sdk::EventSorcererNode::submit_bundle` depends on
/// that: Gate 1 judges the parsed bundle, so the encoded entry that every member applies must
/// parse back to the same parts.
pub fn encode(bundle: &Bundle) -> Vec<u8> {
    let boundary = choose_boundary(&bundle.parts);
    let mut headers = bundle.headers.clone();
    headers.set(
        CONTENT_TYPE,
        format!("{ENVELOPE_MEDIA_TYPE}; boundary={boundary}"),
    );

    let mut out = Vec::new();
    write_headers(&mut out, &headers);
    out.extend_from_slice(b"\r\n");
    write_parts(&mut out, &bundle.parts, &boundary);
    out
}

/// The media type of a read response that carries several events, one per part.
///
/// Reads use plain `multipart/mixed` rather than [`ENVELOPE_MEDIA_TYPE`]. A response is never
/// decoded back into a submission, so the ambiguity described on [`ENVELOPE_MEDIA_TYPE`] cannot
/// arise, and ordinary MIME tooling can split it.
pub const MIXED_MEDIA_TYPE: &str = "multipart/mixed";

/// Encodes `parts` as a `multipart/mixed` HTTP response body. Returns the `Content-Type` value,
/// which carries the boundary, and the body.
///
/// Unlike [`encode`], the body has no outer header block, because HTTP carries the response's
/// headers out-of-band. Zero parts encode as the close delimiter alone.
pub fn encode_mixed(parts: &[Part]) -> (String, Vec<u8>) {
    let boundary = choose_boundary(parts);
    let mut body = Vec::new();
    write_parts(&mut body, parts, &boundary);
    (format!("{MIXED_MEDIA_TYPE}; boundary={boundary}"), body)
}

/// Encodes `parts` as the body of a bundle envelope, for a transport that carries the outer
/// headers apart from the body, such as a WebSocket `publish` document. Returns the
/// `Content-Type` value, which names [`ENVELOPE_MEDIA_TYPE`] and carries the boundary, and the
/// body. [`compose_message`] of the two, under that `Content-Type`, is what [`encode`] gives.
pub fn encode_envelope_body(parts: &[Part]) -> (String, Vec<u8>) {
    let boundary = choose_boundary(parts);
    let mut body = Vec::new();
    write_parts(&mut body, parts, &boundary);
    (format!("{ENVELOPE_MEDIA_TYPE}; boundary={boundary}"), body)
}

/// Decodes a `multipart/mixed` body, such as a publish response or a topic read, into its parts.
/// `content_type` must name [`MIXED_MEDIA_TYPE`] and carry its boundary. Zero parts decode as an
/// empty list. The parts borrow from `body` as [`decode`]'s do.
pub fn decode_mixed<'a>(content_type: &str, body: &'a [u8]) -> Result<Vec<Part<'a>>, BundleError> {
    let boundary = boundary_of(content_type, MIXED_MEDIA_TYPE)
        .ok_or_else(|| BundleError::NotMixed(content_type.to_string()))?;
    split_parts(body, &boundary).map(|(parts, _)| parts)
}

/// Each part as a delimiter, its header block, a blank line and its body, then the close
/// delimiter.
fn write_parts(out: &mut Vec<u8>, parts: &[Part], boundary: &str) {
    for part in parts {
        out.extend_from_slice(b"--");
        out.extend_from_slice(boundary.as_bytes());
        out.extend_from_slice(b"\r\n");
        write_headers(out, &part.headers);
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&part.body);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"--");
    out.extend_from_slice(boundary.as_bytes());
    out.extend_from_slice(b"--\r\n");
}

/// Counts the events in an encoded message without materializing them.
///
/// `decode` parses every part's header block and builds a header list for it. Gate 1 needs only
/// the count, to enforce the part limit before it decodes, so that work would be wasted there.
///
/// Validates structure only down to the delimiter level: it walks the boundaries and never
/// inspects a part's own header block. So it succeeds on a message `decode` would reject with
/// [`BundleError::MalformedPart`] — reachable only for an entry this node's own `submit` did not
/// produce, since Gate 1 decodes before proposing. Deterministic on every replica either way, so
/// it cannot diverge them; it does mean a count is not a promise that each part parses.
pub fn count_parts(bytes: &[u8]) -> Result<usize, BundleError> {
    // Quiet: `submit` decodes the same message right after counting it, and that decode logs
    // any renamed outer header. Logging here as well would report it twice.
    let (headers, body) = split_headers(bytes, false)?;
    let Some(boundary) = envelope_boundary(&headers)? else {
        return Ok(1);
    };

    let dashed = format!("--{boundary}");
    let dashed = dashed.as_bytes();
    let first = find_delimiter(body, 0, dashed).ok_or(BundleError::UnterminatedBody)?;
    let Some(mut cursor) = first.next_start else {
        return Err(BundleError::EmptyBundle);
    };

    let mut parts = 0;
    loop {
        let next = find_delimiter(body, cursor, dashed).ok_or(BundleError::UnterminatedBody)?;
        parts += 1;
        match next.next_start {
            Some(start) => cursor = start,
            None => break,
        }
    }
    Ok(parts)
}

/// The envelope boundary, or `None` for an unwrapped single event.
///
/// Errors rather than reporting `None` when the media type *is* the envelope but no boundary
/// parses: falling through to the unwrapped branch there would swallow a whole multipart document
/// as one opaque payload, silently.
fn envelope_boundary(headers: &Headers) -> Result<Option<String>, BundleError> {
    let Some(content_type) = headers.get(CONTENT_TYPE) else {
        return Ok(None);
    };
    let media_type = content_type.split(';').next().unwrap_or_default().trim();
    if !media_type.eq_ignore_ascii_case(ENVELOPE_MEDIA_TYPE) {
        return Ok(None);
    }
    parse_envelope_boundary(content_type)
        .map(Some)
        .ok_or(BundleError::MissingBoundary)
}

/// Where one part lies in the message that it was decoded from, as byte offsets into that
/// message: the part's header block starts at `start`, its body at `body_start`, and the part ends
/// at `end`. `end` excludes the line ending before the next delimiter, which RFC 2046 counts as
/// part of the delimiter.
///
/// An unwrapped single event is the whole message, so its span starts at `0` and its header block
/// is the message's own. A part of a wrapped bundle never starts at `0`, because the outer header
/// block comes first; [`part_headers`] relies on that to tell the two shapes apart.
///
/// The fields are private so that `start <= body_start <= end` always holds; [`PartSpan::new`]
/// checks it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartSpan {
    start: usize,
    body_start: usize,
    end: usize,
}

impl PartSpan {
    /// A span, or `None` unless `start <= body_start <= end`.
    pub fn new(start: usize, body_start: usize, end: usize) -> Option<Self> {
        (start <= body_start && body_start <= end).then_some(Self {
            start,
            body_start,
            end,
        })
    }

    /// Where the part's header block starts.
    pub fn start(&self) -> usize {
        self.start
    }

    /// Where the part's body starts.
    pub fn body_start(&self) -> usize {
        self.body_start
    }

    /// Where the part ends.
    pub fn end(&self) -> usize {
        self.end
    }

    /// The same span, `by` bytes later.
    pub fn shifted(self, by: usize) -> Self {
        Self {
            start: self.start + by,
            body_start: self.body_start + by,
            end: self.end + by,
        }
    }

    /// The part's body.
    pub fn body(&self) -> std::ops::Range<usize> {
        self.body_start..self.end
    }

    /// The part's bytes, header block included.
    pub fn range(&self) -> std::ops::Range<usize> {
        self.start..self.end
    }
}

/// Decodes a complete MIME message.
///
/// Two accepted shapes:
///
/// - **Wrapped** — `Content-Type: multipart/x-es-bundle; boundary=...`. Outer headers are the
///   message's; parts come from the body.
/// - **Unwrapped** — anything else, which is one event posted directly, carrying its `es-*`
///   headers at the top level. Those are *split* by [`Headers::partition_outer_only`]: the
///   outer-only ones describe the submission and stay outer, everything else (including the
///   caller's own `Content-Type`) describes the event and becomes the part's.
///
/// The result borrows from `bytes`: part bodies always, and header names and values unless
/// lowercasing, unfolding or lossy UTF-8 replacement had to produce new text.
pub fn decode(bytes: &[u8]) -> Result<Bundle<'_>, BundleError> {
    decode_with_spans(bytes).map(|(bundle, _)| bundle)
}

/// [`decode`], also returning where each part lies in `bytes`, in part order.
pub fn decode_with_spans(bytes: &[u8]) -> Result<(Bundle<'_>, Vec<PartSpan>), BundleError> {
    let (headers, body) = split_headers(bytes, true)?;
    let body_offset = bytes.len() - body.len();

    let Some(boundary) = envelope_boundary(&headers)? else {
        let (outer, part_headers) = headers.partition_outer_only();
        let span = PartSpan {
            start: 0,
            body_start: body_offset,
            end: bytes.len(),
        };
        return Ok((
            Bundle {
                headers: outer,
                parts: vec![Part::new(part_headers, body)],
            },
            vec![span],
        ));
    };

    let (parts, spans) = split_parts(body, &boundary)?;
    if parts.is_empty() {
        return Err(BundleError::EmptyBundle);
    }
    let spans = spans
        .into_iter()
        .map(|span| span.shifted(body_offset))
        .collect();
    Ok((Bundle { headers, parts }, spans))
}

/// The headers of the part at `span` in `message`, as [`decode`] would give them for that part.
///
/// Reads only the span, so it works on a stored bundle whose other parts have been overwritten.
/// A span that starts at `0` is an unwrapped single event: its header block also holds the outer
/// headers, which are split off here as [`decode`] splits them.
pub fn part_headers(message: &[u8], span: PartSpan) -> Result<Headers<'_>, BundleError> {
    let bytes = message
        .get(span.range())
        .ok_or(BundleError::UnterminatedBody)?;
    let (headers, _) = split_headers(bytes, false)?;
    if span.start() == 0 {
        return Ok(headers.partition_outer_only().1);
    }
    Ok(headers)
}

/// `headers`, one line each, followed by `message` unchanged.
///
/// This is how the leader stamps a client's submission: the lines join the top of the message's
/// outer header block, and the client's own bytes follow them exactly as they were sent. The
/// message must already decode, so its first line is a header line or the blank line that ends
/// the block, never a folded continuation that the last stamp line would absorb.
pub fn prepend_headers(headers: &Headers, message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(message.len() + 128);
    write_headers(&mut out, headers);
    out.extend_from_slice(message);
    out
}

/// Appends `part` to `out` as a header block, a blank line and its body, and returns where it
/// lies. `apply()` uses this for an event that it writes itself, which has no bytes of its own in
/// the log entry.
pub fn append_part(out: &mut Vec<u8>, part: &Part) -> PartSpan {
    let start = out.len();
    write_headers(out, &part.headers);
    out.extend_from_slice(b"\r\n");
    let body_start = out.len();
    out.extend_from_slice(&part.body);
    PartSpan {
        start,
        body_start,
        end: out.len(),
    }
}

/// A boundary guaranteed not to occur in any part body or header value, so encoding can never
/// produce a message that decodes into different parts than it was built from.
fn choose_boundary(parts: &[Part]) -> String {
    // The first candidate collides only if a payload happens to contain this exact fresh UUID,
    // so the loop realistically runs once; it exists because "realistically" is not "never",
    // and a silent collision corrupts the bundle rather than failing loudly.
    loop {
        let candidate = format!("es-bundle-{}", uuid::Uuid::now_v7());
        let needle = candidate.as_bytes();
        let collides = parts.iter().any(|p| {
            find_subslice(&p.body, needle).is_some()
                || p.headers.iter().any(|(k, v)| {
                    find_subslice(k.as_bytes(), needle).is_some()
                        || find_subslice(v.as_bytes(), needle).is_some()
                })
        });
        if !collides {
            return candidate;
        }
    }
}

pub(crate) fn write_headers(out: &mut Vec<u8>, headers: &Headers) {
    for (name, value) in headers.iter() {
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}

/// Splits a header section from the body at the first blank line, tolerating bare-LF line
/// endings as well as CRLF (some HTTP clients and hand-written `curl` bodies produce them).
pub(crate) fn split_headers(
    bytes: &[u8],
    log_renames: bool,
) -> Result<(Headers<'_>, &[u8]), BundleError> {
    // A zero-length part — `--B\r\n--B--` — is a part with neither headers nor body, not a
    // malformed one. `multer` fails the neighbouring headerless case with an opaque "incomplete
    // multipart stream" error (found empirically in `~/c3`); both are handled here instead.
    if bytes.is_empty() {
        return Ok((Headers::new(), bytes));
    }

    let (head, rest) = match find_blank_line(bytes) {
        Some((head_end, body_start)) => (&bytes[..head_end], &bytes[body_start..]),
        None => return Err(BundleError::UnterminatedHeaders),
    };

    let mut headers = Headers::new();
    if !head.is_empty() {
        // RFC 5322 folding: a line beginning with SP or HTAB continues the previous header's
        // value rather than starting a new one. Without unfolding, a gateway that refolds a long
        // value (an `es-links` JSON, say) turns the continuation into a separate header — and if
        // the continuation happens to contain a colon, into a *plausible-looking* one — while
        // silently truncating the original value at the fold.
        let mut pending: Option<(Cow<'_, str>, Cow<'_, str>)> = None;
        for line in head.split(|&b| b == b'\n') {
            let line = strip_cr(line);
            if line.is_empty() {
                continue;
            }
            let text = String::from_utf8_lossy(line);

            if matches!(line.first(), Some(b' ' | b'\t')) {
                let Some((_, value)) = pending.as_mut() else {
                    return Err(BundleError::MalformedHeaderLine(text.into_owned()));
                };
                // Folding whitespace stands for a single space — but only where there is
                // something to separate. A whitespace-only continuation would otherwise leave
                // trailing space on the value, which the next decode trims away, breaking
                // `decode(encode(b)).parts == b.parts`.
                let continuation = text.trim();
                if !continuation.is_empty() {
                    let value = value.to_mut();
                    if !value.is_empty() {
                        value.push(' ');
                    }
                    value.push_str(continuation);
                }
                continue;
            }

            if let Some((name, value)) = pending.take() {
                push_parsed(&mut headers, name, value, log_renames);
            }
            let Some((name, value)) = split_header_line(&text) else {
                return Err(BundleError::MalformedHeaderLine(text.into_owned()));
            };
            if name.is_empty() {
                return Err(BundleError::MalformedHeaderLine(text.into_owned()));
            }
            pending = Some((name, value));
        }
        if let Some((name, value)) = pending {
            push_parsed(&mut headers, name, value, log_renames);
        }
    }
    Ok((headers, rest))
}

/// Splits a header line at its first colon into a trimmed name and value, borrowing both from
/// the line unless lossy UTF-8 decoding already had to copy it.
fn split_header_line<'a>(text: &Cow<'a, str>) -> Option<(Cow<'a, str>, Cow<'a, str>)> {
    match text {
        Cow::Borrowed(text) => {
            let (name, value) = (*text).split_once(':')?;
            Some((Cow::Borrowed(name.trim()), Cow::Borrowed(value.trim())))
        }
        Cow::Owned(text) => {
            let (name, value) = text.split_once(':')?;
            Some((
                Cow::Owned(name.trim().to_string()),
                Cow::Owned(value.trim().to_string()),
            ))
        }
    }
}

/// Header names are case-insensitive, and stored lowercase. When `log_renames` is set, a name
/// sent in any other case is logged, because the name that was sent is not the name that is
/// stored. The log line does not identify the client. Headers that arrive as HTTP headers have
/// already been lowercased by the HTTP stack, so only header blocks inside a message body can
/// trigger it.
fn push_parsed<'a>(
    headers: &mut Headers<'a>,
    name: Cow<'a, str>,
    value: Cow<'a, str>,
    log_renames: bool,
) {
    if log_renames && name.bytes().any(|b| b.is_ascii_uppercase()) {
        tracing::warn!(
            "header {name} was renamed to header {}",
            name.to_ascii_lowercase()
        );
    }
    headers.push(name, value);
}

/// Byte offsets of (end-of-headers, start-of-body) around the first blank line.
///
/// Scans line by line rather than searching for CRLFCRLF and LFLF as byte patterns. Pattern
/// matching gets *mixed* terminators wrong in both directions: preferring CRLFCRLF lets a
/// bare-LF message whose payload contains one have that later position win, and taking the
/// earlier of the two still misses `\n\r\n` and `\r\n\n`, which are blank lines that match
/// neither pattern. Either way a payload line is silently promoted into the header set and the
/// body truncated. A line scan sees a blank line as a blank line however it was spelled.
pub(crate) fn find_blank_line(bytes: &[u8]) -> Option<(usize, usize)> {
    let mut pos = 0;
    while pos < bytes.len() {
        let nl = pos + find_subslice(&bytes[pos..], b"\n")?;
        if strip_cr(&bytes[pos..nl]).is_empty() {
            return Some((pos, nl + 1));
        }
        pos = nl + 1;
    }
    None
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn strip_cr(line: &[u8]) -> &[u8] {
    match line.strip_suffix(b"\r") {
        Some(stripped) => stripped,
        None => line,
    }
}

/// One delimiter occurrence within a multipart body.
struct Delimiter {
    /// Where the preceding part's content ends. Excludes the CRLF before the delimiter, which
    /// RFC 2046 counts as part of the delimiter rather than of the content.
    content_end: usize,
    /// Where the next part's bytes begin, or `None` for the closing delimiter.
    next_start: Option<usize>,
}

/// Finds the next delimiter at or after `from`, skipping occurrences that only *look* like one.
///
/// Three conditions, all of which have to hold, and each of which is a bug if dropped:
///
/// - **Line-anchored.** `--boundary` mid-line is ordinary payload, not a delimiter. Matching it
///   anywhere lets a client-supplied body that happens to contain the sequence split itself into
///   bogus parts. Our encoder picks a boundary absent from every body, but decode also runs on
///   input we did not produce.
/// - **Followed by transport padding and a line ending** (or, for a close delimiter, the end of
///   input). RFC 2046 requires this, so `--boundaryX` and `--boundary--not-the-end` are content.
/// - **Non-conforming matches are skipped, not fatal.** A line that begins with the marker but
///   fails the above is content, so scanning continues past it. Treating it as an error would
///   reject a perfectly good bundle whose payload happens to start a line with a short boundary.
fn find_delimiter(body: &[u8], from: usize, dashed: &[u8]) -> Option<Delimiter> {
    let mut search = from;
    loop {
        let at = search + find_subslice(body.get(search..)?, dashed)?;
        search = at + dashed.len();

        if at != 0 && body[at - 1] != b'\n' {
            continue;
        }

        let after_marker = at + dashed.len();
        let is_close = body[after_marker..].starts_with(b"--");
        let after_dashes = if is_close {
            after_marker + 2
        } else {
            after_marker
        };

        let after_eol = skip_transport_padding_and_eol(body, after_dashes);
        // A close delimiter may end the message outright, with neither epilogue nor line ending.
        let closes_at_eof = is_close && is_only_padding_to_end(body, after_dashes);
        if after_eol.is_none() && !closes_at_eof {
            continue;
        }

        let mut content_end = at;
        if at > 0 {
            content_end -= 1; // the LF belongs to the delimiter, not the content
            if content_end > 0 && body[content_end - 1] == b'\r' {
                content_end -= 1;
            }
        }
        return Some(Delimiter {
            content_end,
            next_start: if is_close { None } else { after_eol },
        });
    }
}

fn is_only_padding_to_end(body: &[u8], at: usize) -> bool {
    body.get(at..)
        .is_some_and(|rest| rest.iter().all(|b| matches!(b, b' ' | b'\t')))
}

/// Skips RFC 2046 "transport padding" — linear whitespace a gateway may have appended after a
/// delimiter — and the line ending closing the delimiter line.
fn skip_transport_padding_and_eol(body: &[u8], mut at: usize) -> Option<usize> {
    while matches!(body.get(at), Some(b' ' | b'\t')) {
        at += 1;
    }
    let rest = body.get(at..)?;
    if rest.starts_with(b"\r\n") {
        Some(at + 2)
    } else if rest.starts_with(b"\n") {
        Some(at + 1)
    } else {
        None
    }
}

/// The parts of a multipart body, and where each lies in that body.
type SplitParts<'a> = (Vec<Part<'a>>, Vec<PartSpan>);

fn split_parts<'a>(body: &'a [u8], boundary: &str) -> Result<SplitParts<'a>, BundleError> {
    let dashed = format!("--{boundary}");
    let dashed = dashed.as_bytes();

    // Anything before the first delimiter is the preamble, which RFC 2046 discards.
    let first = find_delimiter(body, 0, dashed).ok_or(BundleError::UnterminatedBody)?;
    let Some(mut cursor) = first.next_start else {
        // The first delimiter is already the close: an envelope with no parts.
        return Ok((Vec::new(), Vec::new()));
    };

    let mut parts = Vec::new();
    let mut spans = Vec::new();
    loop {
        let next = find_delimiter(body, cursor, dashed).ok_or(BundleError::UnterminatedBody)?;
        // `max(cursor)` covers a zero-length part (`--B\r\n--B--`), where the next delimiter
        // follows immediately and `content_end` lands before the cursor; `split_headers` turns
        // the resulting empty chunk into a part with neither headers nor body.
        let end = next.content_end.max(cursor);
        let chunk = &body[cursor..end];

        let (headers, part_body) =
            split_headers(chunk, true).map_err(|e| BundleError::MalformedPart {
                part: parts.len(),
                reason: e.to_string(),
            })?;
        spans.push(PartSpan {
            start: cursor,
            body_start: end - part_body.len(),
            end,
        });
        parts.push(Part::new(headers, part_body));

        match next.next_start {
            Some(start) => cursor = start,
            // Whatever follows the close delimiter is the epilogue; RFC 2046 discards it.
            None => break,
        }
    }
    Ok((parts, spans))
}

/// Percent-encodes everything outside the printable-ASCII range a header value may safely carry.
///
/// `vision.md` requires this for any header carrying arbitrary free text: raw UTF-8 in an HTTP
/// header is either rejected outright or silently mangled by common clients. `%` is itself
/// escaped so the transform round-trips.
pub fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        match byte {
            b'%' => out.push_str("%25"),
            // Escaped rather than passed through, so the encoded form carries no whitespace at
            // all: `Headers::push` trims values, which would otherwise silently eat a leading or
            // trailing space the caller had explicitly encoded to preserve.
            b' ' => out.push_str("%20"),
            b'\t' => out.push_str("%09"),
            0x21..=0x7E => out.push(*byte as char),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// Inverse of [`percent_encode`]. Fails on a truncated or non-hex escape, and on a result that
/// is not valid UTF-8, rather than lossily substituting — a mangled value should be a Gate 1
/// rejection the caller hears about, not a silently corrupted event.
pub fn percent_decode(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes
                .get(i + 1..i + 3)
                .ok_or_else(|| format!("truncated percent-escape at byte {i}"))?;
            // Checked explicitly because `u8::from_str_radix` accepts a leading sign, which
            // would let `%+1` through as a valid escape.
            if !hex.iter().all(u8::is_ascii_hexdigit) {
                return Err(format!(
                    "invalid percent-escape {:?} at byte {i}",
                    String::from_utf8_lossy(hex)
                ));
            }
            let hex = std::str::from_utf8(hex)
                .map_err(|_| format!("non-ASCII percent-escape at byte {i}"))?;
            let decoded = u8::from_str_radix(hex, 16)
                .map_err(|_| format!("invalid percent-escape {hex:?} at byte {i}"))?;
            out.push(decoded);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| format!("percent-decoded value is not valid UTF-8: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part<'a>(topic: &'a str, body: &'a [u8]) -> Part<'a> {
        let mut headers = Headers::new();
        headers.push(ES_EVENT_KIND, "test.happened");
        headers.push(ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(ES_TOPIC, topic);
        Part::new(headers, body)
    }

    /// `apply()` re-checks this list's placement on every log entry, so a name added to it would
    /// reject, on replay, an older entry that carried that header on a part.
    #[test]
    fn outer_only_headers_does_not_grow() {
        assert_eq!(
            OUTER_ONLY_HEADERS,
            [ES_ATOMIC, ES_INGESTED_AT, ES_GOVERNING_TTL],
            "OUTER_ONLY_HEADERS must not change; put a new outer-only header in \
             GATE_ONE_OUTER_ONLY_HEADERS, whose placement only Gate 1 checks"
        );
    }

    #[test]
    fn round_trips_a_single_event_bundle() {
        let bundle = Bundle::single(part("t", b"hello"));
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"hello");
        assert_eq!(decoded.parts[0].headers.get(ES_TOPIC), Some("t"));
    }

    #[test]
    fn round_trips_a_multi_event_bundle_preserving_order() {
        let bundle = Bundle::new(
            Headers::new(),
            vec![part("a", b"first"), part("b", b"second"), part("c", b"")],
        );
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        let topics: Vec<_> = decoded
            .parts
            .iter()
            .map(|p| p.headers.get(ES_TOPIC).unwrap().to_string())
            .collect();
        assert_eq!(topics, ["a", "b", "c"]);
        assert_eq!(*decoded.parts[0].body, *b"first");
        assert_eq!(*decoded.parts[2].body, *b"");
    }

    #[test]
    fn preserves_outer_headers_through_a_round_trip() {
        let mut outer = Headers::new();
        outer.push(ES_ATOMIC, "false");
        outer.push(ES_INGESTED_AT, "2026-09-11T00:00:00Z");
        let bundle = Bundle::new(outer, vec![part("t", b"x")]);
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded.headers.get(ES_ATOMIC), Some("false"));
        assert_eq!(
            decoded.headers.get(ES_INGESTED_AT),
            Some("2026-09-11T00:00:00Z")
        );
        assert!(!decoded.is_atomic());
    }

    /// The invariant `submit_bundle` leans on: Gate 1 judges a parsed bundle, so re-encoding that
    /// parse must yield a message decoding to the same parts. Exercised against payloads chosen to
    /// look like MIME structure, since those are what would break it.
    #[test]
    fn round_trip_is_idempotent_for_payloads_that_mimic_mime_structure() {
        let cases = [
            Bundle::single(part("t", b"--\r\n--x--\r\n")),
            Bundle::single(part("t", b"\r\n\r\n\r\n")),
            Bundle::single(part("t", b"content-type: text/plain\r\n\r\nnested")),
            Bundle::single(part("t", b"\r\ntrailing\r\n")),
            Bundle::single(part("t", b"\n")),
            Bundle::single(part("t", b"\r")),
            Bundle::new(
                Headers::new(),
                vec![
                    part("a", b""),
                    part("b", b"x"),
                    part("c", b"\r\n--fake\r\n"),
                ],
            ),
        ];

        for (i, original) in cases.iter().enumerate() {
            let encoded = encode(original);
            let decoded = decode(&encoded).unwrap_or_else(|e| panic!("case {i}: {e}"));
            let bodies: Vec<_> = decoded.parts.iter().map(|p| p.body.clone()).collect();
            let expected: Vec<_> = original.parts.iter().map(|p| p.body.clone()).collect();
            assert_eq!(bodies, expected, "case {i}: bodies changed");

            let encoded = encode(&decoded);
            let twice = decode(&encoded).unwrap_or_else(|e| panic!("case {i}: {e}"));
            assert_eq!(twice.parts, decoded.parts, "case {i}: not idempotent");
        }
    }

    #[test]
    fn binary_bodies_survive_verbatim() {
        let body: Vec<u8> = (0u8..=255).collect();
        let bundle = Bundle::single(part("t", &body));
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded.parts[0].body, body);
    }

    #[test]
    fn decodes_an_unwrapped_single_event_as_a_bundle_of_one() {
        let raw = b"es-event-kind: test.happened\r\nes-topic: t\r\n\r\nraw payload";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"raw payload");
        assert_eq!(decoded.parts[0].headers.get(ES_TOPIC), Some("t"));
        // The event's own headers live on the part, not the outer message.
        assert_eq!(decoded.headers.get(ES_TOPIC), None);
        assert!(decoded.is_atomic());
    }

    /// Regression: a lone event whose *own* payload is a `multipart/mixed` document must not be
    /// mistaken for the envelope and torn into its payload's parts. This is why the envelope has
    /// its own reserved media type.
    #[test]
    fn a_part_whose_payload_is_multipart_mixed_is_not_mistaken_for_the_envelope() {
        let raw = b"es-topic: t\r\ncontent-type: multipart/mixed; boundary=inner\r\n\r\n\
--inner\r\ncontent-type: text/plain\r\n\r\nnested\r\n--inner--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert!(decoded.parts[0].body.starts_with(b"--inner"));
    }

    #[test]
    fn tolerates_bare_lf_line_endings() {
        let raw = b"es-topic: t\n\nbody here";
        let decoded = decode(raw).expect("decode");
        assert_eq!(*decoded.parts[0].body, *b"body here");
    }

    /// Regression: `set` trimmed the name for storage but matched entries against the caller's
    /// untrimmed one, so a padded name appended a second entry under the same key rather than
    /// replacing — leaving `get` on the stale value and `header_problems` reporting a duplicate.
    #[test]
    fn set_replaces_even_when_the_name_needs_normalizing() {
        let mut headers = Headers::new();
        headers.push(ES_ATOMIC, "true");
        headers.set("  ES-Atomic  ", "false");
        assert_eq!(headers.count(ES_ATOMIC), 1);
        assert_eq!(headers.get(ES_ATOMIC), Some("false"));
    }

    /// `Headers::push` trims, so a free-text value's leading or trailing whitespace survives only
    /// if the encoder escapes it — which is the point of percent-encoding a header value in the
    /// first place.
    #[test]
    fn percent_encode_escapes_whitespace_so_it_survives_normalization() {
        let encoded = percent_encode("deploy finished ");
        assert_eq!(encoded, "deploy%20finished%20");

        let mut headers = Headers::new();
        headers.push("es-note", encoded.clone());
        assert_eq!(headers.get("es-note"), Some(encoded.as_str()));
        assert_eq!(percent_decode(&encoded).as_deref(), Ok("deploy finished "));
    }

    /// Regression: a bare-LF message whose *payload* contains a CRLFCRLF must end its headers at
    /// the LFLF that actually terminates them. Preferring CRLFCRLF wherever it appeared pulled
    /// payload lines into the header set and truncated the body, silently.
    #[test]
    fn header_terminator_is_whichever_blank_line_comes_first() {
        let raw = b"es-topic: t\n\nsome: payload\r\n\r\nrest of body";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts[0].headers.get("some"), None);
        assert_eq!(decoded.parts[0].headers.get(ES_TOPIC), Some("t"));
        assert_eq!(
            *decoded.parts[0].body,
            *b"some: payload\r\n\r\nrest of body"
        );
    }

    /// Regression: `--B--` closes the body only when padding and a line ending (or end of input)
    /// follow. Accepting `--B--anything` silently dropped every remaining event and still
    /// returned success.
    #[test]
    fn a_close_marker_followed_by_content_is_not_the_close() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: a\r\n\r\n--B--not-really-the-end\r\n\
--B\r\nes-topic: b\r\n\r\nsecond\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 2, "second event must survive");
        assert_eq!(*decoded.parts[0].body, *b"--B--not-really-the-end");
        assert_eq!(*decoded.parts[1].body, *b"second");
    }

    /// Regression: a line starting with the marker but not conforming is content, so scanning
    /// continues past it. Treating it as fatal rejected well-formed bundles whose payload merely
    /// began a line with a short boundary.
    #[test]
    fn a_non_conforming_marker_line_is_content_not_an_error() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: t\r\n\r\n--Bogus content line\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"--Bogus content line");
    }

    #[test]
    fn accepts_a_close_delimiter_at_end_of_input_with_no_line_ending() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: t\r\n\r\nbody\r\n--B--";
        let decoded = decode(raw).expect("decode");
        assert_eq!(*decoded.parts[0].body, *b"body");
    }

    /// An unwrapped event's headers split by role: the submission's stay outer, the event's —
    /// the caller's own `content-type` included — become the part's. Without the split the outer
    /// carried a `content-type` that `encode` must overwrite, so a decoded bundle did not survive
    /// a re-encode, which is exactly what `submit_bundle` relies on.
    #[test]
    fn an_unwrapped_event_splits_outer_only_headers_from_its_own() {
        let raw = b"es-atomic: false\r\nes-topic: t\r\ncontent-type: application/json\r\n\r\n{}";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.headers.get(ES_ATOMIC), Some("false"));
        assert_eq!(decoded.headers.get(CONTENT_TYPE), None);
        assert_eq!(decoded.headers.get(ES_TOPIC), None);
        assert_eq!(
            decoded.parts[0].headers.get(CONTENT_TYPE),
            Some("application/json")
        );
        assert_eq!(decoded.parts[0].headers.get(ES_TOPIC), Some("t"));

        let encoded = encode(&decoded);
        let again = decode(&encoded).expect("re-decode");
        assert_eq!(again.parts, decoded.parts);
        assert_eq!(again.headers.get(ES_ATOMIC), Some("false"));
    }

    #[test]
    fn unfolds_a_folded_header_value() {
        let raw = b"es-topic: t\r\nes-links: {\"a\":\r\n \"b\"}\r\n\r\nbody";
        let decoded = decode(raw).expect("decode");
        assert_eq!(
            decoded.parts[0].headers.get(ES_LINKS),
            Some(r#"{"a": "b"}"#)
        );
        assert_eq!(*decoded.parts[0].body, *b"body");
    }

    /// A folded continuation containing a colon must not become a header of its own — the case
    /// that failed *open*, silently truncating the real value at the fold.
    #[test]
    fn a_folded_continuation_containing_a_colon_is_not_a_new_header() {
        let raw = b"es-topic: t\r\nes-links: {\"a\":\r\n\t\"b:c\"}\r\n\r\nbody";
        let decoded = decode(raw).expect("decode");
        assert_eq!(
            decoded.parts[0].headers.get(ES_LINKS),
            Some(r#"{"a": "b:c"}"#)
        );
        assert_eq!(decoded.parts[0].headers.get("\"b"), None);
    }

    #[test]
    fn rejects_a_message_with_no_header_terminator() {
        assert_eq!(
            decode(b"es-topic: t"),
            Err(BundleError::UnterminatedHeaders)
        );
    }

    #[test]
    fn rejects_an_envelope_with_no_closing_delimiter() {
        let raw = format!(
            "content-type: {ENVELOPE_MEDIA_TYPE}; boundary=b\r\n\r\n--b\r\nes-topic: t\r\n\r\nx\r\n"
        );
        assert_eq!(decode(raw.as_bytes()), Err(BundleError::UnterminatedBody));
    }

    /// Regression: a payload containing `--boundary` *mid-line* is content, not a delimiter.
    /// Matching the marker anywhere would let a client-supplied body split itself into bogus
    /// parts.
    #[test]
    fn a_boundary_marker_mid_line_is_payload_not_a_delimiter() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: t\r\n\r\nsee --B for details\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"see --B for details");
    }

    #[test]
    fn discards_preamble_and_epilogue() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
this preamble is not a part\r\n\
--B\r\nes-topic: t\r\n\r\nreal body\r\n--B--\r\n\
and this epilogue is ignored\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"real body");
    }

    #[test]
    fn tolerates_transport_padding_after_a_delimiter() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B  \t\r\nes-topic: t\r\n\r\nbody\r\n--B--  \r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"body");
    }

    /// `multer` fails this case with an opaque error; ours must not.
    #[test]
    fn accepts_a_part_with_no_headers_at_all() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\n\r\njust a body\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert!(decoded.parts[0].headers.is_empty());
        assert_eq!(*decoded.parts[0].body, *b"just a body");
    }

    #[test]
    fn accepts_a_zero_length_part_body() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: t\r\n\r\n\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert_eq!(*decoded.parts[0].body, *b"");
    }

    #[test]
    fn rejects_an_envelope_whose_body_is_only_a_close_delimiter() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n--B--\r\n";
        assert_eq!(decode(raw), Err(BundleError::EmptyBundle));
    }

    /// Regression: a blank line spelled with *mixed* terminators (`\n\r\n`) still ends the
    /// header block. Pattern-matching CRLFCRLF/LFLF missed it, so the first body line was
    /// promoted into the header set and the body truncated.
    #[test]
    fn a_mixed_terminator_blank_line_ends_the_headers() {
        let decoded = decode(b"a: b\n\r\nc: d\n\nbody").expect("decode");
        assert_eq!(decoded.parts[0].headers.get("a"), Some("b"));
        assert_eq!(decoded.parts[0].headers.get("c"), None);
        assert_eq!(*decoded.parts[0].body, *b"c: d\n\nbody");
    }

    /// Each span covers exactly its part's header block and body, in a wrapped bundle and in an
    /// unwrapped event, and `part_headers` reads a part back from its span alone.
    #[test]
    fn spans_locate_each_part_in_the_message() {
        let raw = b"es-atomic: false\r\ncontent-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
                    preamble\r\n--B\r\nes-id: a\r\nx-note:  spaced \r\n\r\nfirst\r\n\
                    --B\r\nes-id: b\r\n\r\n\r\n--B--\r\nepilogue";
        let (bundle, spans) = decode_with_spans(raw).expect("decode");
        assert_eq!(spans.len(), 2);
        assert_eq!(
            &raw[spans[0].range()],
            b"es-id: a\r\nx-note:  spaced \r\n\r\nfirst"
        );
        assert_eq!(&raw[spans[0].body()], b"first");
        assert_eq!(&raw[spans[1].range()], b"es-id: b\r\n\r\n");
        assert_eq!(spans[1].body_start(), spans[1].end());
        for (part, span) in bundle.parts.iter().zip(&spans) {
            assert_eq!(part_headers(raw, *span).expect("headers"), part.headers);
        }

        let unwrapped = b"es-atomic: false\r\nes-id: c\r\n\r\nbody";
        let (bundle, spans) = decode_with_spans(unwrapped).expect("decode");
        assert_eq!(
            spans,
            [PartSpan {
                start: 0,
                body_start: unwrapped.len() - 4,
                end: unwrapped.len()
            }]
        );
        let headers = part_headers(unwrapped, spans[0]).expect("headers");
        assert_eq!(headers, bundle.parts[0].headers);
        assert!(!headers.contains(ES_ATOMIC));
    }

    /// Prepending header lines to a client's message adds them to the outer headers and leaves
    /// every part, and every byte that the client sent, as it was.
    #[test]
    fn prepended_headers_join_the_outer_block_and_leave_the_rest_alone() {
        let mut stamps = Headers::new();
        stamps.push(ES_INGESTED_AT, "5");
        for raw in [
            &b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n--B\r\nes-id: a\r\n\r\nx\r\n--B--"[..],
            &b"es-id: a\n\nbare-lf body"[..],
        ] {
            let stamped = prepend_headers(&stamps, raw);
            assert!(stamped.ends_with(raw));
            let before = decode(raw).expect("decode");
            let after = decode(&stamped).expect("decode stamped");
            assert_eq!(after.parts, before.parts);
            assert_eq!(after.headers.get(ES_INGESTED_AT), Some("5"));
        }
    }

    /// Regression: a whitespace-only continuation line left trailing space on the value, which
    /// the next decode trimmed — so a bundle did not survive a round trip, breaking exactly what
    /// `submit_bundle` relies on when it encodes the bundle that Gate 1 judged.
    #[test]
    fn a_whitespace_only_continuation_does_not_break_the_round_trip() {
        let raw = b"es-topic: t\r\nes-links: {\"a\":\"b\"}\r\n   \r\n\r\nbody";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts[0].headers.get(ES_LINKS), Some(r#"{"a":"b"}"#));
        let encoded = encode(&decoded);
        let again = decode(&encoded).expect("re-decode");
        assert_eq!(again.parts, decoded.parts);
    }

    #[test]
    fn a_zero_length_part_decodes_as_an_empty_part() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\n\r\n--B\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");
        assert_eq!(decoded.parts.len(), 1);
        assert!(decoded.parts[0].headers.is_empty());
        assert_eq!(*decoded.parts[0].body, *b"");
    }

    /// Falling through to the unwrapped branch would swallow a whole multipart document as one
    /// opaque payload, silently.
    #[test]
    fn rejects_an_envelope_content_type_with_no_boundary() {
        let raw = b"content-type: multipart/x-es-bundle\r\n\r\n--B\r\n\r\nx\r\n--B--\r\n";
        assert_eq!(decode(raw), Err(BundleError::MissingBoundary));
    }

    #[test]
    fn compose_message_round_trips_through_decode() {
        let mut headers = Headers::new();
        headers.push(ES_ATOMIC, "false");
        headers.push(ES_TOPIC, "t");
        headers.push(ES_EVENT_KIND, "k");
        let message = compose_message(&headers, b"payload");
        let decoded = decode(&message).expect("decode");
        assert_eq!(decoded.headers.get(ES_ATOMIC), Some("false"));
        assert_eq!(decoded.parts[0].headers.get(ES_TOPIC), Some("t"));
        assert_eq!(*decoded.parts[0].body, *b"payload");
    }

    /// The shape a conventional multipart client sends: boundary on the transport header, only
    /// delimiters in the body. This was unreachable before `compose_message`.
    #[test]
    fn compose_message_accepts_a_conventional_multipart_post() {
        let mut headers = Headers::new();
        headers.push(CONTENT_TYPE, "multipart/x-es-bundle; boundary=B");
        let body =
            b"--B\r\nes-topic: a\r\n\r\nfirst\r\n--B\r\nes-topic: b\r\n\r\nsecond\r\n--B--\r\n";
        let message = compose_message(&headers, body);
        let decoded = decode(&message).expect("decode");
        assert_eq!(decoded.parts.len(), 2);
        assert_eq!(*decoded.parts[0].body, *b"first");
        assert_eq!(*decoded.parts[1].body, *b"second");
    }

    fn mixed_boundary(content_type: &str) -> &str {
        content_type
            .strip_prefix(MIXED_MEDIA_TYPE)
            .and_then(|rest| rest.strip_prefix("; boundary="))
            .expect("a multipart/mixed content type")
    }

    /// `encode_mixed` writes the same part framing `decode` reads, under a `multipart/mixed`
    /// content type. The test swaps in the envelope type only because `decode` splits only that
    /// type; it would read a `multipart/mixed` message as one unwrapped event.
    #[test]
    fn encode_mixed_parts_survive_a_decode() {
        let mut first = part("a", b"first");
        first.headers.push(CONTENT_TYPE, "text/plain");
        let parts = vec![first, part("b", b"--not-a-delimiter\r\nsecond")];
        let (content_type, body) = encode_mixed(&parts);
        let boundary = mixed_boundary(&content_type);

        let mut headers = Headers::new();
        headers.push(
            CONTENT_TYPE,
            format!("{ENVELOPE_MEDIA_TYPE}; boundary={boundary}"),
        );
        let message = compose_message(&headers, &body);
        assert_eq!(decode(&message).expect("decode").parts, parts);
    }

    #[test]
    fn decode_mixed_reads_what_encode_mixed_writes() {
        let mut first = part("a", b"first");
        first.headers.push(CONTENT_TYPE, "text/plain");
        let parts = vec![first, part("b", b"--not-a-delimiter\r\nsecond")];
        let (content_type, body) = encode_mixed(&parts);
        assert_eq!(decode_mixed(&content_type, &body).expect("decode"), parts);

        let (content_type, body) = encode_mixed(&[]);
        assert_eq!(decode_mixed(&content_type, &body).expect("decode"), vec![]);
        assert_eq!(
            decode_mixed("text/plain", &body),
            Err(BundleError::NotMixed("text/plain".to_string()))
        );
    }

    #[test]
    fn an_envelope_body_composed_with_its_content_type_decodes_to_its_parts() {
        let parts = vec![part("a", b"first"), part("b", b"second")];
        let (content_type, body) = encode_envelope_body(&parts);
        let mut headers = Headers::new();
        headers.push(CONTENT_TYPE, content_type);
        let message = compose_message(&headers, &body);
        assert_eq!(decode(&message).expect("decode").parts, parts);
    }

    #[test]
    fn encode_mixed_of_no_parts_is_the_close_delimiter_alone() {
        let (content_type, body) = encode_mixed(&[]);
        let boundary = mixed_boundary(&content_type);
        assert_eq!(body, format!("--{boundary}--\r\n").into_bytes());
    }

    #[test]
    fn percent_decode_rejects_a_signed_escape() {
        assert!(percent_decode("%+1").is_err());
        assert!(percent_decode("%+A").is_err());
    }

    /// Regression: a value with surrounding whitespace passed Gate 1 but was trimmed on decode,
    /// so the leader's parse and every follower's differed — the same round-trip invariant the
    /// whitespace-only-continuation fix protects, reached through a second door. Normalizing on
    /// the way into `Headers` closes it by construction.
    #[test]
    fn header_values_are_normalized_so_the_round_trip_cannot_break() {
        let mut headers = Headers::new();
        headers.push("  Es-Topic  ", "  spaced value  ");
        assert_eq!(headers.get(ES_TOPIC), Some("spaced value"));

        let bundle = Bundle::single(Part::new(headers, b"body".to_vec()));
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded.parts, bundle.parts);
    }

    #[test]
    fn an_interior_tab_survives_a_round_trip() {
        let mut headers = Headers::new();
        headers.push(ES_TOPIC, "t");
        headers.push(ES_LINKS, "{\"a\":\t\"b\"}");
        let bundle = Bundle::single(Part::new(headers, b"x".to_vec()));
        let encoded = encode(&bundle);
        let decoded = decode(&encoded).expect("decode");
        assert_eq!(decoded.parts, bundle.parts);
    }

    #[test]
    fn count_parts_agrees_with_decode_without_materializing() {
        let wrapped = encode(&Bundle::new(
            Headers::new(),
            vec![part("a", b"one"), part("b", b"two"), part("c", b"three")],
        ));
        assert_eq!(count_parts(&wrapped), Ok(3));
        assert_eq!(
            count_parts(&wrapped),
            Ok(decode(&wrapped).unwrap().parts.len())
        );

        let unwrapped = b"es-topic: t\r\n\r\nbody";
        assert_eq!(count_parts(unwrapped), Ok(1));

        assert_eq!(
            count_parts(b"content-type: multipart/x-es-bundle\r\n\r\nx"),
            Err(BundleError::MissingBoundary)
        );
        assert_eq!(
            count_parts(b"no terminator"),
            Err(BundleError::UnterminatedHeaders)
        );
    }

    #[test]
    fn parses_envelope_boundary_but_not_other_media_types() {
        assert_eq!(
            parse_envelope_boundary(&format!("{ENVELOPE_MEDIA_TYPE}; boundary=abc")),
            Some("abc".to_string())
        );
        assert_eq!(
            parse_envelope_boundary(&format!("{ENVELOPE_MEDIA_TYPE}; boundary=\"a b\"")),
            Some("a b".to_string())
        );
        assert_eq!(
            parse_envelope_boundary("multipart/mixed; boundary=abc"),
            None
        );
        assert_eq!(
            parse_envelope_boundary("multipart/form-data; boundary=abc"),
            None
        );
        assert_eq!(parse_envelope_boundary(ENVELOPE_MEDIA_TYPE), None);
    }

    #[test]
    fn headers_set_replaces_in_place_and_get_is_case_insensitive() {
        let mut headers = Headers::new();
        headers.push("Es-Topic", "one");
        headers.push(ES_ID, "id");
        headers.set("ES-TOPIC", "two");
        assert_eq!(headers.get("es-topic"), Some("two"));
        assert_eq!(headers.count(ES_TOPIC), 1);
        // Replacement keeps position, so re-encoding is stable.
        assert_eq!(headers.iter().next(), Some(("es-topic", "two")));
    }

    #[test]
    fn percent_coding_round_trips_non_ascii_and_escapes() {
        for value in ["plain", "héllo 🎩", "100% sure", "", "a\nb"] {
            let encoded = percent_encode(value);
            assert!(encoded.is_ascii(), "{encoded:?} should be pure ASCII");
            assert_eq!(percent_decode(&encoded).as_deref(), Ok(value));
        }
    }

    #[test]
    fn percent_decode_rejects_malformed_escapes() {
        assert!(percent_decode("%").is_err());
        assert!(percent_decode("%2").is_err());
        assert!(percent_decode("%zz").is_err());
        assert!(
            percent_decode("%FF").is_err(),
            "lone 0xFF is not valid UTF-8"
        );
    }

    fn lies_within(input: &[u8], slice: &[u8]) -> bool {
        input.as_ptr_range().contains(&slice.as_ptr())
            && slice.as_ptr_range().end <= input.as_ptr_range().end
    }

    fn assert_borrows_from(input: &[u8], headers: &Headers<'_>) {
        for (name, value) in &headers.0 {
            assert!(
                matches!(name, Cow::Borrowed(_)) && lies_within(input, name.as_bytes()),
                "header name {name:?} should borrow from the input"
            );
            assert!(
                matches!(value, Cow::Borrowed(_)) && lies_within(input, value.as_bytes()),
                "value of {name:?} should borrow from the input"
            );
        }
    }

    #[test]
    fn a_wrapped_decode_borrows_bodies_and_headers_from_the_input() {
        let raw = b"content-type: multipart/x-es-bundle; boundary=B\r\nes-atomic: false\r\n\r\n\
--B\r\nes-topic: a\r\ncontent-type: text/plain\r\n\r\nfirst\r\n\
--B\r\nes-topic: b\r\n\r\nsecond\r\n--B--\r\n";
        let decoded = decode(raw).expect("decode");

        assert_borrows_from(raw, &decoded.headers);
        assert_eq!(decoded.parts.len(), 2);
        for part in &decoded.parts {
            assert!(matches!(part.body, Cow::Borrowed(_)));
            assert!(lies_within(raw, &part.body));
            assert_borrows_from(raw, &part.headers);
        }
    }

    #[test]
    fn an_unwrapped_decode_borrows_its_body_and_headers_from_the_input() {
        let raw = b"es-atomic: false\r\nes-topic: t\r\ncontent-type: application/json\r\n\r\n{}";
        let decoded = decode(raw).expect("decode");

        assert_borrows_from(raw, &decoded.headers);
        let part = &decoded.parts[0];
        assert!(matches!(part.body, Cow::Borrowed(_)));
        assert!(lies_within(raw, &part.body));
        assert_borrows_from(raw, &part.headers);
    }

    #[test]
    fn a_header_line_with_invalid_utf8_is_owned_and_its_neighbours_still_borrow() {
        let raw = b"es-topic: t\xFF \r\nes-id: x\r\n\r\nbody";
        let decoded = decode(raw).expect("decode");

        let headers = &decoded.parts[0].headers;
        assert_eq!(headers.get(ES_TOPIC), Some("t\u{FFFD}"));
        for (name, value) in &headers.0 {
            if name == ES_TOPIC {
                assert!(matches!(name, Cow::Owned(_)) && matches!(value, Cow::Owned(_)));
            } else {
                assert!(matches!(name, Cow::Borrowed(_)) && lies_within(raw, name.as_bytes()));
                assert!(matches!(value, Cow::Borrowed(_)) && lies_within(raw, value.as_bytes()));
            }
        }

        let encoded = encode(&decoded);
        let again = decode(&encoded).expect("re-decode");
        assert_eq!(again.parts, decoded.parts);
    }

    /// The `events.headers` column holds this serialization, so it must not change shape.
    #[test]
    fn headers_serialize_as_a_list_of_name_value_pairs() {
        let decoded = decode(b"es-topic: t\r\nContent-Type: text/plain\r\n\r\nx").expect("decode");
        assert_eq!(
            serde_json::to_string(&decoded.parts[0].headers).expect("serialize"),
            r#"[["es-topic","t"],["content-type","text/plain"]]"#
        );
    }

    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Runs `f` with a subscriber that records what it logs, and returns both.
    fn logged_during<R>(f: impl FnOnce() -> R) -> (R, String) {
        let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || Captured(writer.clone()))
            .with_ansi(false)
            .finish();
        let result = tracing::subscriber::with_default(subscriber, f);
        let logged = String::from_utf8(buffer.lock().unwrap().clone()).expect("utf-8 log");
        (result, logged)
    }

    #[test]
    fn a_non_lowercase_header_name_is_lowercased_and_logged() {
        let raw = b"ES-Topic: t\r\n\r\nbody";

        let (decoded, logged) = logged_during(|| decode(raw).expect("decode"));

        let (name, value) = &decoded.parts[0].headers.0[0];
        assert_eq!(name, "es-topic");
        assert!(matches!(name, Cow::Owned(_)));
        assert!(matches!(value, Cow::Borrowed(_)) && lies_within(raw, value.as_bytes()));
        assert!(logged.contains("WARN"), "{logged}");
        assert!(
            logged.contains("header ES-Topic was renamed to header es-topic"),
            "{logged}"
        );
    }

    /// `submit` counts parts before it decodes; only the decode may log the rename.
    #[test]
    fn counting_parts_does_not_log_a_rename() {
        let raw = b"Content-Type: multipart/x-es-bundle; boundary=B\r\n\r\n\
--B\r\nes-topic: a\r\n\r\nfirst\r\n--B--\r\n";
        let (count, logged) = logged_during(|| count_parts(raw).expect("count"));
        assert_eq!(count, 1);
        assert!(!logged.contains("renamed"), "{logged}");
    }

    /// The leader decodes what the client sent and replicates its own re-encoding, so the rename
    /// is logged once, on the leader, and not again by every member applying the entry.
    #[test]
    fn the_re_encoded_message_decodes_without_a_rename_warning() {
        let raw = b"ES-Topic: t\r\nES-Event-Kind: k\r\n\r\nbody";
        let (mut bundle, logged) = logged_during(|| decode(raw).expect("decode"));
        assert!(logged.contains("renamed"), "{logged}");

        bundle.headers.set(ES_INGESTED_AT, "1757548800000");
        let replicated = encode(&bundle);
        let (again, logged) = logged_during(|| decode(&replicated).expect("re-decode"));

        assert_eq!(again.parts, bundle.parts);
        assert!(!logged.contains("renamed"), "{logged}");
    }
}
