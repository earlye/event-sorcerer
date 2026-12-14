//! Gate 1: everything decidable from a bundle's bytes alone, checked on the leader *before* the
//! entry is proposed to RAFT.
//!
//! The split exists because `apply()` must be total. Once an entry commits, every replica must
//! apply it forever, including replicas that join later and replay it — so malformed input must
//! never reach the log. A *rejection* at apply time is fine (every replica independently decides
//! "no" and moves on); an `apply()` that errors or panics is not.
//!
//! Gate 1 failures are always fatal to the whole submission, in both atomicity modes. `es-atomic:
//! false` means "tolerate a rejected part," never "tolerate a malformed one" — dropping a
//! malformed part while committing the rest would hide the caller's bug permanently.
//!
//! Gate 2 (dedup, topic, authz, and the real per-part plugin invocation) runs inside `apply()`,
//! in `storage::demux`. [`structural_checks`] is public so it can re-derive this gate's verdict
//! from the replicated bytes.

use std::fmt;

use crate::kinds::is_ack_kind;
use crate::kinds::is_subscription_kind;
use crate::kinds::ACK;
use crate::kinds::ACKED_LINK;
use crate::kinds::ACKS_TOPIC;
use crate::kinds::NACK;
use crate::kinds::PROJECTION_ENTRY_DELETED;
use crate::kinds::PROJECTION_ENTRY_UPSERTED;
use crate::kinds::SUBSCRIPTION_KIND_PREFIX;
use crate::topic::CONSUMERS_TYPE;

use super::Bundle;
use super::Headers;
use super::PositionEntry;
use super::ES_ATOMIC;
use super::ES_CONSUMER;
use super::ES_DELETED_BY;
use super::ES_EVENT_KIND;
use super::ES_GET_DUPLICATE_POSITION;
use super::ES_GOVERNING_TTL;
use super::ES_HOP_COUNT;
use super::ES_ID;
use super::ES_INGESTED_AT;
use super::ES_LINKS;
use super::ES_META_PREFIX;
use super::ES_POSITIONS;
use super::ES_TOPIC;
use super::ES_TTL;
use super::GATE_ONE_OUTER_ONLY_HEADERS;
use super::OUTER_ONLY_HEADERS;
use super::PART_ONLY_HEADERS;

/// Which part of a submission a rejection condemns.
///
/// `es-atomic` governs **only** [`VerdictScope::Part`]. An actor with no publish rights does not
/// get 99 of 100 events through by setting `es-atomic: false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerdictScope {
    /// One event is bad; the rest of the bundle may be fine. Under `es-atomic: true` the bundle
    /// rolls back; under `false` this part is omitted and the rest commit.
    ///
    /// **A part-scoped verdict raised at *Gate 1* still fails the whole submission in both
    /// modes**, and that is not a gap left over from before the demux existed. Gate 1 is
    /// speculative and leader-local, so it has no authority to omit a part — only the demux,
    /// reading apply-visible state, can decide that a part is omitted rather than merely
    /// suspect. Honouring `es-atomic: false` here would mean *dropping* the verdict instead of
    /// acting on it: the part would be proposed, committed on every replica, and reported
    /// `applied`, silently turning a part-scoped validator off on a single-part bundle. The
    /// caller sees a 400 and retries; the split the header describes is enforced where it can
    /// be enforced authoritatively, in `storage::demux`.
    Part(usize),
    /// A cross-part invariant is violated (e.g. a bundle disabling a plugin without replacing
    /// it). Rejects the whole bundle *regardless* of `es-atomic`, because the verdict asserts a
    /// coupling between parts that `es-atomic: false` claimed did not exist.
    Bundle,
    /// The submission may not happen at all — no publish rights, actor suspended, group
    /// read-only. Rejects everything, `es-atomic` irrelevant, without inspecting parts.
    Submission,
}

impl fmt::Display for VerdictScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Part(i) => write!(f, "part {i}"),
            Self::Bundle => write!(f, "bundle"),
            Self::Submission => write!(f, "submission"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub scope: VerdictScope,
    pub reason: String,
}

impl Rejection {
    pub fn part(index: usize, reason: impl Into<String>) -> Self {
        Self {
            scope: VerdictScope::Part(index),
            reason: reason.into(),
        }
    }

    pub fn bundle(reason: impl Into<String>) -> Self {
        Self {
            scope: VerdictScope::Bundle,
            reason: reason.into(),
        }
    }

    pub fn submission(reason: impl Into<String>) -> Self {
        Self {
            scope: VerdictScope::Submission,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.scope, self.reason)
    }
}

/// Every rejection from one Gate 1 pass, reported together.
///
/// Deliberately a single aggregate rather than one report per bad part: a large bundle failing
/// validation must produce one diagnostic, not N. `~/c3` hit the fan-out version of this in
/// production and had to collapse it after the fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectionReport(Vec<Rejection>);

impl RejectionReport {
    pub fn new(rejections: Vec<Rejection>) -> Self {
        Self(rejections)
    }

    pub fn single(rejection: Rejection) -> Self {
        Self(vec![rejection])
    }

    pub fn rejections(&self) -> &[Rejection] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for RejectionReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "bundle rejected ({} problem", self.0.len())?;
        if self.0.len() != 1 {
            write!(f, "s")?;
        }
        write!(f, "): ")?;
        for (i, rejection) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, "; ")?;
            }
            write!(f, "{rejection}")?;
        }
        Ok(())
    }
}

impl std::error::Error for RejectionReport {}

/// Operator-set admission limits. event-sorcerer imposes none of its own — a bundle is bounded
/// by what one RAFT entry and one `apply()` pass can carry, which is a deployment property, not
/// something this crate should pick a number for.
///
/// These are **Gate 1 only**, deliberately. A limit consulted at apply time could make replicas
/// disagree about whether an already-committed entry is acceptable; one consulted before the
/// entry is proposed cannot, which is why this needs no group-wide agreement and a leader-local
/// setting is sufficient. The ordinary consequence is that the effective limit can change with
/// leadership, exactly as a rate limit would.
#[derive(Debug, Clone, Default)]
pub struct SubmissionLimits {
    pub max_encoded_bytes: Option<usize>,
    pub max_parts: Option<usize>,
}

/// A side-effect-free, speculative pre-check, run on the leader before anything is proposed.
///
/// **Not a correctness mechanism.** It is evaluated against leader-local state outside any
/// transaction and may be wrong in both directions: a false reject is safe (the caller retries),
/// and a false accept merely costs a commit, since Gate 2 re-decides authoritatively. Its whole
/// job is to keep the cheapest rejection in the system from being the most expensive — without
/// it, an actor with *no* publish rights would burn a full quorum round-trip and a durable log
/// entry before being told no, and that entry would sit in the log until compaction.
///
/// Implementations **must** be free of side effects: Gate 1 runs outside the transaction, so
/// anything written here survives a rejection. A validator that needs to *produce* state cannot
/// implement this and simply forgoes fast-rejection.
pub trait BundleValidator: Send + Sync {
    /// Returns every rejection this validator finds, at whatever scope applies. An empty vec
    /// means "no objection" — never "approved", since another validator may still object.
    fn validate(&self, bundle: &Bundle) -> Vec<Rejection>;
}

/// Runs Gate 1 over an already-decoded bundle.
///
/// Structural checks run first and short-circuit: if the bundle is malformed there is nothing
/// coherent for a validator to judge, and running validators over garbage invites them to
/// report confusing secondary failures.
///
/// Note what is *here* rather than in [`structural_checks`]: rejecting the caller-supplied
/// server-assigned headers (`es-ingested-at`, `es-governing-ttl`), the operator's part limit,
/// and [`gate_one_only_checks`]. None of these can run against an already-committed entry: the
/// leader stamps both headers itself before replicating, a limit is leader-local, and
/// [`gate_one_only_checks`] holds rules that `apply()` must never re-run on logged entries. So
/// Gate 2 re-runs [`structural_checks`] alone. The byte limit is [`check_encoded_size`], kept
/// separate so nothing encodes a bundle purely to measure it.
pub fn gate_one(
    bundle: &Bundle,
    limits: &SubmissionLimits,
    validators: &[&dyn BundleValidator],
) -> Result<(), RejectionReport> {
    let mut rejections = structural_checks(bundle);
    rejections.extend(gate_one_only_checks(bundle));
    if let Some(max) = limits.max_parts {
        if bundle.parts.len() > max {
            rejections.push(Rejection::submission(format!(
                "bundle has {} parts, over the {max}-part limit",
                bundle.parts.len()
            )));
        }
    }

    // Server-assigned, like an event's own provenance entry: the leader stamps one clock reading
    // that every replica then derives `observed-at` and `delete_after` from. A caller supplying
    // it is told so rather than having it silently overwritten, since a caller who believes they
    // control ingestion time has a bug worth hearing about.
    for name in [ES_INGESTED_AT, ES_GOVERNING_TTL] {
        if bundle.headers.contains(name) {
            rejections.push(Rejection::bundle(format!(
                "{name} is assigned by the server and must not be supplied"
            )));
        }
    }

    if rejections.is_empty() {
        for validator in validators {
            rejections.extend(validator.validate(bundle));
        }
    }

    if rejections.is_empty() {
        Ok(())
    } else {
        Err(RejectionReport(rejections))
    }
}

/// The byte limit, checked against a length the caller already has.
///
/// Separate from [`gate_one`] so nothing has to encode a bundle purely to measure it: the publish
/// path encodes once, for replication, and passes that length here.
///
/// Like the part limit, this is **Gate 1 only**. A limit is leader-local and may be changed or
/// differ between members, so consulting one at apply time could have two replicas disagree about
/// an entry that is already committed, or have a cap lowered after a large entry landed reject it
/// on replay.
pub fn check_encoded_size(encoded_len: usize, limits: &SubmissionLimits) -> Option<Rejection> {
    let max = limits.max_encoded_bytes?;
    (encoded_len > max).then(|| {
        Rejection::submission(format!(
            "bundle is {encoded_len} bytes, over the {max}-byte limit"
        ))
    })
}

/// Checks on a client's submission as sent, before anything is proposed: every header name, in
/// the outer header block and in each part, is lowercase, and a part's `content-length`, when it
/// has one, equals its body's length. `spans` are the parts' spans from
/// [`super::decode_with_spans`] of `message`.
///
/// The leader logs a client's message as sent, with only its stamp headers prepended, and those
/// bytes are what the log, the store and every reader get. The parsed headers that `apply()`
/// stores are lowercase, so a name in any other case would make the stored bytes and the stored
/// headers disagree. A wrong `content-length` would travel in those bytes into the streams that
/// `Content-Length` delimits (checkpoints and the WebSocket). `content-length` is not required:
/// a part is delimited by the boundary. Header values are not checked here.
///
/// Like [`gate_one`], these never run on a logged entry, because a bundle that the cluster
/// encodes itself carries no client bytes.
pub fn submission_checks(message: &[u8], spans: &[super::PartSpan]) -> Vec<Rejection> {
    let mut out = Vec::new();
    let unwrapped = matches!(spans, [only] if only.start == 0);
    if !unwrapped {
        let outer = match super::find_blank_line(message) {
            Some((head_end, _)) => &message[..head_end],
            None => message,
        };
        for name in uppercase_names(outer) {
            out.push(Rejection::bundle(format!(
                "header name {name:?} is not lowercase"
            )));
        }
    }
    for (index, span) in spans.iter().enumerate() {
        for name in uppercase_names(&message[span.start()..span.body_start()]) {
            out.push(Rejection::part(
                index,
                format!("header name {name:?} is not lowercase"),
            ));
        }
        let headers = match super::part_headers(message, *span) {
            Ok(headers) => headers,
            Err(e) => {
                out.push(Rejection::part(index, e.to_string()));
                continue;
            }
        };
        if let Some(declared) = headers.get(super::document::CONTENT_LENGTH) {
            let actual = span.body().len();
            if declared.trim().parse::<usize>() != Ok(actual) {
                out.push(Rejection::part(
                    index,
                    format!(
                        "{} is {declared:?}, but the body is {actual} bytes",
                        super::document::CONTENT_LENGTH
                    ),
                ));
            }
        }
    }
    out
}

/// The names in a raw header block that contain an ASCII uppercase letter, as they were sent.
/// Folded continuation lines carry no name, so they are skipped.
fn uppercase_names(block: &[u8]) -> Vec<String> {
    block
        .split(|&b| b == b'\n')
        .filter(|line| !matches!(line.first(), Some(b' ' | b'\t')))
        .filter_map(|line| {
            let colon = line.iter().position(|&b| b == b':')?;
            let name = &line[..colon];
            name.iter()
                .any(u8::is_ascii_uppercase)
                .then(|| String::from_utf8_lossy(name).trim().to_string())
        })
        .collect()
}

/// Syntax problems in one header set: values that cannot survive a header line, names that are
/// not tokens, and repeats.
///
/// The value check is what stops header injection. A raw CR or LF in a value would be written
/// verbatim by `encode`, terminating the header block early — so the leader's in-memory bundle
/// and the bundle every follower re-derives from the replicated bytes would differ. Gate 1
/// would then have judged a different bundle from the one that `submit_bundle` replicates.
/// What is deliberately *not* checked: percent-encoding validity. None of these headers are
/// free text, and demanding it would reject legitimate values such as
/// `content-type: text/csv; name=100%` or an `es-links` JSON containing a literal `%`.
/// `percent_encode`/`percent_decode` remain available for free-text headers that need them.
fn header_problems(headers: &Headers) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen: Vec<String> = Vec::new();

    for (name, value) in headers.iter() {
        // HTAB is allowed: it is a legal field-value byte, `encode` writes it unchanged, and
        // `decode` does not strip an interior one — so it cannot cause the divergence this check
        // exists to prevent. CR and LF can and do, which is the point.
        if let Some(bad) = value
            .bytes()
            .find(|b| *b != b'\t' && !(0x20..=0x7E).contains(b))
        {
            out.push(format!(
                "{name} contains a non-printable-ASCII byte {bad:#04x}; percent-encode it"
            ));
        }
        if name.is_empty()
            || name
                .bytes()
                .any(|b| !(0x21..=0x7E).contains(&b) || b == b':')
        {
            out.push(format!("header name {name:?} is not a valid token"));
        }

        let lower = name.to_ascii_lowercase();
        if seen.contains(&lower) {
            let message = format!("duplicate {lower}");
            if !out.contains(&message) {
                out.push(message);
            }
        } else {
            seen.push(lower);
        }
    }
    out
}

/// Whether `headers` carries an [`ES_LINKS`] object with an [`ACKED_LINK`] entry. The entry's
/// value is checked with every other link's, in [`structural_checks`].
fn names_acked_event(headers: &Headers) -> bool {
    headers.get(ES_LINKS).is_some_and(|raw| {
        matches!(
            serde_json::from_str::<serde_json::Value>(raw),
            Ok(serde_json::Value::Object(map)) if map.contains_key(ACKED_LINK)
        )
    })
}

/// `name` on the outer message must be `true` or `false` when present.
fn boolean_problem(bundle: &Bundle, name: &str) -> Option<Rejection> {
    let value = bundle.headers.get(name)?.trim();
    (!value.eq_ignore_ascii_case("true") && !value.eq_ignore_ascii_case("false"))
        .then(|| Rejection::bundle(format!("{name} must be `true` or `false`, got {value:?}")))
}

/// Checks that only [`gate_one`] runs, so that `apply()` never re-runs them on a logged entry:
/// `es-get-duplicate-position`'s value and placement, that every `es-positions` element is a
/// complete [`PositionEntry`], the topic control events' bodies
/// ([`crate::topic::gate_one_checks`]), that every projection write
/// ([`crate::topic::is_projection_entry`]) carries a valid [`super::ES_SOURCE_INDEX`], that
/// every `projection-entry.deleted` carries a UUID [`ES_DELETED_BY`] other than
/// [`super::ES_TTL_TIME_CHECK`], that no projection write carries [`ES_TTL`], that
/// [`super::ES_CONSENSUS`] appears only on a projection write, never on the outer message or on
/// another part, with a value that [`crate::topic::consensus_request`] accepts, that no
/// `projection-entry.upserted` carries [`ES_DELETED_BY`], that no part's kind is under
/// [`SUBSCRIPTION_KIND_PREFIX`], that a part is of kind [`ACK`] or [`NACK`] exactly when it is
/// on [`ACKS_TOPIC`], that a part of kind [`ACK`] or [`NACK`] has an [`ACKED_LINK`] link, that a
/// part carries a UUID [`ES_CONSUMER`] exactly when it is of kind [`ACK`] or [`NACK`], that the
/// outer message carries no [`ES_CONSUMER`], and that no part is on [`CONSUMERS_TYPE`]. Whether a
/// write's type lets it carry `es-consensus` needs the registry, so the publish path checks that.
/// Adding a check here cannot change how an existing log entry replays. A new check goes here,
/// not in [`structural_checks`].
fn gate_one_only_checks(bundle: &Bundle) -> Vec<Rejection> {
    let mut out = Vec::new();
    out.extend(boolean_problem(bundle, ES_GET_DUPLICATE_POSITION));
    out.extend(crate::topic::gate_one_checks(bundle));
    // A consumer belongs to one ack, so it goes on that ack's part. Here, and not in
    // `PART_ONLY_HEADERS`, so that a logged entry replays as before.
    if bundle.headers.contains(ES_CONSUMER) {
        out.push(Rejection::bundle(format!(
            "{ES_CONSUMER} describes one event and belongs on a part, not on the outer message"
        )));
    }
    if bundle.headers.contains(super::ES_CONSENSUS) {
        out.push(Rejection::bundle(format!(
            "{} is chosen per part and belongs on each projection write, not on the outer message",
            super::ES_CONSENSUS
        )));
    }

    for (index, part) in bundle.parts.iter().enumerate() {
        for name in GATE_ONE_OUTER_ONLY_HEADERS {
            if part.headers.contains(name) {
                out.push(Rejection::part(
                    index,
                    format!("{name} is only accepted on the outer message, not on a part"),
                ));
            }
        }

        let kind = part.headers.get(ES_EVENT_KIND);
        // Reserved for the WebSocket's subscription control documents, which a client reads as
        // events of these kinds. Unconditional, like the `es-meta-` header prefix, and not part
        // of the optional allow-list, so that no logged event can pass for one.
        if kind.is_some_and(|kind| is_subscription_kind(kind.trim())) {
            out.push(Rejection::part(
                index,
                format!("{ES_EVENT_KIND} is under the reserved prefix {SUBSCRIPTION_KIND_PREFIX}"),
            ));
        }
        // Acks live on their own reserved topic, and that topic holds nothing else, so that a
        // subscriber to the acked event's topic never receives an ack. Unconditional, like the
        // rule above.
        if let Some(kind) = kind {
            let on_acks_topic = part.headers.get(ES_TOPIC) == Some(ACKS_TOPIC);
            if is_ack_kind(kind) && !on_acks_topic {
                out.push(Rejection::part(
                    index,
                    format!("{ES_EVENT_KIND} {kind} is accepted only on topic {ACKS_TOPIC}"),
                ));
            } else if on_acks_topic && !is_ack_kind(kind) {
                out.push(Rejection::part(
                    index,
                    format!("topic {ACKS_TOPIC} accepts only kinds {ACK} and {NACK}"),
                ));
            }
            // Every ack names the event it acks and the consumer whose position it moves, and
            // nothing else names a consumer.
            if is_ack_kind(kind) {
                if !names_acked_event(&part.headers) {
                    out.push(Rejection::part(
                        index,
                        format!("{ES_EVENT_KIND} {kind} needs an {ES_LINKS} entry {ACKED_LINK:?}"),
                    ));
                }
                match part.headers.get(ES_CONSUMER) {
                    None => out.push(Rejection::part(
                        index,
                        format!("{ES_EVENT_KIND} {kind} needs {ES_CONSUMER}"),
                    )),
                    Some(consumer) if crate::parse_consumer(consumer).is_none() => {
                        out.push(Rejection::part(
                            index,
                            format!("{ES_CONSUMER} must be a UUID, got {consumer:?}"),
                        ));
                    }
                    Some(_) => {}
                }
            } else if part.headers.contains(ES_CONSUMER) {
                out.push(Rejection::part(
                    index,
                    format!("{ES_CONSUMER} is accepted only on kinds {ACK} and {NACK}"),
                ));
            }
        }
        // Only `apply()` writes `es.consumers`, from acks.
        if part.headers.get(ES_TOPIC) == Some(CONSUMERS_TYPE) {
            out.push(Rejection::part(
                index,
                format!("topic {CONSUMERS_TYPE} is written only by apply(), from acks"),
            ));
        }
        if kind.is_some_and(crate::topic::is_projection_entry) {
            if let Err(e) = crate::topic::source_index(&part.headers) {
                out.push(Rejection::part(index, e));
            }
            if part.headers.contains(ES_TTL) {
                out.push(Rejection::part(
                    index,
                    format!(
                        "{ES_TTL} is not accepted on a projection write: a row's lifetime comes \
                         from its projection type"
                    ),
                ));
            }
            if let Err(e) = crate::topic::consensus_request(&part.headers) {
                out.push(Rejection::part(index, e));
            }
        } else if part.headers.contains(super::ES_CONSENSUS) {
            out.push(Rejection::part(
                index,
                format!(
                    "{} is accepted only on a projection write",
                    super::ES_CONSENSUS
                ),
            ));
        }
        // A missing value is an error, so that a caller who wants no retention request says
        // `null` rather than leaving it to a default.
        if !kind.is_some_and(crate::topic::is_projection_entry) && !part.headers.contains(ES_TTL) {
            out.push(Rejection::part(
                index,
                format!("{ES_TTL} is required: an ISO 8601 duration such as PT1H, or null for no request"),
            ));
        }
        if kind == Some(PROJECTION_ENTRY_DELETED) {
            match crate::topic::deleted_by(&part.headers) {
                Err(e) => out.push(Rejection::part(index, e)),
                Ok(deleted_by) if deleted_by == super::ES_TTL_TIME_CHECK => {
                    out.push(Rejection::part(
                        index,
                        format!(
                            "{ES_DELETED_BY} {deleted_by} is reserved for rows that expire by \
                             TTL; a client delete may not use it"
                        ),
                    ));
                }
                Ok(_) => {}
            }
        }
        if kind == Some(PROJECTION_ENTRY_UPSERTED) && part.headers.contains(ES_DELETED_BY) {
            out.push(Rejection::part(
                index,
                format!(
                    "{ES_DELETED_BY} is not accepted on {PROJECTION_ENTRY_UPSERTED}: only a \
                     delete carries it"
                ),
            ));
        }

        // `structural_checks` has already rejected a value that is not a JSON array.
        let Some(Ok(entries)) = part
            .headers
            .get(ES_POSITIONS)
            .map(serde_json::from_str::<Vec<serde_json::Value>>)
        else {
            continue;
        };
        for (i, entry) in entries.into_iter().enumerate() {
            if let Err(e) = serde_json::from_value::<PositionEntry>(entry) {
                out.push(Rejection::part(
                    index,
                    format!("{ES_POSITIONS}[{i}] is not a complete position: {e}"),
                ));
            }
        }
    }
    out
}

/// Checks that hold for any well-formed bundle, whether freshly submitted or read back out of
/// the log. Public because Gate 2 re-runs exactly these inside `apply()`; anything that would
/// reject an already-committed entry — an operator limit, the server-assigned stamp — belongs in
/// [`gate_one`] or [`check_encoded_size`] instead. That includes any new check: tightening this
/// function changes how existing log entries replay, so a new rule goes in
/// [`gate_one_only_checks`].
pub fn structural_checks(bundle: &Bundle) -> Vec<Rejection> {
    let mut out = Vec::new();

    out.extend(
        header_problems(&bundle.headers)
            .into_iter()
            .map(Rejection::bundle),
    );

    if bundle.parts.is_empty() {
        out.push(Rejection::submission("bundle contains no events"));
    }

    out.extend(boolean_problem(bundle, ES_ATOMIC));

    // Per-event headers on the outer message are rejected for the same reason outer-only
    // headers on a part are: a caller who sets `es-topic` once on the envelope expecting it to
    // apply to every part would otherwise have it silently dropped while each part is rejected
    // for missing the header they thought they had supplied.
    for name in PART_ONLY_HEADERS {
        if bundle.headers.contains(name) {
            out.push(Rejection::bundle(format!(
                "{name} describes one event and belongs on a part, not on the outer message"
            )));
        }
    }

    for (index, part) in bundle.parts.iter().enumerate() {
        for name in OUTER_ONLY_HEADERS {
            if part.headers.contains(name) {
                out.push(Rejection::part(
                    index,
                    format!("{name} is only accepted on the outer message, not on a part"),
                ));
            }
        }

        for (name, _) in part.headers.iter() {
            if name.to_ascii_lowercase().starts_with(ES_META_PREFIX) {
                out.push(Rejection::part(
                    index,
                    format!("{name} is under the reserved prefix {ES_META_PREFIX}"),
                ));
            }
        }

        out.extend(
            header_problems(&part.headers)
                .into_iter()
                .map(|problem| Rejection::part(index, problem)),
        );

        for name in [ES_TOPIC, ES_ID, ES_EVENT_KIND] {
            match part.headers.get(name) {
                None => out.push(Rejection::part(index, format!("missing required {name}"))),
                Some(value) if value.trim().is_empty() => {
                    out.push(Rejection::part(index, format!("{name} is empty")));
                }
                Some(_) => {}
            }
        }

        if let Some(id) = part.headers.get(ES_ID) {
            if !id.trim().is_empty() && uuid::Uuid::parse_str(id.trim()).is_err() {
                out.push(Rejection::part(
                    index,
                    format!("{ES_ID} must be a UUID, got {id:?}"),
                ));
            }
        }

        if let Some(links) = part.headers.get(ES_LINKS) {
            match serde_json::from_str::<serde_json::Value>(links) {
                Ok(serde_json::Value::Object(map)) => {
                    for (key, value) in map {
                        if !value.is_string() {
                            out.push(Rejection::part(
                                index,
                                format!("{ES_LINKS}[{key:?}] must be an event id string"),
                            ));
                        }
                    }
                }
                Ok(_) => out.push(Rejection::part(
                    index,
                    format!("{ES_LINKS} must be a JSON object"),
                )),
                Err(e) => out.push(Rejection::part(
                    index,
                    format!("{ES_LINKS} is not valid JSON: {e}"),
                )),
            }
        }

        if let Some(positions) = part.headers.get(ES_POSITIONS) {
            match serde_json::from_str::<serde_json::Value>(positions) {
                // Each element's shape is checked by `gate_one_only_checks`, not here.
                Ok(serde_json::Value::Array(_)) => {}
                Ok(_) => out.push(Rejection::part(
                    index,
                    format!("{ES_POSITIONS} must be a JSON array"),
                )),
                Err(e) => out.push(Rejection::part(
                    index,
                    format!("{ES_POSITIONS} is not valid JSON: {e}"),
                )),
            }
        }

        if let Some(hops) = part.headers.get(ES_HOP_COUNT) {
            if hops.trim().parse::<u32>().is_err() {
                out.push(Rejection::part(
                    index,
                    format!("{ES_HOP_COUNT} must be a non-negative integer, got {hops:?}"),
                ));
            }
        }

        // Checked here rather than at Gate 2 so a caller who fat-fingers a retention is told on
        // the connection. Gate 2 clamps it against the governing ceiling, but an unparseable
        // value there would have to be treated as "no request" — silently granting the longest
        // retention the group allows, which is the wrong way for this to fail.
        if let Some(requested) = part.headers.get(ES_TTL) {
            if let Err(reason) = check_es_ttl(requested) {
                out.push(Rejection::part(index, reason));
            }
        }
    }

    out
}

/// Why `value` is not an acceptable [`ES_TTL`]: an ISO 8601 duration of at most
/// [`crate::duration::MAX_TTL`], or the text `null` for no request.
pub fn check_es_ttl(value: &str) -> Result<(), String> {
    let requested = crate::duration::parse_nullable(value).map_err(|e| {
        format!("{ES_TTL} must be an ISO 8601 duration such as PT1H, or null: {e}, got {value:?}")
    })?;
    crate::duration::check_ttl_or_never(ES_TTL, requested)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Headers;
    use crate::Part;

    fn good_part() -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(ES_EVENT_KIND, "test.happened");
        headers.push(ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(ES_TOPIC, "t");
        headers.push(ES_TTL, "null");
        Part::new(headers, b"body".to_vec())
    }

    fn check(bundle: &Bundle) -> Result<(), RejectionReport> {
        gate_one(bundle, &SubmissionLimits::default(), &[])
    }

    fn reasons(report: &RejectionReport) -> Vec<String> {
        report.rejections().iter().map(|r| r.to_string()).collect()
    }

    fn submission(raw: &[u8]) -> Vec<String> {
        let (_, spans) = crate::decode_with_spans(raw).expect("decode");
        submission_checks(raw, &spans)
            .iter()
            .map(|r| r.to_string())
            .collect()
    }

    #[test]
    fn a_header_name_that_is_not_lowercase_is_rejected_wherever_it_is() {
        assert_eq!(
            submission(
                b"Content-Type: multipart/x-es-bundle; boundary=B\r\n\r\n\
                  --B\r\nes-id: a\r\nX-Note: Mixed Case Value\r\n\r\nx\r\n--B--"
            ),
            [
                "bundle: header name \"Content-Type\" is not lowercase",
                "part 0: header name \"X-Note\" is not lowercase",
            ]
        );
        assert_eq!(
            submission(b"ES-Topic: t\r\n folded: continuation\r\n\r\nbody"),
            ["part 0: header name \"ES-Topic\" is not lowercase"]
        );
        assert!(submission(b"es-topic: t\r\nx-note: Any Value\r\n\r\nbody").is_empty());
    }

    #[test]
    fn a_content_length_must_match_its_body_when_present() {
        let wrapped = |length: &str| {
            format!(
                "content-type: multipart/x-es-bundle; boundary=B\r\n\r\n\
                 --B\r\ncontent-length: {length}\r\n\r\nfive!\r\n--B\r\n\r\nno length\r\n--B--"
            )
        };
        assert!(submission(wrapped("5").as_bytes()).is_empty());
        assert_eq!(
            submission(wrapped("4").as_bytes()),
            ["part 0: content-length is \"4\", but the body is 5 bytes"]
        );
        assert_eq!(
            submission(wrapped("five").as_bytes()),
            ["part 0: content-length is \"five\", but the body is 5 bytes"]
        );
        assert!(submission(b"es-id: a\r\ncontent-length: 4\r\n\r\nbody").is_empty());
        assert_eq!(
            submission(b"es-id: a\r\ncontent-length: 3\r\n\r\nbody"),
            ["part 0: content-length is \"3\", but the body is 4 bytes"]
        );
    }

    #[test]
    fn accepts_a_well_formed_bundle() {
        let bundle = Bundle::new(Headers::new(), vec![good_part(), good_part()]);
        assert!(check(&bundle).is_ok());
    }

    #[test]
    fn rejects_a_part_missing_required_headers() {
        let bundle = Bundle::single(Part::new(Headers::new(), b"x".to_vec()));
        let report = check(&bundle).expect_err("should reject");
        assert_eq!(report.len(), 4, "{report}");
        assert!(reasons(&report).iter().all(|r| r.starts_with("part 0:")));
        assert!(reasons(&report).iter().any(|r| r.contains(ES_TTL)));
    }

    #[test]
    fn reports_every_bad_part_in_one_aggregate_report() {
        let bundle = Bundle::new(
            Headers::new(),
            vec![
                good_part(),
                Part::new(Headers::new(), b"x".to_vec()),
                Part::new(Headers::new(), b"y".to_vec()),
            ],
        );
        let report = check(&bundle).expect_err("should reject");
        let text = report.to_string();
        assert!(text.starts_with("bundle rejected (8 problems):"), "{text}");
        assert!(text.contains("part 1:") && text.contains("part 2:"));
    }

    #[test]
    fn rejects_a_non_uuid_event_id() {
        let mut part = good_part();
        part.headers.set(ES_ID, "not-a-uuid");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert!(report.to_string().contains("must be a UUID"));
    }

    #[test]
    fn rejects_malformed_links_and_positions() {
        let mut part = good_part();
        part.headers.push(ES_LINKS, "[\"not\", \"an object\"]");
        part.headers.push(ES_POSITIONS, "{\"not\": \"an array\"}");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert_eq!(report.len(), 2);
        assert!(report.to_string().contains("must be a JSON object"));
        assert!(report.to_string().contains("must be a JSON array"));
    }

    fn complete_position() -> serde_json::Value {
        serde_json::json!({
            "group": "019f6760-0000-7000-8000-0000000000e1",
            "index": 91,
            "part": 0,
            "topic": "t",
            "observed-at": 1_757_548_800_000_i64,
            "group-observed-at": 1_757_548_799_000_i64,
        })
    }

    #[test]
    fn accepts_complete_positions() {
        let mut part = good_part();
        let positions = serde_json::json!([complete_position(), complete_position()]);
        part.headers.push(ES_POSITIONS, positions.to_string());
        assert!(check(&Bundle::single(part)).is_ok());
    }

    /// An entry travels complete or not at all, so a missing field is as malformed as a
    /// non-object.
    #[test]
    fn rejects_a_position_missing_any_field() {
        for field in [
            "group",
            "index",
            "part",
            "topic",
            "observed-at",
            "group-observed-at",
        ] {
            let mut entry = complete_position();
            entry.as_object_mut().expect("object").remove(field);
            let mut part = good_part();
            part.headers.push(
                ES_POSITIONS,
                serde_json::json!([complete_position(), entry]).to_string(),
            );
            let report = check(&Bundle::single(part)).expect_err("should reject");
            assert_eq!(report.len(), 1, "{field}: {report}");
            assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
            let text = report.to_string();
            assert!(
                text.contains("es-positions[1]") && text.contains(field),
                "{field}: {text}"
            );
        }
    }

    #[test]
    fn rejects_a_position_that_is_not_an_object_or_has_a_mistyped_field() {
        for (field, value) in [
            ("index", serde_json::json!(-1)),
            ("part", serde_json::json!("0")),
            ("group", serde_json::json!(7)),
            ("group", serde_json::json!("foo")),
            ("observed-at", serde_json::json!("2026-12-02T00:00:00Z")),
        ] {
            let mut entry = complete_position();
            entry[field] = value;
            let mut part = good_part();
            part.headers
                .push(ES_POSITIONS, serde_json::json!([entry]).to_string());
            let report = check(&Bundle::single(part)).expect_err("should reject");
            assert!(report.to_string().contains("es-positions[0]"), "{field}");
        }

        let mut part = good_part();
        part.headers.push(ES_POSITIONS, "[42]");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert!(report.to_string().contains("es-positions[0]"), "{report}");
    }

    #[test]
    fn rejects_a_link_value_that_is_not_an_id_string() {
        let mut part = good_part();
        part.headers.push(ES_LINKS, "{\"physical\": 42}");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert!(report.to_string().contains("must be an event id string"));
    }

    #[test]
    fn rejects_es_atomic_on_a_part_but_allows_it_on_the_outer_message() {
        let mut part = good_part();
        part.headers.push(ES_ATOMIC, "false");
        let bundle = Bundle::new(Headers::new(), vec![part, good_part()]);
        let report = check(&bundle).expect_err("should reject");
        assert!(report
            .to_string()
            .contains("only accepted on the outer message"));

        let mut outer = Headers::new();
        outer.push(ES_ATOMIC, "false");
        assert!(check(&Bundle::new(outer, vec![good_part()])).is_ok());
    }

    /// A checkpoint renders an event's stored headers beside its own `es-meta-*` bookkeeping, so
    /// a part carrying one under that prefix would be read back as bookkeeping.
    #[test]
    fn rejects_a_part_header_under_the_reserved_prefix() {
        for name in ["es-meta-log-index", "ES-META-anything"] {
            let mut part = good_part();
            part.headers.push(name, "1");
            let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
                .expect_err("should reject");
            assert_eq!(report.len(), 1, "{report}");
            assert!(
                report.to_string().contains("part 1: es-meta-")
                    && report.to_string().contains("reserved prefix"),
                "{report}"
            );
        }
    }

    #[test]
    fn rejects_a_part_kind_under_the_reserved_subscription_prefix() {
        for kind in ["es.subscription.caught-up", "es.subscription.anything"] {
            let mut part = good_part();
            part.headers.set(ES_EVENT_KIND, kind);
            let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
                .expect_err("should reject");
            assert_eq!(report.len(), 1, "{report}");
            assert!(
                report.to_string().contains("part 1: es-event-kind")
                    && report
                        .to_string()
                        .contains("reserved prefix es.subscription."),
                "{report}"
            );
        }
        let mut near = good_part();
        near.headers.set(ES_EVENT_KIND, "es.subscriptions");
        assert!(check(&Bundle::new(Headers::new(), vec![near])).is_ok());
    }

    /// A part of `kind` on `topic`, which names an acked event and a consumer when `kind` is an
    /// ack kind.
    fn ack_part(kind: &'static str, topic: &'static str) -> Part<'static> {
        let mut part = good_part();
        part.headers.set(ES_EVENT_KIND, kind);
        part.headers.set(ES_TOPIC, topic);
        if is_ack_kind(kind) {
            part.headers.push(
                ES_LINKS,
                format!(r#"{{"{ACKED_LINK}":"{}"}}"#, uuid::Uuid::now_v7()),
            );
            part.headers
                .push(ES_CONSUMER, uuid::Uuid::now_v7().to_string());
        }
        part
    }

    #[test]
    fn an_ack_or_nack_needs_an_acks_link() {
        for kind in ["ack", "nack"] {
            let acked = uuid::Uuid::now_v7();
            for links in [
                None,
                Some("{}".to_string()),
                Some(format!(r#"{{"acked":"{acked}"}}"#)),
            ] {
                let mut part = good_part();
                part.headers.set(ES_EVENT_KIND, kind);
                part.headers.set(ES_TOPIC, ACKS_TOPIC);
                part.headers
                    .push(ES_CONSUMER, uuid::Uuid::now_v7().to_string());
                if let Some(links) = &links {
                    part.headers.push(ES_LINKS, links.clone());
                }
                let report = check(&Bundle::single(part)).expect_err("should reject");
                assert_eq!(report.len(), 1, "{links:?}: {report}");
                assert!(
                    report
                        .to_string()
                        .contains(r#"needs an es-links entry "acks""#),
                    "{links:?}: {report}"
                );
            }
        }
    }

    #[test]
    fn an_ack_or_nack_needs_a_uuid_consumer() {
        for kind in ["ack", "nack"] {
            let mut part = good_part();
            part.headers.set(ES_EVENT_KIND, kind);
            part.headers.set(ES_TOPIC, ACKS_TOPIC);
            let report = check(&Bundle::single(part)).expect_err("should reject");
            assert!(report.to_string().contains("needs es-consumer"), "{report}");

            for bad in ["", "not-a-uuid", "0193b2f4"] {
                let mut part = ack_part(kind, "es.acks");
                part.headers.set(ES_CONSUMER, bad);
                let report = check(&Bundle::single(part)).expect_err("should reject");
                assert!(
                    report.to_string().contains("es-consumer must be a UUID"),
                    "{bad:?}: {report}"
                );
            }

            // Any version is accepted, not only the recommended v7.
            for good in [
                uuid::Uuid::now_v7().to_string(),
                "6f1c2a4e-8d0b-4c3a-9e7f-1b2d3c4e5f60".to_string(),
                uuid::Uuid::nil().to_string(),
            ] {
                let mut part = ack_part(kind, "es.acks");
                part.headers.set(ES_CONSUMER, good.clone());
                let checked = check(&Bundle::single(part));
                assert!(checked.is_ok(), "{good}: {checked:?}");
            }
        }
    }

    #[test]
    fn rejects_a_consumer_on_any_other_kind() {
        for kind in [
            "test.happened",
            "topic.created",
            "projection-entry.upserted",
        ] {
            let mut part = good_part();
            part.headers.set(ES_EVENT_KIND, kind);
            part.headers
                .push(ES_CONSUMER, uuid::Uuid::now_v7().to_string());
            let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
                .expect_err("should reject");
            assert!(
                report
                    .rejections()
                    .iter()
                    .any(|r| r.scope == VerdictScope::Part(1)
                        && r.reason
                            .contains("es-consumer is accepted only on kinds ack and nack")),
                "{kind}: {report}"
            );
        }
    }

    #[test]
    fn rejects_a_consumer_on_the_outer_message() {
        let mut headers = Headers::new();
        headers.push(ES_CONSUMER, uuid::Uuid::now_v7().to_string());
        let bundle = Bundle::new(
            headers,
            vec![ack_part("ack", ACKS_TOPIC), ack_part("nack", ACKS_TOPIC)],
        );
        let report = check(&bundle).expect_err("should reject");
        assert!(
            report
                .to_string()
                .contains("es-consumer describes one event and belongs on a part"),
            "{report}"
        );
    }

    #[test]
    fn rejects_every_part_on_the_consumer_positions() {
        for kind in [
            "projection-entry.upserted",
            "projection-entry.deleted",
            "test.happened",
        ] {
            let mut part = good_part();
            part.headers.set(ES_EVENT_KIND, kind);
            part.headers.set(ES_TOPIC, CONSUMERS_TYPE);
            part.headers.push(crate::ES_SOURCE_INDEX, "1");
            part.headers
                .push(ES_DELETED_BY, uuid::Uuid::now_v7().to_string());
            let report = check(&Bundle::single(part)).expect_err("should reject");
            assert!(
                report
                    .to_string()
                    .contains("topic es.consumers is written only by apply()"),
                "{kind}: {report}"
            );
        }
    }

    #[test]
    fn rejects_an_ack_or_nack_off_the_acks_topic() {
        for kind in ["ack", "nack"] {
            let part = ack_part(kind, "orders");
            let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
                .expect_err("should reject");
            assert_eq!(report.len(), 1, "{report}");
            assert!(
                report.to_string().contains("part 1: es-event-kind")
                    && report
                        .to_string()
                        .contains("accepted only on topic es.acks"),
                "{report}"
            );
        }
        for kind in ["ack", "nack"] {
            let checked = check(&Bundle::single(ack_part(kind, "es.acks")));
            assert!(checked.is_ok(), "{checked:?}");
        }
        let near = ack_part("acks", "orders");
        assert!(check(&Bundle::new(Headers::new(), vec![near])).is_ok());
    }

    #[test]
    fn rejects_any_other_kind_on_the_acks_topic() {
        for kind in ["test.happened", "acks", "topic.created"] {
            let part = ack_part(kind, "es.acks");
            let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
                .expect_err("should reject");
            assert!(
                report
                    .rejections()
                    .iter()
                    .any(|r| r.scope == VerdictScope::Part(1)
                        && r.reason
                            .contains("topic es.acks accepts only kinds ack and nack")),
                "{report}"
            );
        }
        // Not `es.ack`: every other name under `es.` is refused as reserved for the core.
        let near = ack_part("test.happened", "acks");
        assert!(check(&Bundle::new(Headers::new(), vec![near])).is_ok());
    }

    /// An unwrapped single event arrives with both kinds of header flattened together, but
    /// `decode` splits them by role before validation ever sees them — so an outer-only header on
    /// a part is always misplaced, with no exemption. The previous exemption keyed off
    /// `part.headers == bundle.headers`, which stopped holding the moment the leader stamped the
    /// bundle, making Gate 1's own checks unable to run on the bytes it had just replicated.
    #[test]
    fn an_unwrapped_event_validates_after_decode_splits_its_headers() {
        let raw = b"es-atomic: true\r\nes-event-kind: test.happened\r\nes-topic: t\r\n\
es-ttl: null\r\nes-id: 019f8c19-0000-7000-8000-000000000000\r\n\r\nbody";
        let bundle = crate::decode(raw).expect("decode");
        assert!(check(&bundle).is_ok(), "{:?}", check(&bundle).err());
    }

    /// Per-event headers on the outer message are rejected, the mirror of the rule above: a
    /// caller setting `es-topic` once on an envelope expecting it to cover every part would
    /// otherwise have it silently dropped while each part is rejected for missing it.
    #[test]
    fn rejects_per_event_headers_on_the_outer_message() {
        let mut outer = Headers::new();
        outer.push(ES_TOPIC, "t");
        let bundle = Bundle::new(outer, vec![good_part(), good_part()]);
        let report = check(&bundle).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(report.to_string().contains("belongs on a part"));
    }

    /// Gate 2 re-runs `structural_checks` on the replicated bytes, so those checks must not
    /// reject what the leader itself produced — in particular the `es-ingested-at` stamp.
    #[test]
    fn structural_checks_pass_on_a_stamped_re_encoded_bundle() {
        let raw = b"es-atomic: false\r\nes-event-kind: test.happened\r\nes-topic: t\r\n\
es-ttl: null\r\nes-id: 019f8c19-0000-7000-8000-000000000000\r\n\r\nbody";
        let mut bundle = crate::decode(raw).expect("decode");
        assert!(check(&bundle).is_ok());

        bundle.headers.set(crate::ES_INGESTED_AT, "1757548800000");
        bundle.headers.set(crate::ES_GOVERNING_TTL, "P90D");
        let encoded = crate::encode(&bundle);
        let replicated = crate::decode(&encoded).expect("decode");

        assert!(
            structural_checks(&replicated).is_empty(),
            "gate 2 must not reject an entry the leader already committed"
        );
        // Gate 1, by contrast, still rejects it — the stamp is the server's to set.
        assert!(check(&replicated).is_err());
    }

    /// Both server-assigned headers are refused on the way in, not silently overwritten: a
    /// caller who believes they control retention has a bug worth hearing about, and the
    /// governing ceiling is the group's to set, not the publisher's.
    #[test]
    fn rejects_a_caller_supplied_governing_ttl() {
        let mut outer = Headers::new();
        outer.push(ES_GOVERNING_TTL, "PT1S");
        let bundle = Bundle::new(outer, vec![good_part()]);

        let report = check(&bundle).expect_err("should reject");

        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(reasons(&report)[0].contains(ES_GOVERNING_TTL));
        // Gate 2 must not re-raise it, or a stamped entry would be rejected after committing.
        assert!(structural_checks(&bundle).is_empty());
    }

    /// `good_part` carries `es-ttl: null`: the header is required, and `null` is "no request".
    fn with_es_ttl(value: Option<&str>) -> Bundle<'static> {
        let mut headers = Headers::new();
        headers.push(ES_EVENT_KIND, "test.happened");
        headers.push(ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(ES_TOPIC, "t");
        if let Some(value) = value {
            headers.push(ES_TTL, value.to_string());
        }
        Bundle::single(Part::new(headers, b"body".to_vec()))
    }

    #[test]
    fn rejects_an_es_ttl_that_is_not_an_iso_8601_duration_or_null() {
        for bad in [
            "soon",
            "-1",
            "1000",
            "1.5",
            "",
            "NULL",
            "PT1.5M",
            "P1Y",
            "P1M",
            "PT0.0005S",
            "PT-5S",
            "P366000D",
        ] {
            let report = check(&with_es_ttl(Some(bad)));
            assert!(report.is_err(), "{bad:?} should be rejected");
            let report = report.unwrap_err();

            assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
            assert!(reasons(&report)[0].contains(ES_TTL), "{bad:?}");
        }
    }

    #[test]
    fn an_es_ttl_is_required_and_a_missing_one_is_not_never() {
        let report = check(&with_es_ttl(None)).expect_err("missing es-ttl");

        assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
        assert!(reasons(&report)[0].contains(ES_TTL), "{report}");
        assert!(reasons(&report)[0].contains("required"), "{report}");
        // `structural_checks` does not require it, because `apply()` re-runs them on every
        // logged entry. `apply()` enforces the header itself, and Gate 1 enforces it on
        // submission.
        assert!(structural_checks(&with_es_ttl(None)).is_empty());
    }

    #[test]
    fn accepts_an_es_ttl_duration_or_null() {
        for good in ["PT0S", "PT1H", "P90D", "PT0.5S", "P1W", "P1DT12H", "null"] {
            assert!(check(&with_es_ttl(Some(good))).is_ok(), "{good}");
        }
    }

    #[test]
    fn accepts_a_zero_es_ttl() {
        // Zero is "expire at ingestion", not a malformed value — an odd thing to ask for, but a
        // coherent one, and rejecting it would be the gate inventing policy.
        assert!(check(&with_es_ttl(Some("PT0S"))).is_ok());
    }

    #[test]
    fn rejects_es_ttl_on_the_outer_message() {
        // Retention is per event. A caller setting it once on the envelope expecting it to
        // apply to every part would otherwise have it silently dropped, and every part would
        // quietly take the governing ceiling instead.
        let mut outer = Headers::new();
        outer.push(ES_TTL, "PT1S");
        let bundle = Bundle::new(outer, vec![good_part()]);

        let report = check(&bundle).expect_err("should reject");

        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(reasons(&report)[0].contains(ES_TTL));
    }

    #[test]
    fn rejects_a_governing_ttl_on_a_part() {
        let mut part = good_part();
        part.headers.push(ES_GOVERNING_TTL, "PT1S");
        let bundle = Bundle::new(Headers::new(), vec![part]);

        let report = check(&bundle).expect_err("should reject");

        assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
    }

    #[test]
    fn rejects_a_non_boolean_es_atomic() {
        let mut outer = Headers::new();
        outer.push(ES_ATOMIC, "maybe");
        let bundle = Bundle::new(outer, vec![good_part()]);
        let report = check(&bundle).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
    }

    #[test]
    fn es_get_duplicate_position_is_a_boolean_on_the_outer_message_only() {
        for value in ["true", "false", "FALSE"] {
            let mut outer = Headers::new();
            outer.push(ES_GET_DUPLICATE_POSITION, value);
            assert!(
                check(&Bundle::new(outer, vec![good_part()])).is_ok(),
                "{value}"
            );
        }

        let mut outer = Headers::new();
        outer.push(ES_GET_DUPLICATE_POSITION, "sometimes");
        let report = check(&Bundle::new(outer, vec![good_part()])).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(report.to_string().contains(ES_GET_DUPLICATE_POSITION));

        let mut part = good_part();
        part.headers.push(ES_GET_DUPLICATE_POSITION, "false");
        let report = check(&Bundle::new(Headers::new(), vec![good_part(), part]))
            .expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Part(1));
        assert!(report
            .to_string()
            .contains("only accepted on the outer message"));
    }

    /// The `es-positions` element check and the `es-get-duplicate-position` checks are Gate 1
    /// only. `apply()` re-runs `structural_checks` on every logged entry, so adding one of these
    /// checks there would change how existing entries replay.
    #[test]
    fn structural_checks_do_not_run_the_gate_one_only_checks() {
        let mut part = good_part();
        part.headers.push(ES_POSITIONS, "[{}]");
        part.headers.push(ES_GET_DUPLICATE_POSITION, "false");
        let mut outer = Headers::new();
        outer.push(ES_GET_DUPLICATE_POSITION, "sometimes");
        let bundle = Bundle::new(outer, vec![part]);

        assert!(structural_checks(&bundle).is_empty());
        let report = check(&bundle).expect_err("gate 1 should reject");
        assert_eq!(report.len(), 3, "{report}");
    }

    /// An unwrapped single event carries it beside the event's own headers; `decode` must sort
    /// it to the outer message, as it does `es-atomic`.
    #[test]
    fn an_unwrapped_event_carries_es_get_duplicate_position_on_the_outer_message() {
        let raw = b"es-get-duplicate-position: false\r\nes-event-kind: test.happened\r\n\
es-topic: t\r\nes-ttl: null\r\nes-id: 019f8c19-0000-7000-8000-000000000000\r\n\r\nbody";
        let bundle = crate::decode(raw).expect("decode");
        assert!(check(&bundle).is_ok(), "{:?}", check(&bundle).err());
        assert!(!bundle.gets_duplicate_position());
        assert!(crate::decode(b"es-event-kind: k\r\n\r\n")
            .expect("decode")
            .gets_duplicate_position());
    }

    #[test]
    fn enforces_operator_set_limits_only_when_configured() {
        let bundle = Bundle::new(Headers::new(), vec![good_part(), good_part()]);
        assert!(gate_one(&bundle, &SubmissionLimits::default(), &[]).is_ok());
        assert!(check_encoded_size(10_000_000, &SubmissionLimits::default()).is_none());

        let limits = SubmissionLimits {
            max_encoded_bytes: Some(16),
            max_parts: Some(1),
        };
        let report = gate_one(&bundle, &limits, &[]).expect_err("should reject");
        assert_eq!(report.len(), 1);
        assert_eq!(report.rejections()[0].scope, VerdictScope::Submission);
        assert!(report.to_string().contains("2 parts"));

        let too_big = check_encoded_size(1024, &limits).expect("over the byte limit");
        assert_eq!(too_big.scope, VerdictScope::Submission);
    }

    /// Regression: a CR or LF in an *outer* header value was never checked. `encode` writes it
    /// verbatim, terminating the header block early and swallowing the `Content-Type` it had just
    /// set — so the leader's in-memory bundle and the bundle every follower re-derives from the
    /// replicated bytes differ. Gate 1 would then have judged a different bundle
    /// from the one that `submit_bundle` replicates.
    #[test]
    fn rejects_a_crlf_injection_in_an_outer_header_value() {
        let mut outer = Headers::new();
        outer.push("x-note", "a\r\n\r\nes-topic: injected");
        let bundle = Bundle::new(outer, vec![good_part()]);
        let report = check(&bundle).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(report.to_string().contains("non-printable-ASCII"));
    }

    #[test]
    fn rejects_a_crlf_injection_in_a_part_header_value() {
        let mut part = good_part();
        part.headers.push("x-note", "a\r\nes-topic: injected");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert!(report.to_string().contains("non-printable-ASCII"));
    }

    /// Only three header names used to be duplicate-checked, so a second `es-links` carrying
    /// garbage was never validated — `get` returns the first and the rest were invisible.
    #[test]
    fn rejects_a_duplicate_of_any_header_not_just_the_required_ones() {
        let mut part = good_part();
        part.headers.push(ES_LINKS, r#"{"a":"b"}"#);
        part.headers.push(ES_LINKS, "not json at all");
        let report = check(&Bundle::single(part)).expect_err("should reject");
        assert!(report.to_string().contains("duplicate es-links"));

        let mut outer = Headers::new();
        outer.push(ES_ATOMIC, "false");
        outer.push(ES_ATOMIC, "true");
        let report = check(&Bundle::new(outer, vec![good_part()])).expect_err("should reject");
        assert!(report.to_string().contains("duplicate es-atomic"));
    }

    /// Operator limits are leader-local, so enforcing them at apply time could have two replicas
    /// disagree about an entry that is already committed. They belong to `gate_one` alone.
    #[test]
    fn structural_checks_does_not_enforce_operator_limits() {
        let bundle = Bundle::new(Headers::new(), vec![good_part(), good_part()]);
        assert!(structural_checks(&bundle).is_empty());

        let limits = SubmissionLimits {
            max_encoded_bytes: Some(16),
            max_parts: Some(1),
        };
        assert!(gate_one(&bundle, &limits, &[]).is_err());
    }

    struct RejectPart(usize);
    impl BundleValidator for RejectPart {
        fn validate(&self, _bundle: &Bundle) -> Vec<Rejection> {
            vec![Rejection::part(self.0, "topic you may not write")]
        }
    }

    /// A part-scoped verdict raised at *Gate 1* fails the whole submission in both modes,
    /// permanently — not as a gap. Gate 1 is speculative and leader-local, so it has no
    /// authority to omit a part; honouring `es-atomic: false` here would mean discarding the
    /// verdict rather than acting on it, and the event would commit and be reported `applied`,
    /// turning the validator off entirely on a one-event bundle. The split the header describes
    /// is enforced authoritatively in `storage::demux`, which omits a rejected part under
    /// `es-atomic: false` and rolls the bundle back under `true`.
    #[test]
    fn a_part_scoped_validator_verdict_fails_the_submission_in_both_modes() {
        let reject = RejectPart(1);
        let parts = vec![good_part(), good_part(), good_part()];

        let mut non_atomic = Headers::new();
        non_atomic.push(ES_ATOMIC, "false");
        let bundle = Bundle::new(non_atomic, parts.clone());
        assert!(gate_one(&bundle, &SubmissionLimits::default(), &[&reject]).is_err());

        let bundle = Bundle::new(Headers::new(), parts);
        assert!(gate_one(&bundle, &SubmissionLimits::default(), &[&reject]).is_err());
    }

    /// Bundle- and submission-scoped verdicts are not claims about one part, so `es-atomic`
    /// does not soften them.
    #[test]
    fn wider_validator_verdicts_still_fail_a_non_atomic_bundle() {
        let deny = DenyAll;
        let mut non_atomic = Headers::new();
        non_atomic.push(ES_ATOMIC, "false");
        let bundle = Bundle::new(non_atomic, vec![good_part()]);
        let report =
            gate_one(&bundle, &SubmissionLimits::default(), &[&deny]).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Submission);
    }

    /// Malformedness is not a plugin verdict: a structurally bad part fails in both modes.
    #[test]
    fn a_malformed_part_still_fails_a_non_atomic_bundle() {
        let mut non_atomic = Headers::new();
        non_atomic.push(ES_ATOMIC, "false");
        let bundle = Bundle::new(
            non_atomic,
            vec![good_part(), Part::new(Headers::new(), b"x".to_vec())],
        );
        assert!(check(&bundle).is_err());
    }

    #[test]
    fn accepts_an_interior_tab_in_a_header_value() {
        let mut part = good_part();
        part.headers.push(ES_LINKS, "{\"a\":\t\"b\"}");
        assert!(check(&Bundle::single(part)).is_ok());
    }

    struct DenyAll;
    impl BundleValidator for DenyAll {
        fn validate(&self, _bundle: &Bundle) -> Vec<Rejection> {
            vec![Rejection::submission("you may not create events")]
        }
    }

    #[test]
    fn a_validator_can_reject_the_whole_submission() {
        let bundle = Bundle::new(Headers::new(), vec![good_part(), good_part()]);
        let deny = DenyAll;
        let report =
            gate_one(&bundle, &SubmissionLimits::default(), &[&deny]).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Submission);
        assert!(report.to_string().contains("you may not create events"));
    }

    /// Validators judge coherent bundles only — running them over structurally broken input
    /// invites confusing secondary failures on top of the real one.
    #[test]
    fn validators_do_not_run_when_structural_checks_already_failed() {
        let bundle = Bundle::single(Part::new(Headers::new(), b"x".to_vec()));
        let deny = DenyAll;
        let report =
            gate_one(&bundle, &SubmissionLimits::default(), &[&deny]).expect_err("should reject");
        assert!(!report.to_string().contains("you may not create events"));
    }
    #[test]
    fn rejects_a_caller_supplied_ingestion_stamp() {
        let mut outer = Headers::new();
        outer.push(ES_INGESTED_AT, "12345");
        let bundle = Bundle::new(outer, vec![good_part()]);
        let report = check(&bundle).expect_err("should reject");
        assert!(report.to_string().contains("assigned by the server"));
    }

    fn projection_entry(kind: &str, source_index: Option<&str>) -> Part<'static> {
        // A projection write may not carry `es-ttl`, which `good_part` has.
        let mut headers = Headers::new();
        headers.push(ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(ES_TOPIC, "t");
        let mut part = Part::new(headers, b"body".to_vec());
        part.headers.set(ES_EVENT_KIND, kind.to_string());
        if let Some(source_index) = source_index {
            part.headers
                .push(crate::ES_SOURCE_INDEX, source_index.to_string());
        }
        if kind == PROJECTION_ENTRY_DELETED {
            part.headers
                .push(crate::ES_DELETED_BY, uuid::Uuid::now_v7().to_string());
        }
        part
    }

    #[test]
    fn a_projection_delete_needs_a_uuid_deleted_by_and_an_upsert_may_not_carry_one() {
        use crate::ES_DELETED_BY;
        for bad in [None, Some(""), Some("not-a-uuid"), Some("42")] {
            let mut part = projection_entry(PROJECTION_ENTRY_UPSERTED, Some("1"));
            part.headers.set(ES_EVENT_KIND, PROJECTION_ENTRY_DELETED);
            if let Some(bad) = bad {
                part.headers.push(ES_DELETED_BY, bad);
            }
            let report = check(&Bundle::single(part)).expect_err("should reject");
            assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
            assert!(reasons(&report)[0].contains(ES_DELETED_BY), "{bad:?}");
        }

        // An upsert does not need it, and is refused if it carries one, even a valid UUID.
        let mut upsert = projection_entry(PROJECTION_ENTRY_UPSERTED, Some("1"));
        assert!(check(&Bundle::single(upsert.clone())).is_ok());
        upsert
            .headers
            .push(ES_DELETED_BY, uuid::Uuid::now_v7().to_string());
        // Only Gate 1 refuses it, so rows already in the log still replay.
        assert!(structural_checks(&Bundle::single(upsert.clone())).is_empty());
        let report = check(&Bundle::single(upsert)).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
        assert!(reasons(&report)[0].contains(ES_DELETED_BY));

        // An event that is not a projection write ignores it.
        let mut ordinary = good_part();
        ordinary
            .headers
            .push(ES_DELETED_BY, uuid::Uuid::now_v7().to_string());
        assert!(check(&Bundle::single(ordinary)).is_ok());
    }

    /// Only the TTL time check leaves a tombstone deleted by `ES_TTL_TIME_CHECK`, so a client's
    /// delete may not claim it, in any spelling that parses to it.
    #[test]
    fn a_projection_delete_may_not_claim_the_ttl_time_check() {
        use crate::ES_TTL_TIME_CHECK;
        for claimed in [
            ES_TTL_TIME_CHECK.to_string(),
            ES_TTL_TIME_CHECK.to_ascii_uppercase(),
            ES_TTL_TIME_CHECK.replace('-', ""),
        ] {
            let mut part = projection_entry(PROJECTION_ENTRY_DELETED, Some("1"));
            part.headers.set(ES_DELETED_BY, claimed.clone());
            let report = check(&Bundle::single(part.clone())).expect_err("should reject");
            assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
            assert!(reasons(&report)[0].contains("expire by TTL"), "{claimed}");

            // Only Gate 1 refuses it, so rows already in the log still replay.
            assert!(
                structural_checks(&Bundle::single(part)).is_empty(),
                "{claimed}"
            );
        }
    }

    #[test]
    fn a_projection_write_may_not_carry_a_ttl() {
        for kind in [PROJECTION_ENTRY_UPSERTED, PROJECTION_ENTRY_DELETED] {
            let mut part = projection_entry(kind, Some("1"));
            part.headers.push(ES_TTL, "PT1S");
            let report = check(&Bundle::single(part.clone())).expect_err("should reject");
            assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
            assert!(reasons(&report)[0].contains(ES_TTL), "{kind}");

            // Only Gate 1 refuses it, so rows already in the log still replay.
            assert!(
                structural_checks(&Bundle::single(part)).is_empty(),
                "{kind}"
            );
        }

        // An event that is not a projection write asks for a retention, or for none with null.
        let mut ordinary = good_part();
        ordinary.headers.set(ES_TTL, "PT1S");
        assert!(check(&Bundle::single(ordinary)).is_ok());
    }

    /// Gate 1 has no registry, so it checks only the value of a projection write's
    /// `es-consensus`: `bypass` and `required` pass, and any other value is refused. Whether the
    /// write's type lets it carry the header is checked on the publish path.
    #[test]
    fn gate_one_checks_only_the_value_of_es_consensus_on_a_projection_write() {
        use crate::topic::{PROJECTION_ENTRY_DELETED, PROJECTION_ENTRY_UPSERTED};
        use crate::{ES_CONSENSUS, ES_CONSENSUS_BYPASS, ES_CONSENSUS_REQUIRED};
        for kind in [PROJECTION_ENTRY_UPSERTED, PROJECTION_ENTRY_DELETED] {
            for good in [ES_CONSENSUS_BYPASS, ES_CONSENSUS_REQUIRED] {
                let mut part = projection_entry(kind, Some("1"));
                part.headers.push(ES_CONSENSUS, good);
                assert!(check(&Bundle::single(part)).is_ok(), "{kind} {good}");
            }
            for bad in ["optional", "Bypass", "yes"] {
                let mut part = projection_entry(kind, Some("1"));
                part.headers.push(ES_CONSENSUS, bad);
                let report = check(&Bundle::single(part.clone())).expect_err("should reject");
                assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
                assert!(reasons(&report)[0].contains(ES_CONSENSUS), "{kind} {bad:?}");
                assert!(
                    structural_checks(&Bundle::single(part)).is_empty(),
                    "{kind} {bad:?}"
                );
            }
        }
    }

    /// `es-consensus` is chosen per projection write, so Gate 1 refuses it on the outer message
    /// of a wrapped bundle and on a part that is not a projection write, rather than ignore it.
    #[test]
    fn es_consensus_is_refused_anywhere_but_on_a_projection_write() {
        use crate::{ES_CONSENSUS, ES_CONSENSUS_BYPASS};
        let mut outer = Headers::new();
        outer.push(ES_CONSENSUS, ES_CONSENSUS_BYPASS);
        let bundle = Bundle::new(
            outer,
            vec![
                projection_entry(PROJECTION_ENTRY_UPSERTED, Some("1")),
                projection_entry(PROJECTION_ENTRY_UPSERTED, Some("2")),
            ],
        );
        let report = check(&bundle).expect_err("should reject");
        assert_eq!(report.rejections().len(), 1, "{report}");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Bundle);
        assert!(reasons(&report)[0].contains("outer message"), "{report}");
        assert!(structural_checks(&bundle).is_empty());

        let mut ordinary = good_part();
        ordinary.headers.push(ES_CONSENSUS, ES_CONSENSUS_BYPASS);
        let report = check(&Bundle::single(ordinary.clone())).expect_err("should reject");
        assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
        assert!(
            reasons(&report)[0].contains("only on a projection write"),
            "{report}"
        );
        assert!(structural_checks(&Bundle::single(ordinary)).is_empty());
    }

    /// An unwrapped single event carries `es-consensus` beside the event's own headers; `decode`
    /// must leave it on the part, or Gate 1 would refuse it as being on the outer message.
    #[test]
    fn an_unwrapped_projection_write_keeps_es_consensus_on_its_part() {
        use crate::ES_CONSENSUS;
        let raw = b"es-consensus: bypass\r\nes-event-kind: projection-entry.upserted\r\n\
es-topic: t\r\nes-id: 019f8c19-0000-7000-8000-000000000000\r\nes-source-index: 1\r\n\r\nbody";
        let bundle = crate::decode(raw).expect("decode");
        assert!(
            !bundle.headers.contains(ES_CONSENSUS),
            "{:?}",
            bundle.headers
        );
        assert_eq!(bundle.parts[0].headers.get(ES_CONSENSUS), Some("bypass"));
        assert!(check(&bundle).is_ok(), "{:?}", check(&bundle).err());
    }

    /// Like `es-source-index`, only Gate 1 requires `es-deleted-by`.
    #[test]
    fn structural_checks_do_not_require_deleted_by() {
        let mut part = projection_entry(PROJECTION_ENTRY_UPSERTED, Some("1"));
        part.headers.set(ES_EVENT_KIND, PROJECTION_ENTRY_DELETED);
        assert!(structural_checks(&Bundle::single(part)).is_empty());
    }

    #[test]
    fn a_projection_entry_needs_a_non_negative_integer_source_index() {
        for kind in [PROJECTION_ENTRY_UPSERTED, PROJECTION_ENTRY_DELETED] {
            for good in ["0", "42", &i64::MAX.to_string()] {
                let bundle = Bundle::single(projection_entry(kind, Some(good)));
                assert!(check(&bundle).is_ok(), "{kind} {good:?}");
            }
            let too_big = (i64::MAX as u64 + 1).to_string();
            for bad in [
                None,
                Some("-1"),
                Some("1.5"),
                Some("soon"),
                Some(""),
                Some(&*too_big),
            ] {
                let bundle = Bundle::single(projection_entry(kind, bad));
                let report = check(&bundle).expect_err("should reject");
                assert_eq!(report.rejections()[0].scope, VerdictScope::Part(0));
                assert!(
                    reasons(&report)[0].contains(crate::ES_SOURCE_INDEX),
                    "{kind} {bad:?}"
                );
            }
        }
    }

    /// Only Gate 1 requires `es-source-index`. `apply()` runs `structural_checks` again on every
    /// logged entry, so requiring it there would change how an existing log applies.
    #[test]
    fn structural_checks_do_not_require_a_source_index() {
        let bundle = Bundle::single(projection_entry(PROJECTION_ENTRY_UPSERTED, None));
        assert!(structural_checks(&bundle).is_empty());
    }
}
