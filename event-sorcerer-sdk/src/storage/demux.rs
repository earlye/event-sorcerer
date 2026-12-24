//! Gate 2 — the apply-time half of bundle validation, and the demux that lands
//! a bundle's parts in the event store.
//!
//! Gate 1 (`bundle::validate`) runs on the leader before the entry is proposed
//! and settles everything decidable from the bytes alone. Gate 2 runs here, on
//! every member, inside `apply()`, and settles what Gate 1 could not: whether an
//! `es-id` has already landed, and whether a part survives a topic, authz or
//! plugin verdict. Those cannot be settled at Gate 1 because another entry can
//! commit between the leader's check and the apply — but they are perfectly
//! deterministic here, because everything they read is apply-visible state.
//!
//! The rule tying the gates together: **Gate 2 must never fail for anything
//! Gate 1 could have caught.** Gate 1 keeps the log clean; Gate 2 stays
//! deterministic.
//!
//! # Why nothing here returns an input error
//!
//! Once an entry commits, every member must apply it forever, including members
//! that join later and replay it. So `apply()` must map every possible input to
//! a defined outcome. *Reject* is a fine outcome — a deterministic rejection is
//! not a poison pill, since every member independently decides "no" and moves
//! on. The poison pill is an `apply()` that errors or panics. Every problem
//! derived from the entry's own bytes therefore becomes an [`Outcome::Rejected`]
//! rather than an `Err`; the only errors that escape are member-local storage
//! faults, which say this member is broken rather than that this entry is bad.

use std::time::Duration;

use turso_core::LimboError;

use crate::bundle::{self, validate, Bundle, Headers, Part, PartSpan};
use crate::evict;
use crate::group_config;
use crate::storage::event_store::ExpiredEvent;
use crate::storage::event_store::{
    self, BundleRow, EventRow, OngoingPurge, OngoingRecalc, Ranges, RecalcCursor, RecalcTarget,
    Unstored,
};
use crate::storage::projection::{self, ProjectionRow, ProjectionWrite, WrittenBy};
use crate::storage::registry::{self, RegistryRow};
use crate::storage::state_machine;
use crate::storage::turso_db::{Conn, Tx};
use crate::topic::{self, ProjectionType, RecalcMode, TopicChangedBody, TopicCreatedBody};
use crate::ttl;
use crate::types::{AppResponse, GroupId, Outcome, PartOutcome};

/// What applying entries changed that subscribers are told of once the batch commits.
#[derive(Default)]
pub struct Announcements {
    /// The projection writes that were made and kept, in order.
    pub writes: Vec<ProjectionWrite>,
    /// The events that TTL chunks expired.
    pub expired: Vec<ExpiredEvent>,
}

/// Demux one bundle into `group`'s event store, returning what became of each part, and the
/// ingestion stamp the parts were stored under.
///
/// Wraps the whole bundle in a savepoint, so an `es-atomic: true` rejection can
/// unwind this entry without discarding its batch-mates: `apply()` wraps a whole
/// batch of entries in one transaction. The savepoint's `SAVEPOINT` /
/// `ROLLBACK TO` / `RELEASE` are pinned by
/// `turso-conformance/tests/claim_savepoint_rollback_to.rs`.
///
/// After the savepoint, it writes the entry's `es_bundles` row (see [`write_bundle`]), which
/// every stored event of the entry points into.
///
/// `apply()` calls this for every application entry, and for no other entry. The first time, it
/// also writes [`group_config::BOOTSTRAPPED_KEY`], with this entry's log index, after the bundle
/// and outside its savepoint. So the fact is written whatever became of the parts, even when the
/// bundle does not decode or an atomic rejection rolls it back, and it commits with the rest of
/// the batch. While the fact is absent, this entry may declare the topic registry; once it is
/// written, no later entry may (ADR 0013). On replay the fact is already present unless this is
/// the entry that wrote it, and writing the same value again changes nothing.
///
/// Appends to `announcements` what the caller is to announce once the batch commits.
pub fn apply_bundle(
    tx: &mut Tx,
    group: GroupId,
    log_index: u64,
    message: &[u8],
    announcements: &mut Announcements,
) -> Result<AppResponse, LimboError> {
    let first_entry = event_store::config_value(tx, group_config::BOOTSTRAPPED_KEY)?.is_none();
    let response = demux_bundle(tx, group, log_index, first_entry, message, announcements)?;
    if first_entry {
        event_store::set_config(tx, group_config::BOOTSTRAPPED_KEY, &log_index.to_string())?;
    }
    Ok(response)
}

/// [`apply_bundle`] without the bootstrap fact. `first_entry` is whether this is the group's
/// first application entry, so whether it may declare the registry.
fn demux_bundle(
    tx: &mut Tx,
    group: GroupId,
    log_index: u64,
    first_entry: bool,
    message: &[u8],
    announcements: &mut Announcements,
) -> Result<AppResponse, LimboError> {
    let unstamped = |parts| AppResponse {
        index: log_index,
        ingested_at: None,
        parts,
    };
    let (bundle, spans) = match bundle::decode_with_spans(message) {
        Ok(decoded) => decoded,
        // Gate 1 parsed this same message before proposing it, so reaching here
        // means the log holds something Gate 1 never saw. Rejecting says so
        // identically on every member.
        Err(e) => return Ok(unstamped(reject_all(1, format!("malformed bundle: {e}")))),
    };

    let reject_whole = |reason: String| unstamped(reject_all(bundle.parts.len(), reason));

    // Re-derived rather than trusted: `structural_checks` is deliberately the
    // subset of Gate 1 that holds on the *stamped* bytes, so re-running it here
    // reproduces Gate 1's verdict for an entry this build proposed. It is public
    // for exactly this call. It must also stay stable across builds: this runs
    // on every entry already in the log, so a check added to it would reject,
    // on replay, an older entry that an older build applied. New checks go in
    // `gate_one` instead, which runs only before an entry is proposed.
    let structural = validate::structural_checks(&bundle);
    if !structural.is_empty() {
        let report = validate::RejectionReport::new(structural);
        return Ok(reject_whole(report.to_string()));
    }

    let ingested_at = match outer_ingested_at(&bundle) {
        Ok(Some(at)) => at,
        Ok(None) => {
            return Ok(reject_whole(format!(
                "{} is missing",
                bundle::ES_INGESTED_AT
            )))
        }
        Err(reason) => return Ok(reject_whole(reason)),
    };
    let governing_ttl = match outer_governing_ttl(&bundle) {
        Ok(ttl) => ttl,
        Err(reason) => return Ok(reject_whole(reason)),
    };

    let savepoint = tx.savepoint()?;

    let atomic = bundle.is_atomic();
    let parts = bundle.parts.len();
    let mut outcomes = Vec::with_capacity(parts);
    let mut first_rejection = None;
    let mut entry_writes = Vec::new();
    let entry = Entry {
        group,
        log_index,
        parts,
        ingested_at,
        governing_ttl,
        first_entry,
    };
    let mut written = Written::after(message.len());
    for ((index, part), span) in bundle.parts.into_iter().enumerate().zip(&spans) {
        let (outcome, stored) = apply_part(
            &savepoint,
            entry,
            index,
            part,
            *span,
            &mut written,
            &mut entry_writes,
        )?;
        if let Outcome::Rejected(reason) = &outcome {
            first_rejection.get_or_insert((index, reason.clone()));
        }
        outcomes.push(PartOutcome {
            part: index as u32,
            stored,
            outcome,
        });
    }

    // `es-atomic` governs exactly one failure class, and only part-scoped
    // verdicts within it. A dedup conflict is never a failure in either mode —
    // 99 inserts and one no-op is one transaction — which is why `Duplicate`
    // does not reach here.
    let parts = match first_rejection {
        Some((index, reason)) if atomic => {
            savepoint.rollback()?;
            written = Written::after(message.len());
            rolled_back(outcomes, index, &reason)
        }
        _ => {
            savepoint.release()?;
            announcements.writes.append(&mut entry_writes);
            outcomes
        }
    };
    announcements.expired.append(&mut written.expired);
    write_bundle(tx, entry, message, &spans, written)?;
    Ok(AppResponse {
        index: log_index,
        ingested_at: Some(ingested_at),
        parts,
    })
}

/// What `apply()` adds to the entry's `es_bundles` row, or must shred in it, while it applies
/// the entry, before the row is written.
///
/// It adds the events that it writes itself (a chain purge chunk's progress and completion
/// events), which have no bytes of their own in the entry. Their bytes follow the logged message
/// in the row. It also records the ranges of events that a later part of the same entry purged:
/// the purge found no row to shred them in, so [`write_bundle`] shreds them.
struct Written {
    /// Where these bytes start in the row: the logged message's length.
    offset: usize,
    bytes: Vec<u8>,
    /// Each written event's `(start, end)` in the row.
    ranges: Ranges,
    /// The `(start, end)` in the row of each event of this entry that a purge deleted.
    purged: Ranges,
    /// The events that a TTL chunk in this entry expired, to announce once the batch commits.
    /// Kept here so that rolling an atomic bundle back discards them with the rest.
    expired: Vec<ExpiredEvent>,
}

impl Written {
    fn after(offset: usize) -> Self {
        Self {
            offset,
            bytes: Vec::new(),
            ranges: Vec::new(),
            purged: Vec::new(),
            expired: Vec::new(),
        }
    }

    /// Appends `part`, and returns its span in the row.
    fn append(&mut self, part: &Part) -> PartSpan {
        let span = bundle::append_part(&mut self.bytes, part).shifted(self.offset);
        self.ranges.push((span.start(), span.end()));
        span
    }

    /// Takes back the part that [`Self::append`] appended last, whose event was not stored.
    fn unappend(&mut self) {
        if let Some((start, _)) = self.ranges.pop() {
            self.bytes.truncate(start - self.offset);
        }
    }
}

/// Write the entry's `es_bundles` row, as `event_store::BundleRow` describes: the logged
/// `message`, then the bytes in `written`.
///
/// Which parts became events is read back from `es_events` rather than from the outcomes,
/// because a later part of the same entry can purge an event that an earlier part stored (a
/// chain purge chunk, or a TTL chunk). Such an event's range is in `written.purged`, and it is
/// always shredded here, whatever the retention, because a purge shreds in the same transaction
/// that deletes the row. Any other part, or written event, whose range no stored event covers is
/// unstored, and [`group_config::UNSTORED_PART_RETENTION_KEY`] decides what becomes of its bytes.
/// The key is read here, after every part has applied, so a `group.configured` that sets it
/// applies to its own entry.
fn write_bundle(
    conn: &Conn,
    entry: Entry,
    message: &[u8],
    spans: &[PartSpan],
    written: Written,
) -> Result<(), LimboError> {
    let live = event_store::event_ranges_at(conn, entry.log_index)?;
    let unstored: Ranges = spans
        .iter()
        .map(|span| (span.start(), span.end()))
        .chain(written.ranges.iter().copied())
        .filter(|range| !live.contains(range) && !written.purged.contains(range))
        .collect();
    let retention = group_config::unstored_part_retention(
        event_store::config_value(conn, group_config::UNSTORED_PART_RETENTION_KEY)?.as_deref(),
    )
    .map(|retention| match entry.governing_ttl {
        Some(governing) => retention.min(governing),
        None => retention,
    });

    let mut bytes = Vec::with_capacity(message.len() + written.bytes.len());
    bytes.extend_from_slice(message);
    bytes.extend_from_slice(&written.bytes);
    event_store::shred_bytes(&mut bytes, &written.purged);
    let unstored = match retention {
        Some(retention) if !unstored.is_empty() => Some(Unstored {
            delete_after: registry::plus(entry.ingested_at, retention),
            ranges: unstored,
        }),
        _ if live.is_empty() => return Ok(()),
        _ => {
            event_store::shred_bytes(&mut bytes, &unstored);
            None
        }
    };
    let row = BundleRow {
        log_index: entry.log_index,
        bytes,
        unstored,
    };
    event_store::insert_bundle(conn, event_store::BUNDLES_TABLE, row)
}

/// What every part of one entry shares: its group, its log index, its part count, and the
/// leader's stamps. `first_entry` is whether the entry is the group's first application entry
/// (see [`apply_bundle`]).
#[derive(Clone, Copy)]
struct Entry {
    group: GroupId,
    log_index: u64,
    parts: usize,
    ingested_at: i64,
    governing_ttl: Option<Duration>,
    first_entry: bool,
}

impl Entry {
    /// Part `index` of this entry, as the writer that a projection row records.
    fn written_by(&self, index: usize) -> WrittenBy {
        WrittenBy {
            at: self.ingested_at,
            log_index: self.log_index,
            part: index as u32,
        }
    }
}

/// A part that lands in the event store when it is applied.
fn kept(outcome: Outcome) -> (Outcome, bool) {
    let stored = outcome == Outcome::Applied;
    (outcome, stored)
}

/// A part that is run and then discarded, so it is never in the event store.
fn discarded(outcome: Outcome) -> (Outcome, bool) {
    (outcome, false)
}

/// One part's verdict and its effect, and whether the part is now in the event store. Each
/// projection row that the part changed, the registry's included, is appended to `writes`.
fn apply_part(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    written: &mut Written,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<(Outcome, bool), LimboError> {
    // Present and non-empty: `structural_checks` already required it.
    let kind = part.headers.get(bundle::ES_EVENT_KIND).unwrap_or_default();

    // ADR 0010 decision 2: a projection write goes only to its type's table, never to the event
    // store, so it has no dedup and no link edges.
    if topic::is_projection_entry(kind) {
        return apply_projection_entry(conn, entry, index, part, writes).map(discarded);
    }

    // A chain purge request is stored like any event, and records its ongoing purge in the same
    // `apply()` (Atomic tier). A chunk is applied and discarded like a TTL chunk.
    if kind == evict::EVENTS_EVICT_IMMEDIATELY {
        return apply_evict_request(conn, entry, index, part, span, writes).map(kept);
    }
    if kind == evict::EVENTS_EVICT_CHUNK {
        return run_evict_chunk(conn, entry, index, &part, written, writes).map(discarded);
    }
    if kind == group_config::GROUP_CONFIGURED {
        return apply_group_configured(conn, entry, index, part, span, writes).map(kept);
    }
    if kind == topic::TOPIC_CREATED {
        return apply_topic_created(conn, entry, index, part, span, writes);
    }
    if kind == topic::TOPIC_CHANGED {
        return apply_topic_changed(conn, entry, index, part, span, writes).map(kept);
    }

    // A TTL chunk is an ordinary event whose handler fires a local action rather
    // than storing a row — the log-anchored convention
    // (`docs/adr/0005-log-driven-ttl-eviction.md`). It is not itself retained:
    // storing it would subject the evictor to its own eviction, and a chunk is
    // convergent rather than idempotent, so nothing needs to replay it.
    if kind == ttl::EVENTS_TTL_CHUNK {
        return run_events_chunk(conn, entry, &part, written).map(discarded);
    }
    if kind == ttl::PROJECTION_ENTRY_TTL_CHUNK {
        return run_projection_chunk(conn, entry, index, &part, writes).map(discarded);
    }
    if kind == ttl::TOPIC_TTL_RECALC_CHUNK {
        return run_ttl_recalc_chunk(conn, entry, index, &part, written, writes).map(discarded);
    }
    if kind == bundle::kinds::ACK {
        return apply_ack(conn, entry, index, part, span, writes).map(kept);
    }

    store_event(conn, entry, index, part, span, writes).map(kept)
}

/// Store an `ack`, and raise the position of the consumer that its [`bundle::ES_CONSUMER`]
/// names to the position of the event that its [`bundle::kinds::ACKED_LINK`] link names, if that
/// is higher (`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`).
///
/// The position moves only when the ack itself lands: a duplicate or a rejected ack moves
/// nothing. Gate 1 requires a UUID consumer on every ack, but `apply()` does not re-run Gate 1,
/// so an ack without one, with one that is not a UUID, or without an `acks` link, is stored and
/// moves nothing. So does an ack of an event that is not in the event store.
///
/// A `nack` never reaches here: it is stored like any event and moves nothing.
///
/// The consumer's row in [`topic::CONSUMERS_TYPE`] is keyed by the consumer's UUID in its
/// hyphenated lowercase form, has the acked event's position as its body
/// ([`topic::ConsumerPosition`]), and has the ack's log index as its source index. The table is
/// created by the first ack that moves a position.
fn apply_ack(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let consumer = part
        .headers
        .get(bundle::ES_CONSUMER)
        .and_then(bundle::parse_consumer);
    let acked = event_store::links_in(&part.headers)
        .into_iter()
        .find(|(key, _)| key == bundle::kinds::ACKED_LINK)
        .map(|(_, id)| id);
    let outcome = store_event(conn, entry, index, part, span, writes)?;
    if outcome != Outcome::Applied {
        return Ok(outcome);
    }
    let (Some(consumer), Some(acked)) = (consumer, acked) else {
        // Gate 1 refuses such an ack, but a log entry from before that check still replays.
        tracing::debug!(
            ack_index = entry.log_index,
            "ack without a usable consumer or acks link moves no position"
        );
        return Ok(outcome);
    };
    let Some(acked_position) = event_store::position_of(conn, &acked)? else {
        // Never in the log, or expired or purged before this ack applied.
        tracing::debug!(
            %consumer,
            %acked,
            ack_index = entry.log_index,
            "ack of an event not in the store moves no position"
        );
        return Ok(outcome);
    };
    let acked = topic::ConsumerPosition::from(acked_position);
    let consumers = ProjectionType::consumers();
    let id = consumer.to_string();
    projection::create_table(conn, &consumers)?;
    if let Some(row) = projection::read_row(conn, &consumers, &id)? {
        let stored: topic::ConsumerPosition = serde_json::from_slice(&row.body).map_err(|e| {
            LimboError::ConversionError(format!("corrupt consumer position {id:?}: {e}"))
        })?;
        if stored >= acked {
            return Ok(outcome);
        }
    }
    projection::put_json_row(conn, consumers, id, entry.written_by(index), &acked, writes)?;
    Ok(outcome)
}

/// Land one part in the event store.
///
/// The row records `span`, where the part lies in the entry's `es_bundles` row, and not the body:
/// [`write_bundle`] stores the bundle's bytes once, after every part has applied.
fn store_event(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let Entry {
        log_index,
        ingested_at,
        governing_ttl,
        ..
    } = entry;
    let event_kind = part
        .headers
        .get(bundle::ES_EVENT_KIND)
        .unwrap_or_default()
        .to_string();
    let id = part
        .headers
        .get(bundle::ES_ID)
        .unwrap_or_default()
        .to_string();
    let topic = part
        .headers
        .get(bundle::ES_TOPIC)
        .unwrap_or_default()
        .to_string();
    // A topic in the core's namespace that is not one of the core's own would otherwise be
    // auto-created in the registry, and the namespace would no longer be the core's alone.
    if let Err(e) = topic::check_topic_name(&topic) {
        return Ok(Outcome::Rejected(e));
    }

    // Dedup is read-then-insert rather than inferred from a rows-changed count,
    // so the outcome is decided by apply-visible state rather than by an engine
    // statistic. The insert still spells `ON CONFLICT DO NOTHING`, so a
    // conflict can never abort the transaction its bundle-mates are landing in.
    if event_store::contains(conn, &id)? {
        return Ok(Outcome::Duplicate);
    }

    // Rejected rather than folded into `None`, which would mean "asked for nothing" and so
    // silently grant the *longest* retention the group allows. Gate 1 rejects an unparseable
    // `es-ttl` for that exact reason. Re-running `structural_checks` above means that an
    // unparseable or over-cap `es-ttl` cannot reach here, but a missing one can, because
    // `structural_checks` does not require it.
    let requested_ttl = match requested_ttl(&part.headers) {
        Ok(ttl) => ttl,
        Err(reason) => return Ok(Outcome::Rejected(reason)),
    };
    // The topic's TTL is read from its registry row, which is apply-visible, so a `topic.changed`
    // in an earlier part of this same bundle already applies here.
    let loaded = registry::is_loaded(conn)?;
    let registry_row = if loaded {
        registry::read_loaded(conn, &topic)?
    } else {
        None
    };
    // `es.consumers` is a projection type with no registry row, and takes no writes at all.
    if topic == topic::CONSUMERS_TYPE {
        return Ok(Outcome::Rejected(format!(
            "topic {topic} is written only by apply(), from acks"
        )));
    }
    if registry_row.as_ref().is_some_and(|row| row.as_projection) {
        return Ok(Outcome::Rejected(format!(
            "topic {topic:?} is a projection type, which takes only {} and {}",
            topic::PROJECTION_ENTRY_UPSERTED,
            topic::PROJECTION_ENTRY_DELETED
        )));
    }
    let topic_ttl = registry_row.as_ref().and_then(|row| row.ttl);
    let delete_after = registry::expires_at(
        ingested_at,
        effective_ttl(effective_ttl(requested_ttl, topic_ttl), governing_ttl),
    );

    // Not `unwrap_or_default()`: an empty blob satisfies `headers BLOB NOT NULL`, so the event
    // would land, report `Applied`, and permanently carry no headers — and every read filters
    // and renders the part's `es-links`, `es-positions` and content type from this blob.
    let headers = match serde_json::to_vec(&part.headers) {
        Ok(headers) => headers,
        Err(e) => return Ok(Outcome::Rejected(format!("headers are not encodable: {e}"))),
    };
    let links = event_store::links_in(&part.headers);
    let source_id = id.clone();
    // A stored event in a topic with no row creates one, while the registry is loaded. The row
    // gets `ttl = null` and `tombstoneTtl = PT0S`, so the topic behaves as it did with no row: it
    // never expires an event itself, and an event that `es-ttl` or the governing TTL expires
    // leaves no tombstone.
    let auto_create =
        loaded && registry_row.is_none() && !undeclared_core_topic(entry.group, &topic);
    event_store::insert(
        conn,
        EventRow {
            id,
            log_index,
            part: index as u32,
            topic: topic.clone(),
            event_kind,
            headers,
            span,
            ingested_at,
            delete_after,
            deleted_by: None,
        },
    )?;
    // After the insert, so a self-link finds its own row. A duplicate returned above, so only an
    // event that actually landed adds edges.
    event_store::insert_links(conn, &source_id, &links)?;
    if auto_create {
        registry::write(
            conn,
            &RegistryRow {
                name: topic,
                as_projection: false,
                ttl: None,
                tombstone_ttl: Some(Duration::ZERO),
                consensus: topic::Consensus::Required,
            },
            entry.written_by(index),
            writes,
        )?;
    }
    Ok(Outcome::Applied)
}

/// A part's `es-ttl`: `Ok(None)` for `null`, which asks for no retention and so counts as
/// infinity, and an error, which is a rejection reason, for a missing or unreadable value. Read
/// at ingestion, and again from a stored event's headers when a TTL recalculation recomputes it.
fn requested_ttl(headers: &Headers) -> Result<Option<Duration>, String> {
    let value = headers
        .get(bundle::ES_TTL)
        .ok_or_else(|| format!("{} is missing", bundle::ES_TTL))?;
    validate::check_es_ttl(value)?;
    bundle::duration::parse_nullable(value).map_err(|e| e.to_string())
}

/// Apply a `projection-entry.upserted` or `projection-entry.deleted` to its topic's projection
/// table, under the ordering guard, and append the change to `writes` if it made one. See
/// [`store_projection_entry`] for what it writes and when it is rejected.
///
/// A write to a type with `consensus: bypass` that reaches the log is applied like any other, and
/// its row does not carry [`bundle::ES_CONSENSUS`]. The leader sends such a write through the log
/// when its registry did not yet list the type as `bypass` as the bundle arrived.
fn apply_projection_entry(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    Ok(
        match store_projection_entry(conn, entry.written_by(index), part, false, writes)? {
            Ok(_) => Outcome::Applied,
            Err(reason) => Outcome::Rejected(reason),
        },
    )
}

/// Store a projection write in its topic's projection table, under the ordering guard, as written
/// by `written_by`, whose stamp is the write's ingestion time. When it changes the table, the change is appended to `writes` and the stored
/// row, live or a tombstone, is returned with its type. The error is a rejection reason.
///
/// Rejected when [`bundle::ES_SOURCE_INDEX`] is missing or malformed, or a delete's
/// [`bundle::ES_DELETED_BY`] is, which Gate 1 already refuses; when the topic is not a projection
/// type; when it is the registry, which only the topic control events write; and when it is
/// `es.consumers`, which only acks move ([`apply_ack`]).
///
/// A write that loses the guard changes nothing and is not a rejection: it is the ordinary race
/// between projector replicas, and harmless because every upsert replaces the whole entity.
///
/// An upserted row keeps the part's headers other than [`topic::REBUILT_HEADERS`], which every
/// read writes again, and expires at the stamp plus the topic's TTL. The group's governing TTL
/// is the event-window ceiling and does not apply (`vision.md#two-ttls`). A delete leaves a
/// tombstone, which expires at the stamp plus the type's tombstone TTL, whatever its TTL; with a
/// tombstone TTL of `0` it removes the row outright instead ([`projection::write_row`]). Both
/// sums saturate. When `bypassed`, the row or tombstone also carries [`bundle::ES_CONSENSUS`].
/// The part's own [`bundle::ES_CONSENSUS`], which a write to a `consensus: optional` type may
/// send to choose its path, is never kept, so the header on a stored row always means that the
/// row was bypassed.
fn store_projection_entry(
    conn: &Conn,
    written_by: WrittenBy,
    part: Part<'_>,
    bypassed: bool,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Result<Option<(ProjectionType, ProjectionRow)>, String>, LimboError> {
    let kind = part.headers.get(bundle::ES_EVENT_KIND).unwrap_or_default();
    let source_index = match topic::source_index(&part.headers) {
        Ok(source_index) => source_index,
        Err(e) => return Ok(Err(e)),
    };
    let topic = part.headers.get(bundle::ES_TOPIC).unwrap_or_default();
    let Some(registry::TopicEntry {
        projection_type: Some(projection_type),
        ttl,
        tombstone_ttl,
        ..
    }) = registry::lookup(conn, topic)?
    else {
        return Ok(Err(format!(
            "{kind} needs a projection type, and topic {topic:?} is not one"
        )));
    };
    if projection_type.is_registry() {
        return Ok(Err(format!(
            "{projection_type} is written only by {} and {}",
            topic::TOPIC_CREATED,
            topic::TOPIC_CHANGED
        )));
    }
    if projection_type.is_consumers() {
        return Ok(Err(format!(
            "{projection_type} is written only by apply(), from acks"
        )));
    }
    let id = part
        .headers
        .get(bundle::ES_ID)
        .unwrap_or_default()
        .to_string();

    let row = if kind == topic::PROJECTION_ENTRY_DELETED {
        let deleted_by = match topic::deleted_by(&part.headers) {
            Ok(deleted_by) => deleted_by,
            Err(e) => return Ok(Err(e)),
        };
        ProjectionRow::tombstone(
            id,
            source_index,
            &deleted_by,
            registry::expires_at(written_by.at, tombstone_ttl),
            written_by,
            bypassed,
        )
    } else {
        let mut kept = Headers::new();
        for (name, value) in part.headers.iter() {
            let rebuilt = topic::REBUILT_HEADERS
                .iter()
                .any(|rebuilt| name.eq_ignore_ascii_case(rebuilt));
            if !rebuilt && !name.eq_ignore_ascii_case(bundle::ES_CONSENSUS) {
                kept.push(name.to_string(), value.to_string());
            }
        }
        if bypassed {
            projection::mark_bypassed(&mut kept);
        }
        let headers = match serde_json::to_vec(&kept) {
            Ok(headers) => headers,
            Err(e) => return Ok(Err(format!("headers are not encodable: {e}"))),
        };
        ProjectionRow {
            id,
            source_index,
            headers,
            body: part.body.into_owned(),
            delete_after: registry::expires_at(written_by.at, ttl),
            deleted_by: None,
            upserted_at: written_by.at,
            upserted_log_index: written_by.log_index,
            upserted_part: written_by.part,
        }
    };
    if !projection::write_row(conn, &projection_type, row.clone(), tombstone_ttl)? {
        return Ok(Ok(None));
    }
    writes.push(ProjectionWrite::stored(
        projection_type.clone(),
        row.clone(),
        bypassed,
    ));
    Ok(Ok(Some((projection_type, row))))
}

/// Store a bundle of bypassed writes on the leader, outside the log, inside `tx`
/// (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`). Every part must be a
/// projection write that bypasses consensus: a write to a type with `consensus: bypass`, or a
/// write that carries `es-consensus: bypass` to a type with `consensus: optional`
/// (`docs/adr/0024-optional-consensus-lets-each-write-choose.md`). `bundle` must also carry the
/// leader's stamps. The node's publish path checks the parts and adds the stamps.
///
/// Each part is stored as [`store_projection_entry`] stores it, with [`bundle::ES_CONSENSUS`].
/// `es-atomic` governs rejections as it does in `apply()`: in an atomic bundle, one rejected part
/// rolls back every part. Appends to `writes` the changes to announce once `tx` commits, and
/// returns the response, which reports `index` as its log index, with the rows that changed, to
/// push to the followers.
pub(crate) fn store_bypassed(
    tx: &mut Tx,
    index: u64,
    bundle: Bundle<'_>,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<(AppResponse, Vec<(ProjectionType, ProjectionRow)>), LimboError> {
    let ingested_at = match outer_ingested_at(&bundle) {
        Ok(Some(at)) => at,
        Ok(None) => {
            return Err(LimboError::InternalError(format!(
                "a bypassed write has no {}",
                bundle::ES_INGESTED_AT
            )))
        }
        Err(reason) => return Err(LimboError::InternalError(reason)),
    };
    let atomic = bundle.is_atomic();
    let savepoint = tx.savepoint()?;
    let mut outcomes = Vec::with_capacity(bundle.parts.len());
    let mut first_rejection = None;
    let mut part_writes = Vec::new();
    let mut stored = Vec::new();
    for (part_index, part) in bundle.parts.into_iter().enumerate() {
        let written_by = WrittenBy {
            at: ingested_at,
            log_index: index,
            part: part_index as u32,
        };
        let outcome =
            match store_projection_entry(&savepoint, written_by, part, true, &mut part_writes)? {
                Ok(row) => {
                    stored.extend(row);
                    Outcome::Applied
                }
                Err(reason) => {
                    first_rejection.get_or_insert((part_index, reason.clone()));
                    Outcome::Rejected(reason)
                }
            };
        outcomes.push(PartOutcome {
            part: part_index as u32,
            stored: false,
            outcome,
        });
    }
    let (parts, stored) = match first_rejection {
        Some((part, reason)) if atomic => {
            savepoint.rollback()?;
            (rolled_back(outcomes, part, &reason), Vec::new())
        }
        _ => {
            savepoint.release()?;
            writes.append(&mut part_writes);
            (outcomes, stored)
        }
    };
    let response = AppResponse {
        index,
        ingested_at: Some(ingested_at),
        parts,
    };
    Ok((response, stored))
}

/// Is `topic` the group-topic, the evict topic (`evict::EVICT_TOPIC`), the acks topic
/// (`bundle::kinds::ACKS_TOPIC`) or `es.consumers` (`topic::CONSUMERS_TYPE`)? All four exist
/// without being declared: they never get a registry row, so they never get a topic TTL, and an
/// event of theirs that expires leaves no tombstone. `crate::topic::is_core_topic` lists every
/// core topic under `es.`. A new one that is never declared belongs in both lists.
fn undeclared_core_topic(group: GroupId, topic: &str) -> bool {
    topic == group.to_string()
        || topic == evict::EVICT_TOPIC
        || topic == bundle::kinds::ACKS_TOPIC
        || topic == topic::CONSUMERS_TYPE
}

/// The group's governing TTL is a **ceiling**, not a flat override:
/// `effective = min(requested, governing)`, where a `null` TTL (`None`) counts as
/// infinity. The topic's own TTL combines the same way, so the TTL that applies is
/// `min(es-ttl, topic TTL, governing)`.
///
/// A flat override would force every event to the group value and break the
/// ordinary case — a metrics topic wanting one hour under a 90-day governing TTL
/// must get one hour, not ninety days. Shorter per-event TTLs are honoured; only
/// longer ones are clamped. "Unlimited" stays a settable governing value, or a
/// governing TTL would forbid never-evict rows outright.
fn effective_ttl(requested: Option<Duration>, governing: Option<Duration>) -> Option<Duration> {
    match (requested, governing) {
        (Some(requested), Some(governing)) => Some(requested.min(governing)),
        (requested, governing) => requested.or(governing),
    }
}

/// Run one event store eviction chunk against the cutoff the entry carries. Each expired event's
/// tombstone TTL is its topic's, from the registry; a topic without a registry row keeps no
/// tombstones.
///
/// The cutoff is the entry's `es-ingested-at` — the single clock reading the
/// leader stamped before proposing it. ADR 0005 requires the cutoff to be
/// leader-stamped, and this entry already carries exactly one leader-stamped
/// reading; a second field in the body would be client-supplied, which is the
/// property the ADR exists to rule out.
fn run_events_chunk(
    conn: &Conn,
    entry: Entry,
    part: &Part,
    written: &mut Written,
) -> Result<Outcome, LimboError> {
    let body = match ttl::TtlChunkBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let (purged, expired) = event_store::chunk(
        conn,
        entry.ingested_at,
        body.max_events,
        entry.log_index,
        |topic| registry::tombstone_ttl(conn, topic),
    )?;
    written.purged.extend(purged);
    written.expired.extend(expired);
    Ok(Outcome::Applied)
}

/// Run one projection TTL chunk against the cutoff the entry carries, as [`run_events_chunk`]
/// does (ADR 0005). [`projection::expire`] does the work (ADR 0018). This looks up the type's
/// tombstone TTL in the registry, where a type that the registry does not list keeps no
/// tombstones, and appends the writes that `expire` returns to `writes`: tombstones, or deletes
/// when the type keeps none. Subscribers hear of either as an ordinary delete.
fn run_projection_chunk(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: &Part,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let body = match ttl::TtlChunkBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let Some(projection_type) = body.projection_type else {
        return Ok(Outcome::Rejected(format!(
            "{} needs a projection_type",
            ttl::PROJECTION_ENTRY_TTL_CHUNK
        )));
    };
    // Not the registry or `es.consumers`: their rows never expire, and only `apply()` writes them.
    let projection_type = match ProjectionType::new(projection_type) {
        Ok(projection_type) => projection_type,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let tombstone_ttl = registry::tombstone_ttl(conn, projection_type.name())?;
    Ok(
        match projection::expire(
            conn,
            &projection_type,
            entry.written_by(index),
            body.max_events,
            tombstone_ttl,
        )? {
            Ok(mut expired) => {
                writes.append(&mut expired);
                Outcome::Applied
            }
            Err(e) => Outcome::Rejected(e.to_string()),
        },
    )
}

/// Store an `events.evict_immediately` request and record its ongoing purge.
///
/// The row goes in only when the request itself lands. A duplicate request adds no second purge,
/// and an atomic rollback of the request's bundle takes the row with it, since both are written
/// inside the bundle's savepoint.
///
/// Two rejections beyond `store_event`'s own. `es-links` on the request: a link to the root under
/// the purged key would make the request a member of the chain it purges, and under any other key
/// the edge would be removed by the cascade when the root is deleted. So the target travels only
/// in the body. A request whose root is its own id: the purge would delete the request
/// it is recording progress against. A root that is not stored is *not* a rejection; that purge
/// completes with `deleted: 0`.
fn apply_evict_request(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    if part.headers.contains(bundle::ES_LINKS) {
        return Ok(Outcome::Rejected(format!(
            "{} must not carry {}: the chain to purge is named in the body",
            evict::EVENTS_EVICT_IMMEDIATELY,
            bundle::ES_LINKS
        )));
    }
    let body = match evict::EvictRequestBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let request_id = part
        .headers
        .get(bundle::ES_ID)
        .unwrap_or_default()
        .to_string();
    if body.start_of_chain == request_id {
        return Ok(Outcome::Rejected(format!(
            "{} may not name itself as start_of_chain",
            evict::EVENTS_EVICT_IMMEDIATELY
        )));
    }

    let outcome = store_event(conn, entry, index, part, span, writes)?;
    if outcome == Outcome::Applied {
        event_store::insert_purge(
            conn,
            &OngoingPurge {
                log_index: entry.log_index,
                part: index as u32,
                request_id,
                start_of_chain: body.start_of_chain,
                link_key: body.events_caused_via_link,
            },
        )?;
    }
    Ok(outcome)
}

/// Store a `group.configured` event and set its key in the group configuration.
///
/// The key is set only when the event itself lands, as with [`apply_evict_request`]: a duplicate
/// changes nothing, and an atomic rollback of the bundle takes the new value with it. A part that
/// [`group_config::check_configured`] refuses is rejected, and nothing is stored, so the event
/// store never holds a configuration event that the table does not reflect.
fn apply_group_configured(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let body = match group_config::check_configured(entry.group, &part) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let outcome = store_event(conn, entry, index, part, span, writes)?;
    if outcome == Outcome::Applied {
        event_store::set_config(conn, &body.key, &body.value)?;
    }
    Ok(outcome)
}

/// Refuses a topic control event that is not on the group-topic, or that names the group-topic,
/// the evict topic or the acks topic, which are never declared.
fn on_group_topic(group: GroupId, part: &Part, kind: &str, name: &str) -> Result<(), String> {
    let group_topic = group.to_string();
    match part.headers.get(bundle::ES_TOPIC) {
        Some(topic) if topic == group_topic => {}
        topic => {
            return Err(format!(
                "{kind} must be on the group-topic {group_topic}, not {topic:?}"
            ))
        }
    }
    if undeclared_core_topic(group, name) {
        return Err(format!(
            "{kind} cannot name {name:?}, which exists without being declared"
        ));
    }
    Ok(())
}

/// Store a `topic.created` event, and declare its topic. Returns the verdict and whether this
/// call stored the part.
///
/// Checks, in order: the body ([`TopicCreatedBody::decode`]); that the event is on the
/// group-topic and does not name a topic that exists without being declared; dedup, so that a
/// retried submission is a duplicate rather than a rejection; and the lifecycle rules:
///
/// - [`topic::REGISTRY_TYPE`] is declared only in the group's first application entry, and only
///   once;
/// - `asProjection: true` needs a loaded registry;
/// - a topic that already has a registry row cannot be created again with other attributes. A
///   `topic.created` whose `asProjection`, `ttl`, `tombstoneTtl` and `consensus` all
///   match the row is Applied as a no-op: nothing is stored, and the row keeps its source index.
///   A writer can therefore declare its topic each time it starts. The exception is
///   [`topic::REGISTRY_TYPE`], which only the group's first entry can declare (ADR 0013).
///
/// When the event lands, `asProjection: true` creates the type's table, and if the registry is
/// loaded (the registry's own declaration included) the topic's row is written with this entry's
/// log index as its source index.
fn apply_topic_created(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<(Outcome, bool), LimboError> {
    let body = match TopicCreatedBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(kept(Outcome::Rejected(e))),
    };
    if let Err(e) = on_group_topic(entry.group, &part, topic::TOPIC_CREATED, &body.name) {
        return Ok(kept(Outcome::Rejected(e)));
    }
    if event_store::contains(conn, part.headers.get(bundle::ES_ID).unwrap_or_default())? {
        return Ok(kept(Outcome::Duplicate));
    }
    let projection_type = body.projection_type;

    let loaded = registry::is_loaded(conn)?;
    if projection_type
        .as_ref()
        .is_some_and(ProjectionType::is_registry)
    {
        if !entry.first_entry {
            return Ok(kept(Outcome::Rejected(topic::registry_after_first_entry())));
        }
        if loaded {
            return Ok(kept(Outcome::Rejected(format!(
                "{} is already declared",
                topic::REGISTRY_TYPE
            ))));
        }
    } else if projection_type.is_some() && !loaded {
        return Ok(kept(Outcome::Rejected(format!(
            "{:?} cannot be a projection type: this group has no topic registry, which only its \
             first entry can declare",
            body.name
        ))));
    } else if loaded {
        if let Some(existing) = registry::read_loaded(conn, &body.name)? {
            let same = existing.as_projection == projection_type.is_some()
                && existing.ttl == body.ttl
                && existing.tombstone_ttl == body.tombstone_ttl
                && existing.consensus == body.consensus;
            if same {
                // Applied, but not stored.
                return Ok((Outcome::Applied, false));
            }
            return Ok(kept(Outcome::Rejected(format!(
                "topic {:?} already exists with other attributes",
                body.name
            ))));
        }
    }

    let outcome = store_event(conn, entry, index, part, span, writes)?;
    if outcome != Outcome::Applied {
        return Ok(kept(outcome));
    }
    if let Some(projection_type) = &projection_type {
        projection::create_table(conn, projection_type)?;
    }
    if registry::is_loaded(conn)? {
        registry::write(
            conn,
            &RegistryRow {
                name: body.name,
                as_projection: projection_type.is_some(),
                ttl: body.ttl,
                tombstone_ttl: body.tombstone_ttl,
                consensus: body.consensus,
            },
            entry.written_by(index),
            writes,
        )?;
    }
    Ok(kept(Outcome::Applied))
}

/// Store a `topic.changed` event, and set its topic's TTL, and its tombstone TTL when the body
/// has one, in the registry.
///
/// Rejected when the body does not decode, the event is not on the group-topic or names the
/// group-topic, the evict topic or the acks topic, the registry is not loaded, the topic has no
/// registry row, the body has a `tombstonePurgeAfter` and the topic is not a projection type, or
/// the body has a `recalculateExisting` and names the registry, whose rows never expire. A new
/// TTL applies to events, rows and tombstones written after this part, including later parts of
/// the same entry.
///
/// Without `recalculateExisting` it does not change those already stored. With it, the event
/// also records an ongoing TTL recalculation in `es_ttl_recalcs`, in the same savepoint, which
/// the leader's TTL loop then carries out with `topic.ttl_recalc_chunk` entries
/// ([`run_ttl_recalc_chunk`]). The row goes in only when the event itself lands, as with
/// [`apply_evict_request`].
fn apply_topic_changed(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: Part<'_>,
    span: PartSpan,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let body = match TopicChangedBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    if let Err(e) = on_group_topic(entry.group, &part, topic::TOPIC_CHANGED, &body.name) {
        return Ok(Outcome::Rejected(e));
    }
    let request_id = part
        .headers
        .get(bundle::ES_ID)
        .unwrap_or_default()
        .to_string();
    if event_store::contains(conn, &request_id)? {
        return Ok(Outcome::Duplicate);
    }
    if !registry::is_loaded(conn)? {
        return Ok(Outcome::Rejected(format!(
            "{} needs a topic registry, and this group has none",
            topic::TOPIC_CHANGED
        )));
    }
    let Some(row) = registry::read(conn, &body.name)? else {
        return Ok(Outcome::Rejected(format!(
            "topic {:?} has no registry row to change",
            body.name
        )));
    };
    if let Some(field) = body.needs_projection_type() {
        if !row.as_projection {
            return Ok(Outcome::Rejected(topic::field_needs_projection_type(
                field, &body.name,
            )));
        }
    }
    if body.recalculate_existing.is_some() && body.name == topic::REGISTRY_TYPE {
        return Ok(Outcome::Rejected(format!(
            "{} rows never expire, so they have no TTL to recalculate",
            topic::REGISTRY_TYPE
        )));
    }

    let changed = RegistryRow {
        ttl: body.ttl,
        tombstone_ttl: body.tombstone_ttl.unwrap_or(row.tombstone_ttl),
        ..row
    };
    let outcome = store_event(conn, entry, index, part, span, writes)?;
    if outcome == Outcome::Applied {
        if let Some(recalc) = &body.recalculate_existing {
            let target = match recalc.mode {
                RecalcMode::Relative => RecalcTarget::Relative {
                    ttl: changed.ttl,
                    tombstone_ttl: changed.tombstone_ttl,
                },
                RecalcMode::Absolute => RecalcTarget::Absolute {
                    delete_after: recalc.delete_after,
                    tombstone_purge_after: recalc.tombstone_purge_after,
                },
            };
            let cursor = if changed.as_projection {
                RecalcCursor::Projection(None)
            } else {
                RecalcCursor::Events(None)
            };
            event_store::insert_recalc(
                conn,
                &OngoingRecalc {
                    log_index: entry.log_index,
                    part: index as u32,
                    request_id,
                    topic: changed.name.clone(),
                    target,
                    cursor,
                },
            )?;
        }
        registry::write(conn, &changed, entry.written_by(index), writes)?;
    }
    Ok(outcome)
}

/// Run one chunk of an ongoing TTL recalculation: recompute the `delete_after` of at most
/// `max_rows` rows of its topic, after its cursor and written before its `topic.changed`'s
/// position `(log_index, part)`, and move the cursor past them. Rows from earlier parts of the
/// `topic.changed`'s own entry were written before the change, so they are recomputed.
///
/// The rows are picked with a plain bounded `SELECT` in cursor order: `(log_index, part)` for an
/// events topic ([`event_store::recalc_events_page`]), and `id` for a projection type
/// ([`projection::recalc_page`]). Each new value is computed here and written with
/// `UPDATE ... WHERE id = ?`. Everything comes from the recalculation's row, the stored rows and
/// this entry's stamps, never from a clock (ADR 0005):
///
/// - events, relative: `ingested_at + min(es-ttl, ttl, governing)`, where `es-ttl` is read from
///   the event's stored headers and the governing TTL is the one stamped on this chunk's entry;
/// - events, absolute: `min(deleteAfter, ingested_at + governing)`. Applying the `topic.changed`
///   makes sure that an events topic's absolute recalculation has a `deleteAfter`: `check()` needs
///   at least one timestamp, and `apply()` refuses `tombstonePurgeAfter` on a topic that is not a
///   projection type. If one ever lacked it, the chunk would change nothing and complete. In both
///   modes an event tombstone is not picked: it keeps the purge time that its TTL chunk gave it;
/// - projection rows, relative: `upserted_at + ttl` for a live row and
///   `upserted_at + tombstone ttl` for a tombstone, not capped by the governing TTL, as at upsert;
/// - projection rows, absolute: `deleteAfter` for a live row and `tombstonePurgeAfter` for a
///   tombstone. A row whose class has no value is not picked.
///
/// A chunk that picks fewer than `max_rows` rows has reached the end: it removes the
/// recalculation's row and stores `topic.ttl_recalc_completed` on the group-topic. A chunk whose
/// recalculation is not recorded is `Applied` and changes nothing, as an evict chunk for a
/// finished purge is ([`run_evict_chunk`]).
fn run_ttl_recalc_chunk(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: &Part,
    written: &mut Written,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let body = match ttl::TtlRecalcChunkBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    let Some((completed_part, _)) = tally_parts(entry.parts, index) else {
        return Ok(Outcome::Rejected(
            "too many parts to give this chunk's completion a position".to_string(),
        ));
    };
    let Some(recalc) = event_store::recalc(conn, (body.recalc_log_index, body.recalc_part))? else {
        return Ok(Outcome::Applied);
    };
    let picked = match &recalc.cursor {
        RecalcCursor::Projection(after) => {
            recalc_projection_rows(conn, &recalc, after.as_deref(), body.max_rows)?
        }
        RecalcCursor::Events(after) => recalc_events(conn, entry, &recalc, *after, body.max_rows)?,
    };
    if picked >= body.max_rows {
        return Ok(Outcome::Applied);
    }
    event_store::delete_recalc(conn, (recalc.log_index, recalc.part))?;
    let completed = ttl::TtlRecalcCompletedBody {
        request: recalc.request_id.clone(),
        name: recalc.topic.clone(),
        recalc_log_index: recalc.log_index,
        recalc_part: recalc.part,
    };
    store_report(
        conn,
        entry,
        written,
        Report {
            position: completed_part,
            event_kind: ttl::TOPIC_TTL_RECALC_COMPLETED,
            topic: entry.group.to_string(),
            request: &recalc.request_id,
            body: completed.encode(),
        },
        writes,
    )?;
    Ok(Outcome::Applied)
}

/// One events chunk of [`run_ttl_recalc_chunk`], after `after`. Returns how many events it
/// picked.
///
/// An event whose stored headers or `es-ttl` cannot be read keeps its `delete_after`, and a
/// warning is logged. Ingestion runs the same check, so this does not happen; if it did, the
/// same bytes would fail on every member, and failing `apply()` would stop the whole group.
fn recalc_events(
    conn: &Conn,
    entry: Entry,
    recalc: &OngoingRecalc,
    after: Option<event_store::Position>,
    max_rows: u64,
) -> Result<u64, LimboError> {
    /// What an events chunk sets: the topic TTL to recompute from, or a fixed `deleteAfter`.
    enum EventsTarget {
        Relative(Option<Duration>),
        Absolute(i64),
    }
    let target = match recalc.target {
        RecalcTarget::Relative { ttl, .. } => EventsTarget::Relative(ttl),
        RecalcTarget::Absolute {
            delete_after: Some(delete_after),
            ..
        } => EventsTarget::Absolute(delete_after),
        RecalcTarget::Absolute {
            delete_after: None, ..
        } => return Ok(0),
    };
    let page = event_store::recalc_events_page(
        conn,
        &recalc.topic,
        (recalc.log_index, recalc.part),
        after,
        max_rows,
    )?;
    let Some(last) = page.last().map(|event| event.position) else {
        return Ok(0);
    };
    let picked = page.len() as u64;
    for event in page {
        let delete_after = match target {
            EventsTarget::Relative(topic_ttl) => {
                let requested = serde_json::from_slice::<Headers>(&event.headers)
                    .map_err(|e| e.to_string())
                    .and_then(|headers| requested_ttl(&headers));
                let requested = match requested {
                    Ok(requested) => requested,
                    Err(e) => {
                        tracing::warn!(
                            topic = %recalc.topic,
                            recalc_log_index = recalc.log_index,
                            recalc_part = recalc.part,
                            event = %event.id,
                            error = %e,
                            "stored es-ttl unreadable; delete_after left as is"
                        );
                        continue;
                    }
                };
                registry::expires_at(
                    event.ingested_at,
                    effective_ttl(effective_ttl(requested, topic_ttl), entry.governing_ttl),
                )
            }
            EventsTarget::Absolute(delete_after) => Some(match entry.governing_ttl {
                Some(governing) => delete_after.min(registry::plus(event.ingested_at, governing)),
                None => delete_after,
            }),
        };
        event_store::set_delete_after(conn, &event.id, delete_after)?;
    }
    event_store::set_recalc_events_cursor(conn, (recalc.log_index, recalc.part), last)?;
    Ok(picked)
}

/// One projection chunk of [`run_ttl_recalc_chunk`], after row `after`. Returns how many rows
/// it picked.
///
/// A recalculation names a topic that was a projection type when it was recorded, and a type
/// never stops being one, so its table should exist. If the name does not make a projection type
/// or the table is missing, there is nothing to recompute: a warning is logged, and the
/// recalculation completes.
fn recalc_projection_rows(
    conn: &Conn,
    recalc: &OngoingRecalc,
    after: Option<&str>,
    max_rows: u64,
) -> Result<u64, LimboError> {
    let projection_type = match ProjectionType::new(recalc.topic.as_str()) {
        Ok(projection_type) => projection_type,
        Err(reason) => {
            tracing::warn!(
                topic = recalc.topic,
                %reason,
                "ttl recalculation names no projection type; completing without recomputing"
            );
            return Ok(0);
        }
    };
    if !projection::table_exists_for(conn, &projection_type)? {
        tracing::warn!(
            topic = recalc.topic,
            "ttl recalculation's projection table is missing; completing without recomputing"
        );
        return Ok(0);
    }
    let classes = match recalc.target {
        RecalcTarget::Relative { .. } => projection::RowClasses::All,
        RecalcTarget::Absolute {
            delete_after,
            tombstone_purge_after,
        } => match (delete_after.is_some(), tombstone_purge_after.is_some()) {
            (true, true) => projection::RowClasses::All,
            (true, false) => projection::RowClasses::Live,
            (false, true) => projection::RowClasses::Tombstones,
            (false, false) => return Ok(0),
        },
    };
    let page = projection::recalc_page(
        conn,
        &projection_type,
        after,
        (recalc.log_index, recalc.part),
        classes,
        max_rows,
    )?;
    let Some(last) = page.last().map(|row| row.id.clone()) else {
        return Ok(0);
    };
    let picked = page.len() as u64;
    for row in page {
        let delete_after = match recalc.target {
            RecalcTarget::Relative { ttl, tombstone_ttl } => {
                let ttl = if row.tombstone { tombstone_ttl } else { ttl };
                registry::expires_at(row.upserted_at, ttl)
            }
            RecalcTarget::Absolute {
                delete_after,
                tombstone_purge_after,
            } => {
                if row.tombstone {
                    tombstone_purge_after
                } else {
                    delete_after
                }
            }
        };
        projection::set_delete_after(conn, &projection_type, &row.id, delete_after)?;
    }
    event_store::set_recalc_projection_cursor(conn, (recalc.log_index, recalc.part), &last)?;
    Ok(picked)
}

/// Run one chunk of an ongoing chain purge.
///
/// Deletes the newest `max_events` stored members of the chain, then:
///
/// - if it deleted any, stores `events.evict_progress { request, deleted }`;
/// - if the chain is now empty, removes the purge's row and stores
///   `events.evict_completed { request, deleted }`, where `deleted` sums the progress events
///   linked to the request.
///
/// `deleted` is `min(before, max_events)`, where `before` is the chain count read with the
/// companion query, rather than an engine's rows-changed statistic. The delete removes exactly
/// that many members (`turso-conformance/tests/claim_recursive_cte_chain_delete.rs`), so the
/// chain is empty after the chunk when `deleted == before`, and the chunk that takes the last
/// member also completes the purge.
///
/// A chunk whose request has no ongoing purge is `Applied` and changes nothing. That is the
/// ordinary fate of a chunk proposed from a stale read, for example by a new leader that had not
/// yet applied the chunk that completed the purge. It is not a rejection, because the purge loop
/// treats rejections as failures and this case is routine.
fn run_evict_chunk(
    conn: &Conn,
    entry: Entry,
    index: usize,
    part: &Part,
    written: &mut Written,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<Outcome, LimboError> {
    let body = match evict::EvictChunkBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    // Computed before anything is deleted, so an entry too large to address its tallies is
    // rejected whole rather than half-applied.
    let Some((progress_part, completed_part)) = tally_parts(entry.parts, index) else {
        return Ok(Outcome::Rejected(
            "too many parts to give this chunk's tallies a position".to_string(),
        ));
    };
    let Some(purge) = event_store::purge_for_request(conn, &body.request)? else {
        return Ok(Outcome::Applied);
    };
    if purge.start_of_chain != body.start_of_chain || purge.link_key != body.events_caused_via_link
    {
        return Ok(Outcome::Rejected(format!(
            "chunk names chain ({:?}, {:?}) but request {} purges ({:?}, {:?})",
            body.start_of_chain,
            body.events_caused_via_link,
            purge.request_id,
            purge.start_of_chain,
            purge.link_key
        )));
    }

    let root = &purge.start_of_chain;
    let key = &purge.link_key;
    let before = event_store::chain_count(conn, root, key)?;
    let purged = event_store::chain_chunk(
        conn,
        root,
        key,
        body.max_events,
        entry.ingested_at,
        entry.log_index,
    )?;
    written.purged.extend(purged);
    let deleted = before.min(body.max_events);
    debug_assert_eq!(
        event_store::chain_count(conn, root, key)?,
        before - deleted,
        "a chunk must delete exactly min(before, max_events) members"
    );

    // The earlier progress events are summed before this chunk stores its own. The new event's
    // bytes reach `es_bundles` only when `write_bundle` runs, so `links_to` cannot read its body
    // yet. Its count is added here instead, under the same condition in which `links_to` would
    // have found it: the event was stored, and the request that its link edge points to is
    // stored and live, since `insert_links` skips a tombstoned target.
    let earlier = if deleted == before {
        Some(recorded_total(conn, &purge.request_id)?)
    } else {
        None
    };
    let progress_counted = deleted > 0
        && store_tally(
            conn,
            entry,
            written,
            progress_part,
            evict::EVENTS_EVICT_PROGRESS,
            evict::EvictTallyBody::new(&purge.request_id, deleted),
            writes,
        )?
        && event_store::contains_live(conn, &purge.request_id)?;
    if let Some(earlier) = earlier {
        let total = if progress_counted {
            earlier.saturating_add(deleted)
        } else {
            earlier
        };
        event_store::delete_purge(conn, purge.log_index, purge.part)?;
        store_tally(
            conn,
            entry,
            written,
            completed_part,
            evict::EVENTS_EVICT_COMPLETED,
            evict::EvictTallyBody::new(&purge.request_id, total),
            writes,
        )?;
        // Every entry that carried an event of this chain comes before this one, so each node
        // compacts its log through here (`docs/adr/0008-chain-purge.md`, Residual copies).
        state_machine::raise_compact_through(conn, entry.log_index)
            .map_err(|e| LimboError::InternalError(e.to_string()))?;
    }
    Ok(Outcome::Applied)
}

/// The part numbers for the progress and completion events of the chunk at `index`. They come
/// after the bundle's own parts, two per chunk, so they are unique within the entry and depend only
/// on the entry. Returns `None` if either does not fit a `u32`.
fn tally_parts(parts: usize, index: usize) -> Option<(u32, u32)> {
    let progress = parts.checked_add(index.checked_mul(2)?)?;
    Some((
        progress.try_into().ok()?,
        progress.checked_add(1)?.try_into().ok()?,
    ))
}

/// Store a chain purge's progress or completion event, written by `apply()` itself in
/// `evict::EVICT_TOPIC`; see [`store_report`]. Returns whether the tally was stored.
fn store_tally(
    conn: &Conn,
    entry: Entry,
    written: &mut Written,
    position: u32,
    event_kind: &'static str,
    tally: evict::EvictTallyBody,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<bool, LimboError> {
    store_report(
        conn,
        entry,
        written,
        Report {
            position,
            event_kind,
            topic: evict::EVICT_TOPIC.to_string(),
            request: &tally.request,
            body: tally.encode(),
        },
        writes,
    )
}

/// An event that `apply()` writes itself to report on a request: a chain purge's progress or
/// completion, or a TTL recalculation's completion.
struct Report<'a> {
    /// Its part number in the entry, from which its id is minted.
    position: u32,
    event_kind: &'static str,
    topic: String,
    /// The `es-id` of the request it reports on, which it links to under `evict::TALLY_LINK`.
    request: &'a str,
    /// Its JSON body.
    body: Vec<u8>,
}

/// Store `report`.
///
/// It goes through `store_event` like a client's event, so its retention comes from the entry's
/// own stamps exactly as a client event's would: `ingested_at` is the chunk entry's, and with no
/// `es-ttl` of its own its `delete_after` is the governing ceiling's. Its id is a function of its
/// position. If a client already published an event with that id, the report is dropped as a
/// duplicate, the same on every member, and each member logs a warning with the outcome. Returns
/// whether the report was stored.
///
/// The entry has no bytes for the report, so they go in `written`, and come out again if it was
/// not stored.
fn store_report(
    conn: &Conn,
    entry: Entry,
    written: &mut Written,
    report: Report,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<bool, LimboError> {
    let id = evict::synthesized_id(entry.log_index, report.position);
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, report.event_kind);
    headers.push(bundle::ES_ID, id.clone());
    headers.push(bundle::ES_TOPIC, report.topic);
    // Required of every stored event, and a report asks for no retention of its own.
    headers.push(bundle::ES_TTL, bundle::duration::NEVER);
    headers.push(
        bundle::ES_LINKS,
        serde_json::json!({ evict::TALLY_LINK: report.request }).to_string(),
    );
    headers.push(bundle::CONTENT_TYPE, "application/json");
    let part = Part::new(headers, report.body);
    let span = written.append(&part);
    let outcome = store_event(conn, entry, report.position as usize, part, span, writes)?;
    if outcome != Outcome::Applied {
        written.unappend();
        tracing::warn!(
            request = report.request,
            id,
            event_kind = report.event_kind,
            ?outcome,
            "an event written by apply() was not stored"
        );
    }
    Ok(outcome == Outcome::Applied)
}

/// The sum of `deleted` over the progress events linked to `request`.
///
/// Read through the link edges, so it counts only progress events whose edge to the request still
/// exists. If the request itself has been evicted, the cascade has removed the edges from every
/// progress event to it, earlier ones included, and later progress events land without one, so
/// the total counts none of them.
fn recorded_total(conn: &Conn, request: &str) -> Result<u64, LimboError> {
    let mut total = 0u64;
    for (_, event) in event_store::links_to_of_kind(
        conn,
        request,
        Some(evict::TALLY_LINK),
        Some(evict::EVENTS_EVICT_PROGRESS),
    )? {
        match evict::EvictTallyBody::decode(&event.body) {
            Ok(tally) if tally.request == request => {
                total = total.saturating_add(tally.deleted);
            }
            Ok(tally) => tracing::warn!(
                request,
                event_id = %event.id,
                names = %tally.request,
                "progress event names another request; left out of the completion total"
            ),
            Err(e) => tracing::warn!(
                request,
                event_id = %event.id,
                error = %e,
                "progress event body does not decode; left out of the completion total"
            ),
        }
    }
    Ok(total)
}

/// A bundle-wide rejection, reported once per part so the caller can still
/// address the diagnostic to a position.
fn reject_all(parts: usize, reason: impl Into<String>) -> Vec<PartOutcome> {
    let reason = reason.into();
    (0..parts.max(1))
        .map(|part| PartOutcome {
            part: part as u32,
            outcome: Outcome::Rejected(reason.clone()),
            stored: false,
        })
        .collect()
}

/// Restate every part's outcome after an atomic rollback.
///
/// Per-part verdicts are diagnostics, not partial-commit instructions: nothing
/// landed, so no part may still report `Applied`. The offending part keeps its
/// own reason — which is the diagnostic's whole job — and the rest name it.
fn rolled_back(outcomes: Vec<PartOutcome>, index: usize, reason: &str) -> Vec<PartOutcome> {
    outcomes
        .into_iter()
        .map(|outcome| {
            if outcome.part as usize == index {
                outcome
            } else {
                PartOutcome {
                    part: outcome.part,
                    outcome: Outcome::Rejected(format!(
                        "bundle rolled back: part {index} was rejected ({reason})"
                    )),
                    stored: false,
                }
            }
        })
        .collect()
}

/// The leader's `es-ingested-at` stamp: `Ok(None)` when it is absent, an error when it is not an
/// integer number of milliseconds.
fn outer_ingested_at(bundle: &Bundle) -> Result<Option<i64>, String> {
    match bundle.headers.get(bundle::ES_INGESTED_AT) {
        None => Ok(None),
        Some(value) => value
            .parse()
            .map(Some)
            .map_err(|_| format!("{} is not an integer: {value:?}", bundle::ES_INGESTED_AT)),
    }
}

/// The group's governing TTL ceiling from the outer `es-governing-ttl` stamp: `Ok(None)` for the
/// text `null`, which means no ceiling. A missing stamp is an error, not "unlimited", because the
/// leader always writes it, and so is an unreadable one: folding garbage into `None` would grant
/// the longest retention the group allows, which is the unsafe direction.
fn outer_governing_ttl(bundle: &Bundle) -> Result<Option<Duration>, String> {
    let name = bundle::ES_GOVERNING_TTL;
    let value = bundle
        .headers
        .get(name)
        .ok_or_else(|| format!("{name} is missing"))?;
    let ttl = bundle::duration::parse_nullable(value)
        .map_err(|e| format!("{name} must be an ISO 8601 duration or null: {e}, got {value:?}"))?;
    bundle::duration::check_ttl_or_never(name, ttl)?;
    Ok(ttl)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::Headers;
    use crate::storage::archive;
    use crate::storage::event_store::StoredEvent;
    use crate::storage::turso_db::{self, scratch_storage, Handle, Sql};

    const INGESTED_AT: i64 = 1_000_000;

    /// A connection with the production schema, driven the way `apply()` drives it: one outer
    /// transaction per batch, with each entry's demux savepointed inside it.
    fn store() -> Handle {
        let (db, _) = turso_db::open(
            &scratch_storage(),
            state_machine::TABLES,
            &state_machine::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        db.handle("test")
    }

    fn event(id: &str, topic: &str, body: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, topic.to_string());
        headers.push(bundle::ES_TTL, "null");
        Part::new(headers, body.as_bytes().to_vec())
    }

    /// A TTL in milliseconds as an ISO 8601 duration, or `null` for `None`: never.
    fn ttl_text(millis: Option<i64>) -> String {
        bundle::duration::format_nullable(millis.map(|millis| Duration::from_millis(millis as u64)))
    }

    /// A finite TTL of `millis`, as it reads back from the registry.
    fn ms(millis: i64) -> Option<Duration> {
        Some(Duration::from_millis(millis as u64))
    }

    /// A TTL in milliseconds as a body field: an ISO 8601 string, or `null` for `None`: never.
    fn ttl_json(millis: Option<i64>) -> serde_json::Value {
        match millis {
            Some(millis) => serde_json::Value::String(bundle::duration::format(
                Duration::from_millis(millis as u64),
            )),
            None => serde_json::Value::Null,
        }
    }

    /// Asks for a retention of `ttl_millis`, in place of the `es-ttl: null` that [`event`] sets.
    fn with_ttl(mut part: Part, ttl_millis: i64) -> Part {
        part.headers.set(bundle::ES_TTL, ttl_text(Some(ttl_millis)));
        part
    }

    fn id(n: u8) -> String {
        uuid::Uuid::from_bytes([n; 16]).to_string()
    }

    /// Encode a bundle the way the leader would: stamped, then encoded once.
    fn stamped(mut bundle: Bundle, governing_ttl: Option<i64>) -> Vec<u8> {
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, INGESTED_AT.to_string());
        bundle
            .headers
            .set(bundle::ES_GOVERNING_TTL, ttl_text(governing_ttl));
        bundle::encode(&bundle)
    }

    /// Stamps `bundle` as the leader of a group with no governing TTL would: `es-ingested-at`, and
    /// `es-governing-ttl: null`, which Gate 2 requires.
    fn stamp_ingested(bundle: &mut Bundle, ingested_at: impl ToString) {
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, ingested_at.to_string());
        bundle
            .headers
            .set(bundle::ES_GOVERNING_TTL, bundle::duration::NEVER);
    }

    fn non_atomic(parts: Vec<Part>) -> Bundle {
        let mut headers = Headers::new();
        headers.push(bundle::ES_ATOMIC, "false");
        Bundle::new(headers, parts)
    }

    /// Apply one entry inside its own batch transaction, as `apply()` does.
    fn apply(db: &Handle, log_index: u64, message: &[u8]) -> Vec<PartOutcome> {
        apply_announcing(db, log_index, message).0
    }

    /// [`apply`], with the projection writes that the entry announces.
    fn apply_announcing(
        db: &Handle,
        log_index: u64,
        message: &[u8],
    ) -> (Vec<PartOutcome>, Vec<ProjectionWrite>) {
        let (outcomes, announcements) = apply_collecting(db, log_index, message);
        (outcomes, announcements.writes)
    }

    /// [`apply`], with everything that the entry announces.
    fn apply_collecting(
        db: &Handle,
        log_index: u64,
        message: &[u8],
    ) -> (Vec<PartOutcome>, Announcements) {
        let mut tx = db.blocking_begin().expect("begin");
        let mut announcements = Announcements::default();
        let outcomes = apply_bundle(
            &mut tx,
            GroupId::nil(),
            log_index,
            message,
            &mut announcements,
        )
        .expect("demux")
        .parts;
        tx.commit().expect("commit");
        (outcomes, announcements)
    }

    fn verdicts(outcomes: &[PartOutcome]) -> Vec<Outcome> {
        outcomes.iter().map(|o| o.outcome.clone()).collect()
    }

    fn stored(db: &Handle) -> Vec<StoredEvent> {
        event_store::read_all(&db.blocking_read().expect("read guard")).expect("read")
    }

    fn probe(db: &Handle, table: &str, cutoff: i64) -> event_store::Probe {
        event_store::probe(&db.blocking_read().expect("read guard"), table, cutoff).expect("probe")
    }

    /// A part-scoped Gate 2 rejection that needs no plugin: a projection chunk naming a
    /// projection type whose table does not exist.
    fn rejectable_part() -> Part<'static> {
        let mut part = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("nonexistent", 10),
        )
        .parts
        .remove(0);
        part.headers.set(bundle::ES_ID, id(9));
        part
    }

    #[test]
    fn a_bundle_lands_one_row_per_part_with_its_own_position() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(2), "beta", "second"),
                ],
            ),
            None,
        );

        let result = apply(&db, 7, &message);

        assert_eq!(verdicts(&result), vec![Outcome::Applied, Outcome::Applied]);
        assert!(result.iter().all(|o| o.stored));
        let rows = stored(&db);
        assert_eq!(rows.len(), 2);
        // The address is `(index, part)`: both parts share the entry's index, and `part` is what
        // keeps them distinct. Before `part` joined the tuple, these two collided.
        assert_eq!((rows[0].log_index, rows[0].part), (7, 0));
        assert_eq!((rows[1].log_index, rows[1].part), (7, 1));
        assert_eq!(rows[0].body, b"first");
        assert_eq!(rows[1].body, b"second");
        // Topics are labels on a shared table, so a part bound for a topic no earlier event used
        // needs no declaration step to get there.
        assert_eq!(rows[0].topic, "alpha");
        assert_eq!(rows[1].topic, "beta");
    }

    /// The bundle's file is written before the transaction commits (ADR 0029). A crash in between
    /// leaves the file and no rows, and applying the same entry again writes the same bytes.
    #[test]
    fn replaying_an_entry_whose_transaction_was_lost_writes_the_same_file() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(2), "alpha", "second"),
                ],
            ),
            None,
        );
        {
            let mut tx = db.blocking_begin().expect("begin");
            apply_bundle(
                &mut tx,
                GroupId::nil(),
                7,
                &message,
                &mut Announcements::default(),
            )
            .expect("demux");
            tx.rollback().expect("the transaction never commits");
        }
        let left_behind = db
            .bundles()
            .read(7)
            .expect("the file outlives the rolled-back transaction");
        assert!(stored(&db).is_empty());
        assert!(bundle_row(&db, 7).is_none());

        apply(&db, 7, &message);

        assert_eq!(db.bundles().read(7).expect("file"), left_behind);
        assert_eq!(db.bundles().names().expect("names"), ["7.bundle"]);
        let rows = stored(&db);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].body, b"first");
        assert_eq!(rows[1].body, b"second");
    }

    #[test]
    fn a_duplicate_id_is_a_no_op_rather_than_a_failure() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "original")), None),
        );

        // Same id, different body, arriving again — alongside a fresh event, so this also pins
        // that the conflict does not take its bundle-mate down with it.
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "resent"),
                    event(&id(2), "alpha", "new"),
                ],
            ),
            None,
        );
        let result = apply(&db, 2, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Duplicate, Outcome::Applied]
        );
        let rows = stored(&db);
        assert_eq!(rows.len(), 2);
        // The original wins: a duplicate is dropped, never an upsert.
        assert_eq!(rows[0].body, b"original");
        assert_eq!(rows[0].log_index, 1);
        assert_eq!(rows[1].body, b"new");
    }

    #[test]
    fn a_duplicate_does_not_roll_back_an_atomic_bundle() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "original")), None),
        );

        // Atomic by default, and a dedup conflict still must not be fatal: 99 inserts and one
        // no-op is one transaction. This is why the atomicity knob governs only policy
        // rejections.
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "resent"),
                    event(&id(2), "alpha", "sibling"),
                ],
            ),
            None,
        );
        let result = apply(&db, 2, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Duplicate, Outcome::Applied]
        );
        assert_eq!(stored(&db).len(), 2, "the sibling must still have landed");
    }

    #[test]
    fn an_atomic_bundle_rolls_back_entirely_when_a_part_is_rejected() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![event(&id(1), "alpha", "doomed"), rejectable_part()],
            ),
            None,
        );

        let result = apply(&db, 1, &message);

        assert!(
            stored(&db).is_empty(),
            "an atomic bundle with a rejected part must land nothing"
        );
        // Per-part verdicts are diagnostics, not partial-commit instructions — so no part may
        // still claim it applied, and the one that actually failed keeps its own reason.
        assert!(matches!(result[1].outcome, Outcome::Rejected(_)));
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("part 0 should report the rollback, got {:?}", result[0]);
        };
        assert!(
            reason.contains("rolled back") && reason.contains("part 1"),
            "part 0's diagnostic should name the part that failed: {reason}"
        );
    }

    #[test]
    fn a_non_atomic_bundle_omits_the_rejected_part_and_commits_the_rest() {
        let db = store();
        let message = stamped(
            non_atomic(vec![
                event(&id(1), "alpha", "kept"),
                rejectable_part(),
                event(&id(2), "alpha", "also kept"),
            ]),
            None,
        );

        let result = apply(&db, 1, &message);

        assert!(matches!(result[1].outcome, Outcome::Rejected(_)));
        assert_eq!(result[0].outcome, Outcome::Applied);
        assert_eq!(result[2].outcome, Outcome::Applied);
        let rows = stored(&db);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].body, b"kept");
        assert_eq!(rows[1].body, b"also kept");
        // The omitted part still consumed its ordinal: a position is the part's place in the
        // bundle as submitted, not a running count of what survived.
        assert_eq!((rows[0].part, rows[1].part), (0, 2));
    }

    #[test]
    fn an_atomic_rollback_leaves_its_batch_mates_alone() {
        let db = store();
        let good = stamped(Bundle::single(event(&id(1), "alpha", "survivor")), None);
        let bad = stamped(
            Bundle::new(
                Headers::new(),
                vec![event(&id(2), "alpha", "doomed"), rejectable_part()],
            ),
            None,
        );

        // One transaction, two entries — the shape `apply()` actually gets from openraft, and
        // the reason the rollback is a savepoint rather than a `ROLLBACK`.
        let mut tx = db.blocking_begin().expect("begin");
        apply_bundle(
            &mut tx,
            GroupId::nil(),
            1,
            &good,
            &mut Announcements::default(),
        )
        .expect("demux good");
        apply_bundle(
            &mut tx,
            GroupId::nil(),
            2,
            &bad,
            &mut Announcements::default(),
        )
        .expect("demux bad");
        tx.commit().expect("commit");

        let rows = stored(&db);
        assert_eq!(
            rows.len(),
            1,
            "the batch-mate must survive its neighbour's rollback"
        );
        assert_eq!(rows[0].body, b"survivor");
    }

    #[test]
    fn the_governing_ttl_is_a_ceiling_not_a_flat_override() {
        let db = store();
        let governing = 90_000;
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    // Shorter than the ceiling: honoured. A metrics topic wanting one hour under
                    // a 90-day governing TTL must get one hour, not ninety days.
                    with_ttl(event(&id(1), "alpha", "short"), 1_000),
                    // Longer than the ceiling: clamped down to it.
                    with_ttl(event(&id(2), "alpha", "long"), 500_000),
                    // No request at all counts as infinity, so it clamps to the ceiling too.
                    event(&id(3), "alpha", "unset"),
                ],
            ),
            Some(governing),
        );

        apply(&db, 1, &message);

        let rows = stored(&db);
        assert_eq!(rows[0].delete_after, Some(INGESTED_AT + 1_000));
        assert_eq!(rows[1].delete_after, Some(INGESTED_AT + governing));
        assert_eq!(rows[2].delete_after, Some(INGESTED_AT + governing));
    }

    #[test]
    fn with_no_governing_ttl_an_unset_retention_means_never_evict() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "forever"),
                    with_ttl(event(&id(2), "alpha", "expiring"), 5_000),
                ],
            ),
            None,
        );

        apply(&db, 1, &message);

        let rows = stored(&db);
        // NULL rather than a far-future sentinel: the eviction predicate excludes it by ordinary
        // SQL comparison semantics, with no special-casing.
        assert_eq!(rows[0].delete_after, None);
        assert_eq!(rows[1].delete_after, Some(INGESTED_AT + 5_000));
    }

    #[test]
    fn delete_after_derives_from_the_carried_stamp_not_from_a_local_clock() {
        let db = store();
        // A stamp far in the past. If `apply()` read its own clock, `delete_after` would land
        // near now; it must land near the stamp, on every member, forever.
        let message = stamped(
            Bundle::single(with_ttl(event(&id(1), "alpha", "x"), 60_000)),
            None,
        );

        apply(&db, 1, &message);

        let rows = stored(&db);
        assert_eq!(rows[0].ingested_at, INGESTED_AT);
        assert_eq!(rows[0].delete_after, Some(INGESTED_AT + 60_000));
    }

    #[test]
    fn an_events_ttl_chunk_evicts_against_the_cutoff_the_entry_carries() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_ttl(event(&id(1), "alpha", "early"), 1_000),
                    with_ttl(event(&id(2), "alpha", "late"), 2_000),
                    event(&id(3), "alpha", "immortal"),
                ],
            ),
            None,
        );
        apply(&db, 1, &message);

        // A chunk whose carried stamp sits between the two expiries.
        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        stamp_ingested(&mut chunk, (INGESTED_AT + 1_500).to_string());
        let result = apply(&db, 2, &bundle::encode(&chunk));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        let rows = stored(&db);
        assert_eq!(rows.len(), 2, "only the already-expired row should go");
        assert_eq!(rows[0].body, b"late");
        assert_eq!(rows[1].body, b"immortal");
    }

    /// A rolled-back atomic bundle announces nothing that its TTL chunk expired.
    #[test]
    fn a_rolled_back_chunk_announces_no_expiry() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![with_ttl(event(&id(1), "alpha", "early"), 1_000)],
            ),
            None,
        );
        apply(&db, 1, &message);
        let chunk = || {
            crate::ttl::chunk_bundle(
                GroupId::nil(),
                crate::ttl::EVENTS_TTL_CHUNK,
                &crate::ttl::TtlChunkBody::events(10),
            )
        };
        let later = (INGESTED_AT + 1_500).to_string();

        let mut rejected = chunk();
        rejected.parts.push(rejectable_part());
        rejected.headers.set(bundle::ES_ATOMIC, "true");
        stamp_ingested(&mut rejected, &later);
        let (_, announced) = apply_collecting(&db, 2, &bundle::encode(&rejected));
        assert!(announced.expired.is_empty());
        assert_eq!(stored(&db).len(), 1, "the event is still live");

        // The chunk alone does announce it.
        let mut alone = chunk();
        stamp_ingested(&mut alone, &later);
        let (_, announced) = apply_collecting(&db, 3, &bundle::encode(&alone));
        assert_eq!(announced.expired.len(), 1);
        assert_eq!(announced.expired[0].id, id(1));
    }

    /// A row sitting *exactly* at the carried cutoff must survive.
    ///
    /// Without this, `an_events_ttl_chunk_evicts_against_the_cutoff_the_entry_carries` passes
    /// just as happily against a `<=` chunk: its rows sit either side of the cutoff, never on
    /// it, so nothing in the file distinguishes the two predicates. Spelling the boundary
    /// wrongly is a silent over-eviction of exactly the rows on it, and — because
    /// `any_expired` spells it `<` — it also desynchronises the driver loop's probe from what a
    /// chunk will actually take. `claim_4d` seeds id 70 at the cutoff for the same reason.
    #[test]
    fn a_row_expiring_exactly_at_the_cutoff_survives() {
        let db = store();
        let cutoff = INGESTED_AT + 1_500;
        apply(
            &db,
            1,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        // delete_after == cutoff: at it, not below it.
                        with_ttl(event(&id(1), "alpha", "at the boundary"), 1_500),
                        // One millisecond below: must go, so the chunk is doing work at all.
                        with_ttl(event(&id(2), "alpha", "just below"), 1_499),
                    ],
                ),
                None,
            ),
        );

        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        stamp_ingested(&mut chunk, cutoff.to_string());
        apply(&db, 2, &bundle::encode(&chunk));

        let rows = stored(&db);
        assert_eq!(
            rows.len(),
            1,
            "the chunk should take only the row below the cutoff, leaving the one at it"
        );
        assert_eq!(rows[0].body, b"at the boundary");
        assert_eq!(rows[0].delete_after, Some(cutoff));
    }

    #[test]
    fn a_chunk_is_not_itself_retained() {
        let db = store();
        let chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );

        let result = apply(&db, 1, &stamped(chunk, None));

        // Storing the evictor would subject it to its own eviction, and nothing needs to replay
        // it: a chunk is convergent, not idempotent.
        assert!(stored(&db).is_empty());
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert!(!result[0].stored, "an applied chunk is not stored");
    }

    #[test]
    fn a_chunk_removes_no_more_than_its_bound() {
        let db = store();
        let parts: Vec<Part> = (1..=5)
            .map(|n| with_ttl(event(&id(n), "alpha", "x"), 1_000))
            .collect();
        apply(&db, 1, &stamped(Bundle::new(Headers::new(), parts), None));

        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(2),
        );
        stamp_ingested(&mut chunk, (INGESTED_AT + 9_999).to_string());
        apply(&db, 2, &bundle::encode(&chunk));

        // Bounded, because the chunk runs on the single serial applier: an unbounded DELETE
        // after a TTL reduction would stall the log for its whole duration.
        assert_eq!(stored(&db).len(), 3);
    }

    #[test]
    fn a_projection_chunk_naming_an_unbuilt_type_is_rejected_not_an_error() {
        let db = store();

        let result = apply(&db, 1, &stamped(Bundle::single(rejectable_part()), None));

        // Deterministic on every member, because table existence is apply-visible — so this is
        // a rejection rather than the one thing `apply()` may never do.
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains("nonexistent_projections"), "{reason}");
    }

    /// A type that the registry does not list keeps no tombstones, so its chunk deletes the
    /// expired rows outright, and still announces them as deletes.
    #[test]
    fn a_projection_chunk_expires_its_own_types_table() {
        let db = store();
        let widget = ProjectionType::new("widget").expect("name");
        let tx = db.blocking_begin().expect("begin");
        projection::create_table(&tx, &widget).expect("create projection table");
        for (n, row, delete_after) in [(1u64, "a", 10), (2, "b", 900), (3, "c", 10)] {
            projection::put_row(
                &tx,
                &widget,
                ProjectionRow {
                    id: row.to_string(),
                    source_index: n,
                    headers: b"[]".to_vec(),
                    body: b"{}".to_vec(),
                    delete_after: Some(delete_after),
                    deleted_by: None,
                    upserted_at: 0,
                    upserted_log_index: 0,
                    upserted_part: 0,
                },
            )
            .expect("seed");
        }
        tx.commit().expect("commit");

        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("widget", 10),
        );
        stamp_ingested(&mut chunk, "500");
        let (result, writes) = apply_announcing(&db, 1, &bundle::encode(&chunk));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert!(
            !result[0].stored,
            "an applied projection chunk is not stored"
        );
        let deleted = |id: &str, source_index| ProjectionWrite::Deleted {
            projection_type: widget.clone(),
            id: id.to_string(),
            source_index,
            deleted_by: bundle::ES_TTL_TIME_CHECK.to_string(),
            bypassed: false,
        };
        assert_eq!(writes, vec![deleted("a", 1), deleted("c", 3)]);
        let conn = db.blocking_read().expect("read guard");
        let rows = projection::read_stored_rows(&conn, &widget, None, 10).expect("read rows");
        drop(conn);
        let shape: Vec<_> = rows
            .iter()
            .map(|row| (row.id.as_str(), row.delete_after, row.deleted_by.as_deref()))
            .collect();
        assert_eq!(shape, vec![("b", Some(900), None)]);
        // Projection TTL is a second, independent TTL over a second table — which is why there
        // are two chunk kinds rather than one. The row at 900 outlives this cutoff.
        assert_eq!(
            probe(&db, "widget_projections", 500),
            event_store::Probe::Quiet
        );
        assert_eq!(
            probe(&db, "widget_projections", 1_000),
            event_store::Probe::Expired
        );
        // The event store is untouched by a projection chunk.
        assert!(stored(&db).is_empty());
    }

    #[test]
    fn an_entry_that_never_passed_gate_one_is_rejected_rather_than_erroring() {
        let db = store();

        // Not reachable through `submit`, which decodes before proposing — but `apply()` must be
        // total for whatever the log holds, including what a buggy or hostile leader wrote.
        let result = apply(&db, 1, b"this is not a MIME message at all");

        assert!(matches!(result[0].outcome, Outcome::Rejected(_)));
        assert!(stored(&db).is_empty());
    }

    #[test]
    fn an_entry_missing_its_ingestion_stamp_is_rejected_rather_than_defaulting() {
        let db = store();
        // Unstamped: every retention derived from it would otherwise come from some fallback,
        // which is the divergence the stamp exists to prevent.
        let message = bundle::encode(&Bundle::single(event(&id(1), "alpha", "x")));

        let result = apply(&db, 1, &message);

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_INGESTED_AT), "{reason}");
        assert!(stored(&db).is_empty());
    }

    /// Applies a bundle with the leader's `es-ingested-at` stamp and the given `es-governing-ttl`
    /// value, or none, and returns the reason it was rejected.
    fn rejection_for_governing_ttl(governing: Option<&str>) -> String {
        let db = store();
        let mut bundle = Bundle::single(event(&id(1), "alpha", "x"));
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, INGESTED_AT.to_string());
        if let Some(governing) = governing {
            bundle.headers.set(bundle::ES_GOVERNING_TTL, governing);
        }

        let result = apply(&db, 1, &bundle::encode(&bundle));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(stored(&db).is_empty());
        reason.clone()
    }

    #[test]
    fn an_entry_missing_its_governing_ttl_stamp_is_rejected_rather_than_unlimited() {
        let reason = rejection_for_governing_ttl(None);
        assert!(reason.contains(bundle::ES_GOVERNING_TTL), "{reason}");
    }

    #[test]
    fn an_entry_with_an_unparseable_governing_ttl_stamp_is_rejected() {
        let reason = rejection_for_governing_ttl(Some("an hour"));
        assert!(reason.contains(bundle::ES_GOVERNING_TTL), "{reason}");
    }

    #[test]
    fn an_entry_with_a_governing_ttl_stamp_above_the_cap_is_rejected() {
        let reason = rejection_for_governing_ttl(Some("P366000D"));
        assert!(reason.contains(bundle::ES_GOVERNING_TTL), "{reason}");
    }

    #[test]
    fn an_event_part_missing_its_es_ttl_is_rejected_rather_than_never_expiring() {
        let db = store();
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, id(1));
        headers.push(bundle::ES_TOPIC, "alpha");
        let part = Part::new(headers, b"x".to_vec());

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_TTL), "{reason}");
        assert!(stored(&db).is_empty());
    }

    /// The stored `headers` blob is the only surviving copy of a part's headers once the log
    /// compacts past its entry, since `apply()` no longer retains the raw message. Nothing else
    /// reads it, so without this test the whole column could be written empty and every other
    /// test would stay green.
    #[test]
    fn a_parts_headers_and_kind_survive_into_the_row() {
        let db = store();
        let mut part = event(&id(1), "alpha", "body");
        part.headers.push(bundle::CONTENT_TYPE, "application/json");
        part.headers.push(bundle::ES_LINKS, r#"{"actor":"who"}"#);

        apply(&db, 1, &stamped(Bundle::single(part), None));

        let rows = stored(&db);
        assert_eq!(rows[0].event_kind, "test.happened");
        let headers: Headers =
            serde_json::from_slice(&rows[0].headers).expect("the blob is the part's headers");
        assert_eq!(headers.get(bundle::CONTENT_TYPE), Some("application/json"));
        assert_eq!(headers.get(bundle::ES_LINKS), Some(r#"{"actor":"who"}"#));
        assert_eq!(headers.get(bundle::ES_TOPIC), Some("alpha"));
    }

    /// An `es-ttl` of the largest duration that the parser reads would overflow
    /// `ingested_at + ttl`, which panics under `overflow-checks` and wraps without — the first
    /// is a poison pill, the second makes a debug member and a release member disagree.
    ///
    /// Gate 1 rejects it, so this cannot arrive through `submit`. It is tested here anyway
    /// because `apply()` must be total for whatever the log holds, and because the two
    /// mechanisms guarding it — the bound on a TTL and the saturation of the sum — must not be
    /// able to drift into each other's absence.
    #[test]
    fn an_absurd_retention_saturates_rather_than_overflowing() {
        let db = store();
        let mut part = event(&id(1), "alpha", "x");
        part.headers.set(bundle::ES_TTL, "PT9223372036854775S");

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        // Rejected by the re-run of Gate 1's bound before the arithmetic is even reached.
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_TTL), "{reason}");
        assert!(stored(&db).is_empty());
    }

    /// The same arithmetic, reached directly, with Gate 1's bound taken out of the picture.
    #[test]
    fn effective_retention_saturates_at_the_far_end_of_time() {
        assert_eq!(
            registry::plus(i64::MAX, bundle::duration::MAX_TTL),
            i64::MAX,
            "the guard this test stands for is `saturating_add`, not `+`"
        );
        assert_eq!(registry::expires_at(i64::MAX, None), None);
    }

    #[test]
    fn the_least_ttl_wins_and_null_counts_as_infinity() {
        let (five, nine) = (Duration::from_millis(5), Duration::from_millis(9));
        assert_eq!(effective_ttl(Some(five), Some(nine)), Some(five));
        assert_eq!(effective_ttl(Some(nine), Some(five)), Some(five));
        assert_eq!(effective_ttl(None, Some(five)), Some(five));
        assert_eq!(effective_ttl(Some(five), None), Some(five));
        assert_eq!(effective_ttl(None, None), None);
    }

    /// A chunk body may not exceed the apply-time ceiling, whatever it asks for.
    ///
    /// `max_events` arrives from the event body, so without the clamp any client that can
    /// publish a bundle can ask for an effectively unbounded `DELETE` on the single serial
    /// applier — the stall that "bounded" exists to prevent.
    #[test]
    fn an_oversized_chunk_bound_is_clamped_at_apply_time() {
        let decoded =
            ttl::TtlChunkBody::decode(br#"{"max_events": 18446744073709551615}"#).expect("decode");
        assert_eq!(decoded.max_events, ttl::MAX_MAX_EVENTS);

        // And the floor: a zero bound would have the driver loop propose no-op chunks forever,
        // since the probe can never go quiet if nothing is ever removed.
        let decoded = ttl::TtlChunkBody::decode(br#"{"max_events": 0}"#).expect("decode");
        assert_eq!(decoded.max_events, 1);
    }

    /// A chunk target that could never be a table name is rejected before it reaches `format!`.
    ///
    /// `table_exists` binds its parameter, so this is defence in depth rather than the only
    /// guard — but the two are separate, and only this distinguishes them.
    #[test]
    fn a_chunk_target_that_is_not_an_identifier_is_rejected_and_changes_nothing() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "keep me")), None),
        );

        let mut chunk = ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &ttl::TtlChunkBody::projection(r#"es_events"; DROP TABLE es_events--"#, 10),
        );
        chunk.headers.set(bundle::ES_ATOMIC, "false");
        let result = apply(&db, 2, &stamped(chunk, None));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(
            reason.contains("must be name or namespace.name"),
            "{reason}"
        );
        assert_eq!(stored(&db).len(), 1, "the event store must be intact");
    }

    /// Gate 2 re-derives Gate 1's structural verdict, and that branch has to be reachable.
    ///
    /// The malformed-bytes test returns from `decode` above it, so without this the whole
    /// `structural_checks` re-run could be deleted with every test still green. `es-ttl` on the
    /// outer message decodes cleanly and violates a structural rule, which is exactly the shape
    /// needed.
    #[test]
    fn an_entry_violating_a_structural_rule_is_rejected_at_gate_two() {
        let db = store();
        let mut outer = Headers::new();
        outer.push(bundle::ES_TTL, "PT1S");
        let message = stamped(Bundle::new(outer, vec![event(&id(1), "alpha", "x")]), None);

        let result = apply(&db, 1, &message);

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_TTL), "{reason}");
        assert!(stored(&db).is_empty());
    }

    /// An entry that only the Gate 1-only checks would reject (a malformed `es-positions`
    /// element, or a misplaced or misspelled `es-get-duplicate-position`) still lands when it is
    /// replayed, because `apply()` never runs those checks.
    #[test]
    fn apply_ignores_the_gate_one_only_checks() {
        let db = store();
        let mut part = event(&id(1), "alpha", "x");
        part.headers.push(bundle::ES_POSITIONS, "[{}]");
        part.headers
            .push(bundle::ES_GET_DUPLICATE_POSITION, "sometimes");
        let mut outer = Headers::new();
        outer.push(bundle::ES_GET_DUPLICATE_POSITION, "sometimes");
        let message = stamped(Bundle::new(outer, vec![part]), None);

        let result = apply(&db, 1, &message);

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(stored(&db).len(), 1);
    }

    // --- consumer positions ---

    const CONSUMER: &str = "0193b2f4-0000-7000-8000-00000000c0de";

    /// An `ack` or `nack` part with id `n` on `es.acks`, acking `acked`, from `consumer` when it
    /// is given.
    fn ack_part(n: u8, kind: &'static str, consumer: Option<&str>, acked: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_ID, id(n));
        headers.push(bundle::ES_TOPIC, bundle::kinds::ACKS_TOPIC);
        headers.push(bundle::ES_TTL, "null");
        headers.push(
            bundle::ES_LINKS,
            format!(r#"{{"{}":"{acked}"}}"#, bundle::kinds::ACKED_LINK),
        );
        if let Some(consumer) = consumer {
            headers.push(bundle::ES_CONSUMER, consumer.to_string());
        }
        Part::new(headers, Vec::new())
    }

    fn ack(n: u8, acked: &str) -> Part<'static> {
        ack_part(n, bundle::kinds::ACK, Some(CONSUMER), acked)
    }

    /// `consumer`'s stored position and the row's source index.
    fn consumer_position(db: &Handle, consumer: &str) -> Option<(topic::ConsumerPosition, u64)> {
        let conn = db.blocking_read().expect("read guard");
        let consumers = ProjectionType::consumers();
        if !projection::table_exists_for(&conn, &consumers).expect("table_exists") {
            return None;
        }
        projection::read_row(&conn, &consumers, consumer)
            .expect("read row")
            .map(|row| {
                let position = serde_json::from_slice(&row.body).expect("a position body");
                (position, row.source_index)
            })
    }

    fn position(index: u64, part: u32) -> topic::ConsumerPosition {
        topic::ConsumerPosition { index, part }
    }

    /// Events at (1, 0), (1, 1) and (2, 0).
    fn store_with_events_to_ack() -> Handle {
        let db = store();
        let first = Bundle::new(
            Headers::new(),
            vec![event(&id(1), "alpha", "a"), event(&id(2), "beta", "b")],
        );
        apply(&db, 1, &stamped(first, None));
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&id(3), "alpha", "c")), None),
        );
        db
    }

    /// An ack raises its consumer's row to the acked event's position, with the ack's log index
    /// as the source index, and announces the write. An ack of an earlier event does not lower
    /// it, and an ack of the same event again changes nothing.
    #[test]
    fn an_ack_raises_its_consumers_position_and_the_highest_wins() {
        let db = store_with_events_to_ack();
        assert_eq!(consumer_position(&db, CONSUMER), None);
        let types = |db: &Handle| {
            registry::projection_types(&db.blocking_read().expect("read guard")).expect("types")
        };
        assert_eq!(types(&db), vec![]);

        let (outcomes, writes) =
            apply_announcing(&db, 3, &stamped(Bundle::single(ack(10, &id(2))), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(outcomes[0].stored, "the ack itself is stored on es.acks");
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(1, 1), 3)));
        let [ProjectionWrite::Upserted {
            projection_type,
            row,
        }] = writes.as_slice()
        else {
            panic!("expected one upsert, got {writes:?}");
        };
        assert!(projection_type.is_consumers());
        assert_eq!(row.id, CONSUMER);
        // Checkpoints carry the positions once they have a table.
        assert_eq!(types(&db), vec![ProjectionType::consumers()]);

        apply(&db, 4, &stamped(Bundle::single(ack(11, &id(3))), None));
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(2, 0), 4)));

        for (log_index, (n, acked)) in [(5, (12, id(1))), (6, (13, id(3)))] {
            let (outcomes, writes) = apply_announcing(
                &db,
                log_index,
                &stamped(Bundle::single(ack(n, &acked)), None),
            );
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(writes, vec![]);
            assert_eq!(consumer_position(&db, CONSUMER), Some((position(2, 0), 4)));
        }
    }

    /// Each consumer has its own row, and an ack and the event it acks may share a bundle.
    #[test]
    fn each_consumer_has_its_own_position() {
        let db = store_with_events_to_ack();
        let other = "0193b2f4-0000-4000-8000-0000000000ff";
        apply(
            &db,
            3,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        ack(10, &id(1)),
                        event(&id(4), "alpha", "d"),
                        ack_part(11, bundle::kinds::ACK, Some(other), &id(4)),
                    ],
                ),
                None,
            ),
        );
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(1, 0), 3)));
        assert_eq!(consumer_position(&db, other), Some((position(3, 1), 3)));
    }

    /// An ack placed before the event it acks, in the same bundle, finds no stored event when it
    /// applies, so both parts land and no position moves.
    #[test]
    fn an_ack_before_its_event_in_one_bundle_moves_nothing() {
        let db = store_with_events_to_ack();
        let result = apply(
            &db,
            3,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![ack(10, &id(4)), event(&id(4), "alpha", "d")],
                ),
                None,
            ),
        );
        assert_eq!(verdicts(&result), vec![Outcome::Applied, Outcome::Applied]);
        assert_eq!(consumer_position(&db, CONSUMER), None);
    }

    /// The row is keyed by the consumer's UUID in its hyphenated lowercase form, however the ack
    /// spelled it.
    #[test]
    fn a_consumer_is_keyed_by_its_canonical_uuid() {
        let db = store_with_events_to_ack();
        let shouted = CONSUMER.to_ascii_uppercase();
        apply(
            &db,
            3,
            &stamped(
                Bundle::single(ack_part(10, bundle::kinds::ACK, Some(&shouted), &id(1))),
                None,
            ),
        );
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(1, 0), 3)));
    }

    /// A nack is stored and moves nothing.
    #[test]
    fn a_nack_does_not_move_a_position() {
        let db = store_with_events_to_ack();
        apply(&db, 3, &stamped(Bundle::single(ack(10, &id(1))), None));
        let nack = ack_part(11, bundle::kinds::NACK, Some(CONSUMER), &id(3));
        let (outcomes, writes) = apply_announcing(&db, 4, &stamped(Bundle::single(nack), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(outcomes[0].stored);
        assert_eq!(writes, vec![]);
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(1, 0), 3)));
    }

    /// `apply()` does not re-run Gate 1, so an ack without `es-consumer`, or with one that is not
    /// a UUID, still lands, and moves no position.
    #[test]
    fn an_ack_without_a_usable_consumer_lands_and_moves_nothing() {
        let db = store_with_events_to_ack();
        let parts = vec![
            ack_part(10, bundle::kinds::ACK, None, &id(1)),
            ack_part(11, bundle::kinds::ACK, Some("not-a-uuid"), &id(3)),
        ];
        let (outcomes, writes) =
            apply_announcing(&db, 3, &stamped(Bundle::new(Headers::new(), parts), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        assert!(outcomes.iter().all(|o| o.stored), "{outcomes:?}");
        assert_eq!(writes, vec![]);
        assert!(!has_table(&db, topic::CONSUMERS_TABLE));
    }

    /// An ack of an event that is not in the event store, or with no `acks` link, changes
    /// nothing, and neither does a duplicate of an ack that already moved the position.
    #[test]
    fn an_ack_of_an_event_not_in_the_store_moves_nothing() {
        let db = store_with_events_to_ack();
        let mut unlinked = ack(11, &id(1));
        unlinked.headers.set(bundle::ES_LINKS, "{}");
        let (outcomes, writes) = apply_announcing(
            &db,
            3,
            &stamped(
                Bundle::new(Headers::new(), vec![ack(10, &id(99)), unlinked]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        assert_eq!(writes, vec![]);
        assert_eq!(consumer_position(&db, CONSUMER), None);

        apply(&db, 4, &stamped(Bundle::single(ack(12, &id(1))), None));
        let again = ack(12, &id(3));
        let outcomes = apply(&db, 5, &stamped(Bundle::single(again), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Duplicate]);
        assert_eq!(consumer_position(&db, CONSUMER), Some((position(1, 0), 4)));
    }

    /// An ack in an atomic bundle that rolls back moves nothing.
    #[test]
    fn a_rolled_back_ack_moves_nothing() {
        let db = store_with_events_to_ack();
        let (outcomes, writes) = apply_announcing(
            &db,
            3,
            &stamped(
                Bundle::new(Headers::new(), vec![ack(10, &id(1)), rejectable_part()]),
                None,
            ),
        );
        assert!(verdicts(&outcomes).iter().all(rejected), "{outcomes:?}");
        assert_eq!(writes, vec![]);
        assert_eq!(consumer_position(&db, CONSUMER), None);
    }

    /// Only acks write `es.consumers`: an event or a projection write on
    /// `es.consumers` that reaches the log is rejected.
    #[test]
    fn apply_refuses_writes_to_the_consumer_positions() {
        let db = store_with_events_to_ack();
        let plain = event(&id(10), topic::CONSUMERS_TYPE, "{}");
        let mut upsert = event(&id(11), topic::CONSUMERS_TYPE, r#"{"index":9,"part":0}"#);
        upsert
            .headers
            .set(bundle::ES_EVENT_KIND, topic::PROJECTION_ENTRY_UPSERTED);
        upsert.headers.push(bundle::ES_SOURCE_INDEX, "1");
        let mut delete = event(&id(12), topic::CONSUMERS_TYPE, "");
        delete
            .headers
            .set(bundle::ES_EVENT_KIND, topic::PROJECTION_ENTRY_DELETED);
        delete.headers.push(bundle::ES_SOURCE_INDEX, "1");
        delete.headers.push(bundle::ES_DELETED_BY, id(13));
        let outcomes = apply(
            &db,
            3,
            &stamped(non_atomic(vec![plain, upsert, delete]), None),
        );
        assert!(verdicts(&outcomes).iter().all(rejected), "{outcomes:?}");
        assert!(!has_table(&db, topic::CONSUMERS_TABLE));
        assert_eq!(stored(&db).len(), 3);
    }

    /// Two parts of one bundle sharing an `es-id`.
    ///
    /// Gate 1 checks that each `es-id` is a UUID but never that they differ, so this is the one
    /// input that reaches the dedup path from *within* a single entry. It also says which of the
    /// two dedup mechanisms does the work: the `contains` probe sees part 0's row because both
    /// run on the same connection inside one savepoint.
    #[test]
    fn two_parts_sharing_an_id_land_once() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(1), "alpha", "second"),
                ],
            ),
            None,
        );

        let result = apply(&db, 1, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Applied, Outcome::Duplicate]
        );
        let rows = stored(&db);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"first");
    }

    fn with_links(mut part: Part<'static>, links: &str) -> Part<'static> {
        part.headers.push(bundle::ES_LINKS, links.to_string());
        part
    }

    /// `part` with an `es-links` header holding the single entry `key` → `target`.
    fn with_link(part: Part<'static>, key: &str, target: &str) -> Part<'static> {
        with_links(part, &format!(r#"{{"{key}":"{target}"}}"#))
    }

    fn edge_count(db: &Handle) -> i64 {
        let mut count = 0;
        let conn = db.blocking_read().expect("read guard");
        let mut stmt = conn
            .prepare(Sql::new("SELECT COUNT(*) FROM es_link_edges").expect("checked"))
            .expect("count edges");
        stmt.run_with_row_callback(|row| {
            count = row.get::<i64>(0)?;
            Ok(())
        })
        .expect("step count");
        count
    }

    /// `(link_key, source body)` for each event linking to `target`.
    fn linked_from(db: &Handle, target: &str, key: Option<&str>) -> Vec<(String, String)> {
        event_store::links_to(&db.blocking_read().expect("read guard"), target, key)
            .expect("links_to")
            .into_iter()
            .map(|(key, event)| (key, String::from_utf8(event.body).expect("utf8 body")))
            .collect()
    }

    fn evict_below(db: &Handle, log_index: u64, cutoff: i64) {
        let mut chunk = ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            ttl::EVENTS_TTL_CHUNK,
            &ttl::TtlChunkBody::events(10),
        );
        stamp_ingested(&mut chunk, cutoff.to_string());
        let result = apply(db, log_index, &bundle::encode(&chunk));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
    }

    #[test]
    fn links_become_edges_that_links_to_finds_with_or_without_a_key() {
        let db = store();
        let target = id(1);
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&target, "alpha", "target")), None),
        );
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_links(
                        event(&id(2), "alpha", "both keys"),
                        &format!(r#"{{"physical":"{target}","actor":"{target}"}}"#),
                    ),
                    with_link(event(&id(3), "beta", "physical only"), "physical", &target),
                ],
            ),
            None,
        );

        assert_eq!(
            verdicts(&apply(&db, 2, &message)),
            vec![Outcome::Applied, Outcome::Applied]
        );

        let pair = |key: &str, body: &str| (key.to_string(), body.to_string());
        assert_eq!(
            linked_from(&db, &target, None),
            vec![
                pair("actor", "both keys"),
                pair("physical", "both keys"),
                pair("physical", "physical only"),
            ]
        );
        assert_eq!(
            linked_from(&db, &target, Some("physical")),
            vec![
                pair("physical", "both keys"),
                pair("physical", "physical only")
            ]
        );
        assert_eq!(linked_from(&db, &target, Some("acks")), vec![]);
        assert_eq!(linked_from(&db, &id(2), None), vec![]);
    }

    #[test]
    fn a_link_to_a_missing_target_is_skipped_and_the_event_still_lands() {
        let db = store();
        let part = with_link(event(&id(1), "alpha", "orphan"), "physical", &id(9));

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(stored(&db).len(), 1);
        assert_eq!(edge_count(&db), 0);
    }

    /// Parts apply in order, so a link to a later part of the same bundle finds no row and is
    /// skipped, while a link to an earlier part is recorded.
    #[test]
    fn a_link_within_a_bundle_is_recorded_only_toward_an_earlier_part() {
        let db = store();

        apply(&db, 1, &forward_and_backward_links());

        assert_eq!(stored(&db).len(), 2);
        assert_eq!(linked_from(&db, &id(2), None), vec![]);
        assert_eq!(
            linked_from(&db, &id(1), None),
            vec![("previous".to_string(), "second".to_string())]
        );
    }

    /// Two parts that link to each other: the first forward to the second, the second back.
    fn forward_and_backward_links() -> Vec<u8> {
        stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_link(event(&id(1), "alpha", "first"), "next", &id(2)),
                    with_link(event(&id(2), "alpha", "second"), "previous", &id(1)),
                ],
            ),
            None,
        )
    }

    /// A checkpoint install restores events in position order whatever order they were staged
    /// in, so it records the same edges `apply()` did: the backward link, not the forward one.
    #[test]
    fn replacing_from_staging_rebuilds_edges_in_position_order_whatever_the_staging_order() {
        let db = store();
        apply(&db, 1, &forward_and_backward_links());
        let mut events = stored(&db);
        events.reverse();

        let tx = db.blocking_begin().expect("begin");
        let bundle = event_store::read_bundle(&tx, 1)
            .expect("read")
            .expect("a bundle");
        event_store::insert_bundle(&tx, event_store::STAGING_BUNDLES_TABLE, bundle)
            .expect("stage bundle");
        for event in events {
            event_store::stage(&tx, event.into()).expect("stage");
        }
        event_store::replace_all_from_staging(&tx).expect("replace");
        tx.commit().expect("commit");

        assert_eq!(stored(&db).len(), 2);
        assert_eq!(
            event_store::count(
                &db.blocking_read().expect("read"),
                event_store::STAGING_TABLE
            )
            .expect("count"),
            0
        );
        assert_eq!(linked_from(&db, &id(2), None), vec![]);
        assert_eq!(
            linked_from(&db, &id(1), None),
            vec![("previous".to_string(), "second".to_string())]
        );
    }

    #[test]
    fn a_self_link_is_recorded() {
        let db = store();
        let part = with_link(event(&id(1), "alpha", "me"), "self", &id(1));

        apply(&db, 1, &stamped(Bundle::single(part), None));

        assert_eq!(
            linked_from(&db, &id(1), None),
            vec![("self".to_string(), "me".to_string())]
        );
    }

    #[test]
    fn a_duplicate_event_adds_no_edges() {
        let db = store();
        let targets = Bundle::new(
            Headers::new(),
            vec![event(&id(1), "alpha", "a"), event(&id(2), "alpha", "b")],
        );
        apply(&db, 1, &stamped(targets, None));
        let source = |key: &str, target: &str| {
            Bundle::single(with_link(event(&id(3), "alpha", "source"), key, target))
        };
        apply(&db, 2, &stamped(source("physical", &id(1)), None));

        // Same id, different links: the duplicate is dropped, and so are its links.
        let result = apply(&db, 3, &stamped(source("actor", &id(2)), None));

        assert_eq!(verdicts(&result), vec![Outcome::Duplicate]);
        assert_eq!(edge_count(&db), 1);
        assert_eq!(linked_from(&db, &id(2), None), vec![]);
    }

    #[test]
    fn evicting_the_target_cascades_its_edges_away() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_ttl(event(&id(1), "alpha", "target"), 1_000),
                    with_link(event(&id(2), "alpha", "source"), "physical", &id(1)),
                ],
            ),
            None,
        );
        apply(&db, 1, &message);
        assert_eq!(edge_count(&db), 1);

        evict_below(&db, 2, INGESTED_AT + 1_500);

        let rows = stored(&db);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"source");
        assert_eq!(edge_count(&db), 0);
    }

    #[test]
    fn evicting_the_source_cascades_its_edges_away() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "target"),
                    with_ttl(
                        with_link(event(&id(2), "alpha", "source"), "physical", &id(1)),
                        1_000,
                    ),
                ],
            ),
            None,
        );
        apply(&db, 1, &message);
        assert_eq!(edge_count(&db), 1);

        evict_below(&db, 2, INGESTED_AT + 1_500);

        let rows = stored(&db);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"target");
        assert_eq!(edge_count(&db), 0);
    }

    /// The probe distinguishes "nothing expired" from "no such table".
    ///
    /// Collapsing the two is what would make a misconfigured projection type look exactly like
    /// an idle one — the sweep stops, the pass reports success, and that table is never evicted.
    #[test]
    fn the_probe_tells_a_missing_table_from_a_quiet_one() {
        let db = store();

        assert_eq!(
            probe(&db, "widget_projections", i64::MAX),
            event_store::Probe::NoSuchTable
        );
        assert_eq!(
            probe(&db, "not an identifier", i64::MAX),
            event_store::Probe::NoSuchTable
        );
        assert_eq!(
            probe(&db, event_store::EVENTS_TABLE, i64::MAX),
            event_store::Probe::Quiet
        );
    }

    fn evict_request_part(request: &str, root: &str, key: &str) -> Part<'static> {
        evict::request_bundle(request, &evict::EvictRequestBody::new(root, key))
            .parts
            .remove(0)
    }

    fn evict_request(request: &str, root: &str, key: &str) -> Vec<u8> {
        stamped(Bundle::single(evict_request_part(request, root, key)), None)
    }

    fn evict_chunk(
        db: &Handle,
        log_index: u64,
        request: &str,
        root: &str,
        key: &str,
        max_events: u64,
    ) -> Vec<Outcome> {
        let body = evict::EvictChunkBody {
            request: request.to_string(),
            start_of_chain: root.to_string(),
            events_caused_via_link: key.to_string(),
            max_events,
        };
        verdicts(&apply(
            db,
            log_index,
            &stamped(evict::chunk_bundle(&body), None),
        ))
    }

    fn purges(db: &Handle) -> Vec<OngoingPurge> {
        event_store::read_purges(&db.blocking_read().expect("read guard")).expect("read purges")
    }

    /// Bodies of the stored events outside `es.evict`, in position order.
    fn surviving(db: &Handle) -> Vec<String> {
        stored(db)
            .into_iter()
            .filter(|e| e.topic != evict::EVICT_TOPIC)
            .map(|e| String::from_utf8(e.body).expect("utf8"))
            .collect()
    }

    /// `(event_kind, (log_index, part), tally)` for each stored `es.evict` event other than the
    /// request itself.
    fn tallies(db: &Handle) -> Vec<(String, (u64, u32), evict::EvictTallyBody)> {
        stored(db)
            .into_iter()
            .filter(|e| {
                e.topic == evict::EVICT_TOPIC && e.event_kind != evict::EVENTS_EVICT_IMMEDIATELY
            })
            .map(|e| {
                (
                    e.event_kind,
                    (e.log_index, e.part),
                    evict::EvictTallyBody::decode(&e.body).expect("a tally body"),
                )
            })
            .collect()
    }

    /// The chain under `physical` from R is R, A, B, C, D. The distractors: Z, which the root
    /// links *to*; X, which links into the chain under `logical` only; and U, U1, an unrelated
    /// `physical` chain.
    fn chain_fixture(db: &Handle) {
        let r = id(2);
        let a = id(3);
        let c = id(5);
        let u = id(8);
        apply(
            db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "Z")), None),
        );
        apply(
            db,
            2,
            &stamped(
                Bundle::single(with_link(event(&r, "alpha", "R"), "physical", &id(1))),
                None,
            ),
        );
        apply(
            db,
            3,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        with_link(event(&a, "alpha", "A"), "physical", &r),
                        with_link(event(&id(4), "beta", "B"), "physical", &r),
                    ],
                ),
                None,
            ),
        );
        apply(
            db,
            4,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        with_link(event(&c, "alpha", "C"), "physical", &a),
                        with_link(event(&id(6), "alpha", "X"), "logical", &a),
                    ],
                ),
                None,
            ),
        );
        apply(
            db,
            5,
            &stamped(
                Bundle::single(with_link(event(&id(7), "alpha", "D"), "physical", &c)),
                None,
            ),
        );
        apply(
            db,
            6,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        event(&u, "alpha", "U"),
                        with_link(event(&id(9), "alpha", "U1"), "physical", &u),
                    ],
                ),
                None,
            ),
        );
    }

    #[test]
    fn a_chain_purge_deletes_newest_first_and_the_root_last() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        let root = id(2);

        assert_eq!(
            verdicts(&apply(&db, 7, &evict_request(&request, &root, "physical"))),
            vec![Outcome::Applied]
        );
        // The request is stored, and its purge recorded at the request's own position.
        assert_eq!(
            purges(&db),
            vec![OngoingPurge {
                log_index: 7,
                part: 0,
                request_id: request.clone(),
                start_of_chain: root.clone(),
                link_key: "physical".to_string(),
            }]
        );
        assert!(stored(&db).iter().any(|e| e.id == request));

        // Newest first by (log_index, part): D at 5, C at 4, then B and A, which share index 3
        // and are told apart by part. The root goes last.
        let all = ["Z", "R", "A", "B", "C", "X", "D", "U", "U1"];
        let without = |gone: &[&str]| -> Vec<String> {
            all.iter()
                .filter(|b| !gone.contains(b))
                .map(|b| b.to_string())
                .collect()
        };
        assert_eq!(
            evict_chunk(&db, 8, &request, &root, "physical", 2),
            vec![Outcome::Applied]
        );
        assert_eq!(surviving(&db), without(&["D", "C"]));
        assert_eq!(purges(&db).len(), 1, "three members remain");

        assert_eq!(
            evict_chunk(&db, 9, &request, &root, "physical", 2),
            vec![Outcome::Applied]
        );
        assert_eq!(surviving(&db), without(&["D", "C", "B", "A"]));
        assert_eq!(purges(&db).len(), 1, "the root remains");

        assert_eq!(
            evict_chunk(&db, 10, &request, &root, "physical", 2),
            vec![Outcome::Applied]
        );
        // Z (linked *to* by the root), X (linked in under `logical` only) and the unrelated chain
        // all survive.
        assert_eq!(surviving(&db), vec!["Z", "X", "U", "U1"]);
        assert_eq!(
            purges(&db),
            vec![],
            "the chunk that empties the chain ends the purge"
        );
        // Only edges with both ends stored remain: U1 -> U, and the four tallies -> the request.
        assert_eq!(edge_count(&db), 5);
        assert_eq!(
            linked_from(&db, &id(8), None),
            vec![("physical".to_string(), "U1".to_string())]
        );
    }

    #[test]
    fn a_chain_purge_records_progress_and_a_completed_total() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        let root = id(2);
        apply(&db, 7, &evict_request(&request, &root, "physical"));

        for log_index in 8..=10 {
            evict_chunk(&db, log_index, &request, &root, "physical", 2);
        }

        // Each tally sits after the chunk bundle's one part, at part 1 for progress and 2 for
        // completion, and links to the request under `logical`.
        assert_eq!(
            tallies(&db),
            vec![
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (8, 1),
                    evict::EvictTallyBody::new(&request, 2)
                ),
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (9, 1),
                    evict::EvictTallyBody::new(&request, 2)
                ),
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (10, 1),
                    evict::EvictTallyBody::new(&request, 1)
                ),
                (
                    evict::EVENTS_EVICT_COMPLETED.to_string(),
                    (10, 2),
                    evict::EvictTallyBody::new(&request, 5)
                ),
            ]
        );
        let linked = linked_from(&db, &request, Some(evict::TALLY_LINK));
        assert_eq!(linked.len(), 4);

        // Ids, retention and ingestion come only from the chunk entry.
        for event in stored(&db).iter().filter(|e| e.log_index >= 8) {
            assert_eq!(event.id, evict::synthesized_id(event.log_index, event.part));
            assert_eq!(event.ingested_at, INGESTED_AT);
            assert_eq!(event.delete_after, None);
        }
    }

    fn compact_through(db: &Handle) -> Option<u64> {
        let conn = db.blocking_read().expect("read guard");
        state_machine::read_residue(&conn)
            .expect("read residue")
            .compact_through
    }

    /// `apply()` reads bodies only from the entry that it is applying. The bundles of the chain
    /// are marked archived, in files that do not exist, so an `apply()` that resolved one of
    /// their bodies would fail. Dedup, links, and a whole chain purge, with its completion total,
    /// all apply. The purge of the archived bytes is recorded for the sweep, with no file read.
    #[test]
    fn apply_never_reads_an_archived_body() {
        let db = store();
        chain_fixture(&db);
        let tx = db.blocking_begin().expect("begin");
        for log_index in 1..=6 {
            archive::mark_archived_for_test(&tx, log_index, "missing.bundles").expect("mark");
        }
        tx.commit().expect("commit");

        // Dedup against an archived event, and a new event that links to one.
        let again = apply(
            &db,
            7,
            &stamped(Bundle::single(event(&id(1), "alpha", "Z again")), None),
        );
        assert_eq!(verdicts(&again), vec![Outcome::Duplicate]);
        let linked = apply(
            &db,
            8,
            &stamped(
                Bundle::single(with_link(event(&id(20), "alpha", "L"), "logical", &id(7))),
                None,
            ),
        );
        assert_eq!(verdicts(&linked), vec![Outcome::Applied]);

        let request = id(50);
        let root = id(2);
        apply(&db, 9, &evict_request(&request, &root, "physical"));
        // A client event that links to the request under the tally key is not a progress event,
        // and its archived body must stay unread when the purge completes.
        apply(
            &db,
            10,
            &stamped(
                Bundle::single(with_link(
                    event(&id(21), "alpha", "tally lookalike"),
                    evict::TALLY_LINK,
                    &request,
                )),
                None,
            ),
        );
        let tx = db.blocking_begin().expect("begin");
        archive::mark_archived_for_test(&tx, 10, "missing.bundles").expect("mark");
        tx.commit().expect("commit");
        for log_index in 11..=13 {
            evict_chunk(&db, log_index, &request, &root, "physical", 2);
        }

        assert!(purges(&db).is_empty());
        let conn = db.blocking_read().expect("read guard");
        // Read only the `es.evict` topic: `tallies()` reads every stored event, and the archived
        // lookalike in `alpha` has no file to resolve.
        let completed: Vec<_> = event_store::read_after(&conn, Some(evict::EVICT_TOPIC), None, 100)
            .expect("read the evict topic")
            .into_iter()
            .filter(|e| e.event_kind == evict::EVENTS_EVICT_COMPLETED)
            .map(|e| evict::EvictTallyBody::decode(&e.body).expect("a tally body"))
            .collect();
        assert_eq!(completed, vec![evict::EvictTallyBody::new(&request, 5)]);
        assert_eq!(
            event_store::count(&conn, event_store::PENDING_SCRUB_TABLE).expect("count"),
            5
        );
        // A read for a client does resolve the body, and with no file it is an error.
        assert!(event_store::read_all(&conn).is_err());
    }

    /// The entry that completes a purge is the one every node compacts its log through: every
    /// entry that carried an event of the chain comes before it. A chunk that only makes progress
    /// records nothing, and a later completion raises the target but nothing lowers it.
    #[test]
    fn a_completed_purge_records_its_entry_as_the_compaction_target() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        let root = id(2);
        apply(&db, 7, &evict_request(&request, &root, "physical"));

        evict_chunk(&db, 8, &request, &root, "physical", 2);
        assert_eq!(compact_through(&db), None, "the purge is still ongoing");
        evict_chunk(&db, 9, &request, &root, "physical", 10);
        assert_eq!(compact_through(&db), Some(9));

        let second = id(51);
        apply(&db, 10, &evict_request(&second, &id(99), "physical"));
        evict_chunk(&db, 11, &second, &id(99), "physical", 10);
        assert_eq!(compact_through(&db), Some(11));

        let tx = db.blocking_begin().expect("begin");
        state_machine::raise_compact_through(&tx, 5).expect("raise");
        tx.commit().expect("commit");
        assert_eq!(compact_through(&db), Some(11), "the target never goes down");
    }

    /// `es_evict_purges` has no foreign key to `es_events` on purpose: the request's own retention
    /// can run out mid-purge, and the purge must still finish. The completion's total then counts
    /// none of the progress, because the cascade took every progress edge with the request
    /// (`docs/adr/0008-chain-purge.md`, Consequences).
    #[test]
    fn a_purge_outlives_its_request() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        let root = id(2);
        apply(
            &db,
            7,
            &stamped(
                Bundle::single(with_ttl(
                    evict_request_part(&request, &root, "physical"),
                    1_000,
                )),
                None,
            ),
        );
        evict_chunk(&db, 8, &request, &root, "physical", 2);

        let mut ttl_chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        stamp_ingested(&mut ttl_chunk, (INGESTED_AT + 1_500).to_string());
        apply(&db, 9, &bundle::encode(&ttl_chunk));
        assert!(
            !stored(&db).iter().any(|e| e.id == request),
            "the request has expired"
        );
        assert_eq!(purges(&db).len(), 1, "its purge has not");

        evict_chunk(&db, 10, &request, &root, "physical", 2);
        evict_chunk(&db, 11, &request, &root, "physical", 2);

        assert_eq!(surviving(&db), vec!["Z", "X", "U", "U1"]);
        assert_eq!(purges(&db), vec![]);
        assert_eq!(
            tallies(&db).last(),
            Some(&(
                evict::EVENTS_EVICT_COMPLETED.to_string(),
                (11, 2),
                evict::EvictTallyBody::new(&request, 0)
            )),
            "with the request gone, no progress edge is left to count"
        );
    }

    #[test]
    fn a_tally_takes_the_governing_ttl_of_its_chunk_entry() {
        let db = store();
        let request = id(50);
        apply(&db, 1, &evict_request(&request, &id(1), "physical"));
        let body = evict::EvictChunkBody {
            request: request.clone(),
            start_of_chain: id(1),
            events_caused_via_link: "physical".to_string(),
            max_events: 10,
        };
        apply(&db, 2, &stamped(evict::chunk_bundle(&body), Some(60_000)));

        let completed = stored(&db)
            .into_iter()
            .find(|e| e.event_kind == evict::EVENTS_EVICT_COMPLETED)
            .expect("a completion");
        assert_eq!(completed.delete_after, Some(INGESTED_AT + 60_000));
    }

    #[test]
    fn a_purge_whose_root_is_missing_completes_with_zero() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "bystander")), None),
        );
        let request = id(50);
        let missing = id(99);

        // Accepted: every request gets the same lifecycle.
        assert_eq!(
            verdicts(&apply(
                &db,
                2,
                &evict_request(&request, &missing, "physical")
            )),
            vec![Outcome::Applied]
        );
        assert_eq!(purges(&db).len(), 1);

        assert_eq!(
            evict_chunk(&db, 3, &request, &missing, "physical", 10),
            vec![Outcome::Applied]
        );

        assert_eq!(
            tallies(&db),
            vec![(
                evict::EVENTS_EVICT_COMPLETED.to_string(),
                (3, 2),
                evict::EvictTallyBody::new(&request, 0)
            )],
            "no progress event, and a completion of zero"
        );
        assert_eq!(purges(&db), vec![]);
        assert_eq!(surviving(&db), vec!["bystander"]);
    }

    #[test]
    fn a_self_link_in_the_chain_terminates_the_walk() {
        let db = store();
        let root = id(1);
        apply(
            &db,
            1,
            &stamped(
                Bundle::single(with_link(event(&root, "alpha", "R"), "physical", &root)),
                None,
            ),
        );
        apply(
            &db,
            2,
            &stamped(
                Bundle::single(with_link(event(&id(2), "alpha", "A"), "physical", &root)),
                None,
            ),
        );
        let request = id(50);
        apply(&db, 3, &evict_request(&request, &root, "physical"));

        evict_chunk(&db, 4, &request, &root, "physical", 10);

        assert_eq!(surviving(&db), Vec::<String>::new());
        assert_eq!(
            tallies(&db),
            vec![
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (4, 1),
                    evict::EvictTallyBody::new(&request, 2)
                ),
                (
                    evict::EVENTS_EVICT_COMPLETED.to_string(),
                    (4, 2),
                    evict::EvictTallyBody::new(&request, 2)
                ),
            ]
        );
    }

    /// A duplicate proposal after a leader change: the chain is already empty and the row gone.
    #[test]
    fn a_chunk_for_a_finished_purge_is_a_harmless_no_op() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        let root = id(2);
        apply(&db, 7, &evict_request(&request, &root, "physical"));
        evict_chunk(&db, 8, &request, &root, "physical", 100);
        assert_eq!(purges(&db), vec![]);
        let before = stored(&db);

        assert_eq!(
            evict_chunk(&db, 9, &request, &root, "physical", 100),
            vec![Outcome::Applied]
        );

        assert_eq!(stored(&db), before, "no deletion and no second completion");
    }

    #[test]
    fn a_chunk_naming_a_different_chain_than_its_purge_is_rejected() {
        let db = store();
        chain_fixture(&db);
        let request = id(50);
        apply(&db, 7, &evict_request(&request, &id(2), "physical"));
        let before = stored(&db);

        // Same request, different root: it would delete U and U1.
        let Outcome::Rejected(reason) = &evict_chunk(&db, 8, &request, &id(8), "physical", 10)[0]
        else {
            panic!("expected a rejection");
        };
        assert!(reason.contains(&request), "{reason}");
        assert_eq!(stored(&db), before);
        assert_eq!(purges(&db).len(), 1);
    }

    #[test]
    fn a_chunk_is_not_stored() {
        let db = store();
        let request = id(50);
        let evicted = apply(&db, 1, &evict_request(&request, &id(9), "physical"));
        assert_eq!(verdicts(&evicted), vec![Outcome::Applied]);
        assert!(evicted[0].stored, "{evicted:?}");

        let body = evict::EvictChunkBody {
            request: request.to_string(),
            start_of_chain: id(9),
            events_caused_via_link: "physical".to_string(),
            max_events: 10,
        };
        let result = apply(&db, 2, &stamped(evict::chunk_bundle(&body), None));

        assert!(stored(&db)
            .iter()
            .all(|e| e.event_kind != evict::EVENTS_EVICT_CHUNK));
        assert!(
            result
                .iter()
                .all(|o| o.outcome == Outcome::Applied && !o.stored),
            "{result:?}"
        );
    }

    #[test]
    fn a_request_carrying_links_is_rejected_and_records_no_purge() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "root")), None),
        );
        let part = with_link(
            evict_request_part(&id(50), &id(1), "physical"),
            "physical",
            &id(1),
        );

        let result = apply(&db, 2, &stamped(Bundle::single(part), None));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_LINKS), "{reason}");
        assert_eq!(stored(&db).len(), 1);
        assert_eq!(purges(&db), vec![]);
    }

    #[test]
    fn a_request_with_a_malformed_body_is_rejected() {
        let db = store();
        let mut part = evict_request_part(&id(50), &id(1), "physical");
        part.body = br#"{"start_of_chain":"only half"}"#.to_vec().into();

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains("malformed"), "{reason}");
        assert!(stored(&db).is_empty());
        assert_eq!(purges(&db), vec![]);
    }

    #[test]
    fn a_request_naming_itself_as_its_root_is_rejected() {
        let db = store();

        let result = apply(&db, 1, &evict_request(&id(50), &id(50), "physical"));

        assert!(matches!(result[0].outcome, Outcome::Rejected(_)));
        assert!(stored(&db).is_empty());
        assert_eq!(purges(&db), vec![]);
    }

    #[test]
    fn a_duplicate_request_records_no_second_purge() {
        let db = store();
        apply(&db, 1, &evict_request(&id(50), &id(1), "physical"));

        let result = apply(&db, 2, &evict_request(&id(50), &id(1), "physical"));

        assert_eq!(verdicts(&result), vec![Outcome::Duplicate]);
        assert_eq!(purges(&db).len(), 1);
    }

    fn configured(id: &str, key: &str, value: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, crate::types::GroupId::nil().to_string());
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(
            headers,
            group_config::GroupConfiguredBody::new(key, value).encode(),
        )
    }

    /// The keys that `group.configured` events set: every key but the bootstrap fact.
    fn config(db: &Handle) -> Vec<(String, String)> {
        event_store::read_config(&db.blocking_read().expect("read guard"))
            .expect("read config")
            .into_iter()
            .filter(|(key, _)| key != group_config::BOOTSTRAPPED_KEY)
            .collect()
    }

    /// The bootstrap fact: the log index of the group's first application entry.
    fn bootstrapped(db: &Handle) -> Option<String> {
        event_store::config_value(
            &db.blocking_read().expect("read guard"),
            group_config::BOOTSTRAPPED_KEY,
        )
        .expect("read config")
    }

    #[test]
    fn group_configured_is_stored_and_sets_its_key_and_a_later_one_replaces_it() {
        let db = store();

        let first = apply(
            &db,
            1,
            &stamped(Bundle::single(configured(&id(1), "name", "orders")), None),
        );
        apply(
            &db,
            2,
            &stamped(Bundle::single(configured(&id(2), "name", "billing")), None),
        );

        assert_eq!(verdicts(&first), vec![Outcome::Applied]);
        assert!(first[0].stored, "{first:?}");
        assert_eq!(config(&db), vec![("name".into(), "billing".into())]);
        assert_eq!(
            stored(&db)
                .iter()
                .map(|e| e.event_kind.as_str())
                .collect::<Vec<_>>(),
            vec![group_config::GROUP_CONFIGURED; 2]
        );
    }

    #[test]
    fn a_malformed_group_configured_body_is_rejected_and_sets_nothing() {
        let db = store();
        let mut part = configured(&id(1), "name", "orders");
        part.body = br#"{"key":"name","value":7}"#.to_vec().into();

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        assert!(matches!(verdicts(&result)[..], [Outcome::Rejected(_)]));
        assert_eq!(config(&db), vec![]);
        assert_eq!(stored(&db), vec![]);
    }

    /// Configuration is set only from the group-topic, so an ordinary write on some other topic
    /// cannot change, say, the group's retention ceiling.
    #[test]
    fn group_configured_on_another_topic_is_rejected_and_sets_nothing() {
        let db = store();
        let mut part = configured(&id(1), group_config::GOVERNING_TTL_KEY, "PT1M");
        part.headers.set(bundle::ES_TOPIC, "orders");

        let result = apply(&db, 1, &stamped(Bundle::single(part), None));

        assert!(matches!(verdicts(&result)[..], [Outcome::Rejected(_)]));
        assert_eq!(config(&db), vec![]);
        assert_eq!(stored(&db), vec![]);
    }

    /// A ceiling that is not an ISO 8601 duration would otherwise be read as unlimited, so events
    /// would never expire.
    #[test]
    fn a_governing_ttl_that_is_not_a_duration_is_rejected_and_sets_nothing() {
        let db = store();

        let result = apply(
            &db,
            1,
            &stamped(
                Bundle::single(configured(
                    &id(1),
                    group_config::GOVERNING_TTL_KEY,
                    "an hour",
                )),
                None,
            ),
        );

        assert!(matches!(verdicts(&result)[..], [Outcome::Rejected(_)]));
        assert_eq!(config(&db), vec![]);
        assert_eq!(stored(&db), vec![]);
    }

    #[test]
    fn a_duplicate_group_configured_does_not_set_its_key_again() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(Bundle::single(configured(&id(1), "name", "orders")), None),
        );

        let result = apply(
            &db,
            2,
            &stamped(Bundle::single(configured(&id(1), "name", "billing")), None),
        );

        assert_eq!(verdicts(&result), vec![Outcome::Duplicate]);
        assert_eq!(config(&db), vec![("name".into(), "orders".into())]);
    }

    #[test]
    fn an_atomic_rollback_takes_the_config_value_with_it() {
        let db = store();

        apply(
            &db,
            1,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![configured(&id(1), "name", "orders"), rejectable_part()],
                ),
                None,
            ),
        );

        assert_eq!(config(&db), vec![]);
    }

    #[test]
    fn an_atomic_rollback_takes_the_purge_row_with_the_request() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    evict_request_part(&id(50), &id(1), "physical"),
                    rejectable_part(),
                ],
            ),
            None,
        );

        apply(&db, 1, &message);

        assert!(stored(&db).is_empty());
        assert_eq!(purges(&db), vec![]);
    }

    #[test]
    fn tally_positions_follow_the_bundles_own_parts() {
        assert_eq!(tally_parts(1, 0), Some((1, 2)));
        // A chunk at part 1 of a three-part bundle: after parts 0..=2 and after part 0's slots.
        assert_eq!(tally_parts(3, 1), Some((5, 6)));
        assert_eq!(tally_parts(u32::MAX as usize, 1), None);
        // The progress slot fits but the completion slot does not.
        assert_eq!(tally_parts(u32::MAX as usize, 0), None);
    }

    /// The schema really does create its indexes.
    ///
    /// None is needed for correctness, which is why deleting the `CREATE INDEX` lines leaves
    /// every other test green: the eviction chunk is ordered by its query so that it does not
    /// depend on a plan, and without `es_link_edges_source_id` the source-side cascade
    /// scans `es_link_edges` instead of failing. But `event_store::init_statements`'s doc and
    /// `claim_bounded_eviction_chunk.rs` both assert `(delete_after, id)` is "the shape
    /// production actually has", and `init_statements`'s doc names `es_link_edges_source_id` as
    /// serving that cascade; those cross-references should be true rather than aspirational.
    #[test]
    fn the_schema_creates_its_indexes() {
        let db = store();
        let mut names = Vec::new();
        let conn = db.blocking_read().expect("read guard");
        let mut stmt = conn
            .prepare(
                Sql::new("SELECT name FROM sqlite_master WHERE type = 'index'").expect("checked"),
            )
            .expect("query indexes");
        stmt.run_with_row_callback(|row| {
            names.push(row.get::<String>(0)?);
            Ok(())
        })
        .expect("step indexes");

        assert!(
            names.iter().any(|n| n == "es_events_topic_log_index"),
            "missing the subscribe index; found {names:?}"
        );
        assert!(
            names.iter().any(|n| n == "es_events_delete_after_id"),
            "missing the eviction index, the shape the conformance test measures against; \
             found {names:?}"
        );
        assert!(
            names.iter().any(|n| n == "es_link_edges_source_id"),
            "missing the index for es_link_edges' source-side cascade; found {names:?}"
        );
    }

    // --- the topic registry ---

    fn group_topic() -> String {
        GroupId::nil().to_string()
    }

    /// The group's `group.created`: its `es-id` is the group id, `id(0)`.
    fn group_created() -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, group_config::GROUP_CREATED);
        headers.push(bundle::ES_ID, group_topic());
        headers.push(bundle::ES_TOPIC, group_topic());
        headers.push(bundle::ES_TTL, "null");
        Part::new(headers, b"{}".to_vec())
    }

    fn control(n: u8, kind: &'static str, body: serde_json::Value) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_ID, id(n));
        headers.push(bundle::ES_TOPIC, group_topic());
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(headers, body.to_string().into_bytes())
    }

    /// A `topic.created` with `ttl` as its TTL, whose tombstones are in effect never evicted.
    fn created(n: u8, name: &str, as_projection: bool, ttl: Option<i64>) -> Part<'static> {
        control(
            n,
            topic::TOPIC_CREATED,
            serde_json::json!({
                "name": name,
                "asProjection": as_projection,
                "ttl": ttl_json(ttl),
                "tombstoneTtl": ttl_json(None),
            }),
        )
    }

    fn changed(n: u8, name: &str, ttl: Option<i64>) -> Part<'static> {
        control(
            n,
            topic::TOPIC_CHANGED,
            serde_json::json!({ "name": name, "ttl": ttl_json(ttl) }),
        )
    }

    /// The parts of a bootstrap bundle that declares the registry.
    fn bootstrap() -> Vec<Part<'static>> {
        vec![
            group_created(),
            created(200, topic::REGISTRY_TYPE, true, None),
        ]
    }

    /// A store whose registry was declared at log index 1.
    fn store_with_registry() -> Handle {
        let db = store();
        let outcomes = apply(
            &db,
            1,
            &stamped(Bundle::new(Headers::new(), bootstrap()), None),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        db
    }

    fn registry_row(db: &Handle, name: &str) -> Option<RegistryRow> {
        registry::read(&db.blocking_read().expect("read guard"), name).expect("read registry")
    }

    fn registry_source_index(db: &Handle, name: &str) -> Option<u64> {
        projection::read_row(
            &db.blocking_read().expect("read guard"),
            &ProjectionType::registry(),
            name,
        )
        .expect("read registry")
        .map(|row| row.source_index)
    }

    fn has_table(db: &Handle, table: &str) -> bool {
        event_store::table_exists(&db.blocking_read().expect("read guard"), table)
            .expect("table_exists")
    }

    fn rejected(outcome: &Outcome) -> bool {
        matches!(outcome, Outcome::Rejected(_))
    }

    /// Removes every stored event, as a TTL would once it ran out.
    fn evict_everything(db: &Handle) {
        let tx = db.blocking_begin().expect("begin");
        tx.execute(Sql::new("DELETE FROM es_events").expect("checked"))
            .expect("delete");
        tx.commit().expect("commit");
    }

    /// The first application entry may declare the registry, with or without `group.created`,
    /// and it records the bootstrap fact with its own log index.
    #[test]
    fn a_declaration_in_the_first_entry_is_applied() {
        for parts in [
            bootstrap(),
            vec![created(1, topic::REGISTRY_TYPE, true, None)],
        ] {
            let db = store();
            assert_eq!(bootstrapped(&db), None);
            let outcomes = apply(&db, 3, &stamped(non_atomic(parts), None));
            assert!(
                outcomes.iter().all(|o| o.outcome == Outcome::Applied),
                "{outcomes:?}"
            );
            assert!(has_table(&db, topic::REGISTRY_TABLE));
            assert_eq!(bootstrapped(&db), Some("3".to_string()));
        }
    }

    /// A later entry cannot declare the registry, even when it carries a `group.created` that is
    /// Applied: the group was bootstrapped without one, or its bootstrap `group.created` was
    /// evicted.
    #[test]
    fn a_declaration_in_the_second_entry_is_rejected_even_after_a_fresh_group_created() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(non_atomic(vec![event(&id(1), "orders", "first")]), None),
        );
        let outcomes = apply(&db, 2, &stamped(non_atomic(bootstrap()), None));
        assert_eq!(
            verdicts(&outcomes),
            vec![
                Outcome::Applied,
                Outcome::Rejected(topic::registry_after_first_entry())
            ]
        );
        assert!(!has_table(&db, topic::REGISTRY_TABLE));
        assert_eq!(bootstrapped(&db), Some("1".to_string()));

        // The same after the first group.created is evicted, so that a resubmitted one lands.
        let db = store();
        let first = apply(&db, 1, &stamped(non_atomic(vec![group_created()]), None));
        assert_eq!(verdicts(&first), vec![Outcome::Applied]);
        evict_everything(&db);
        let outcomes = apply(&db, 2, &stamped(non_atomic(bootstrap()), None));
        assert_eq!(outcomes[0].outcome, Outcome::Applied);
        assert!(rejected(&outcomes[1].outcome), "{outcomes:?}");
        assert!(!has_table(&db, topic::REGISTRY_TABLE));
    }

    /// The fact is written at the end of the first entry whatever became of its parts: a first
    /// entry whose every part is rejected, or that does not decode, still closes the declaration.
    #[test]
    fn a_first_entry_without_the_registry_closes_the_declaration() {
        let mut rolled_back = bootstrap();
        rolled_back.push(rejectable_part());
        let first_entries = [
            stamped(non_atomic(vec![group_created()]), None),
            stamped(Bundle::new(Headers::new(), rolled_back), None),
            b"not a bundle".to_vec(),
        ];
        for first in first_entries {
            let db = store();
            apply(&db, 1, &first);
            assert!(!has_table(&db, topic::REGISTRY_TABLE));
            assert_eq!(bootstrapped(&db), Some("1".to_string()));

            let later = apply(
                &db,
                2,
                &stamped(
                    non_atomic(vec![created(1, topic::REGISTRY_TYPE, true, None)]),
                    None,
                ),
            );
            assert_eq!(
                verdicts(&later),
                vec![Outcome::Rejected(topic::registry_after_first_entry())]
            );
            assert!(!has_table(&db, topic::REGISTRY_TABLE));
            // The fact keeps the index of the first entry.
            assert_eq!(bootstrapped(&db), Some("1".to_string()));
        }
    }

    /// A client cannot set or overwrite the fact through `group.configured`.
    #[test]
    fn group_configured_cannot_set_the_bootstrap_fact() {
        let db = store();
        let outcomes = apply(
            &db,
            1,
            &stamped(
                non_atomic(vec![
                    configured(&id(1), group_config::BOOTSTRAPPED_KEY, "99"),
                    created(2, topic::REGISTRY_TYPE, true, None),
                ]),
                None,
            ),
        );
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
        assert_eq!(outcomes[1].outcome, Outcome::Applied);
        assert_eq!(bootstrapped(&db), Some("1".to_string()));
    }

    #[test]
    fn the_bootstrap_bundle_loads_the_registry_with_its_own_row() {
        let db = store_with_registry();
        assert!(has_table(&db, topic::REGISTRY_TABLE));
        assert_eq!(
            registry_row(&db, topic::REGISTRY_TYPE),
            Some(RegistryRow {
                name: topic::REGISTRY_TYPE.to_string(),
                as_projection: true,
                ttl: None,
                tombstone_ttl: None,
                consensus: topic::Consensus::Required,
            })
        );
        assert_eq!(registry_source_index(&db, topic::REGISTRY_TYPE), Some(1));
        // The group-topic exists without a row.
        assert_eq!(registry_row(&db, &group_topic()), None);

        let twice = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![created(3, topic::REGISTRY_TYPE, true, None)]),
                None,
            ),
        );
        assert!(rejected(&twice[0].outcome), "{twice:?}");
    }

    #[test]
    fn without_a_registry_only_plain_topics_can_be_created() {
        let db = store();
        let outcomes = apply(
            &db,
            1,
            &stamped(
                non_atomic(vec![
                    created(1, "orders", true, None),
                    created(2, "orders", false, Some(1_000)),
                    changed(3, "orders", Some(5)),
                    event(&id(4), "orders", "stored"),
                ]),
                None,
            ),
        );
        let verdicts = verdicts(&outcomes);
        assert!(rejected(&verdicts[0]), "{verdicts:?}");
        assert_eq!(verdicts[1], Outcome::Applied);
        assert!(rejected(&verdicts[2]), "{verdicts:?}");
        assert_eq!(verdicts[3], Outcome::Applied);
        assert!(!has_table(&db, "orders_projections"));
        assert!(!has_table(&db, topic::REGISTRY_TABLE));
        // Without a registry the topic has no TTL: the plain topic.created's ttl is stored
        // in its event and nowhere else.
        assert_eq!(stored(&db).last().expect("event").delete_after, None);
    }

    #[test]
    fn a_projection_type_gets_its_table_and_row_and_cannot_be_created_twice() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(non_atomic(vec![created(1, "orders", true, None)]), None),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(has_table(&db, "orders_projections"));
        assert_eq!(
            registry_row(&db, "orders"),
            Some(RegistryRow {
                name: "orders".to_string(),
                as_projection: true,
                ttl: None,
                tombstone_ttl: None,
                consensus: topic::Consensus::Required,
            })
        );
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
        let lookup = registry::lookup(&db.blocking_read().expect("read guard"), "orders")
            .expect("lookup")
            .expect("an entry");
        assert_eq!(
            lookup.table().as_ref().map(topic::ProjectionTable::name),
            Some("orders_projections")
        );

        let outcomes = apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![
                    created(1, "orders", true, None),
                    created(2, "orders", false, None),
                ]),
                None,
            ),
        );
        assert_eq!(outcomes[0].outcome, Outcome::Duplicate);
        assert!(rejected(&outcomes[1].outcome), "{outcomes:?}");
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
    }

    /// A second `topic.created` with a new `es-id` and the same attributes as the registry row
    /// is Applied, stores nothing, and leaves the row and its source index alone.
    #[test]
    fn a_topic_created_that_matches_the_registry_row_is_a_no_op() {
        let db = store_with_registry();
        let with_ttls = |n: u8| {
            control(
                n,
                topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": "orders",
                    "asProjection": true,
                    "ttl": "PT1M",
                    "tombstoneTtl": "PT5S",
                }),
            )
        };
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![with_ttls(1), created(2, "plain", false, None)]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        assert!(outcomes.iter().all(|o| o.stored), "{outcomes:?}");
        let before = stored(&db).len();

        let outcomes = apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![with_ttls(3), created(4, "plain", false, None)]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        assert!(outcomes.iter().all(|o| !o.stored), "{outcomes:?}");
        assert_eq!(stored(&db).len(), before);
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
        assert_eq!(registry_source_index(&db, "plain"), Some(2));
        assert_eq!(
            registry_row(&db, "orders"),
            Some(RegistryRow {
                name: "orders".to_string(),
                as_projection: true,
                ttl: ms(60_000),
                tombstone_ttl: ms(5_000),
                consensus: topic::Consensus::Required,
            })
        );
    }

    /// A `topic.created` for a declared topic whose attributes differ from its row in any way is
    /// still Rejected, and the row is left alone.
    #[test]
    fn a_topic_created_that_differs_from_the_registry_row_is_rejected() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                Bundle::single(created(1, "orders", true, Some(60_000))),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);

        let differing = vec![
            created(2, "orders", false, Some(60_000)),
            created(3, "orders", true, None),
            created(4, "orders", true, Some(1)),
            control(
                5,
                topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": "orders",
                    "asProjection": true,
                    "ttl": "PT1M",
                    "tombstoneTtl": "PT5S",
                }),
            ),
        ];
        let outcomes = apply(&db, 3, &stamped(non_atomic(differing), None));
        let verdicts = verdicts(&outcomes);
        assert!(verdicts.iter().all(rejected), "{verdicts:?}");
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
        assert_eq!(
            registry_row(&db, "orders").map(|row| (row.ttl, row.tombstone_ttl)),
            Some((ms(60_000), None))
        );
    }

    /// Gate 1 does not check the topic of a topic control event, so `apply()` is the only guard
    /// against one published on an ordinary topic.
    #[test]
    fn topic_control_events_off_the_group_topic_are_rejected() {
        let db = store_with_registry();
        let mut create = created(1, "x", true, None);
        create.headers.set(bundle::ES_TOPIC, "orders");
        let mut change = changed(2, topic::REGISTRY_TYPE, Some(1));
        change.headers.set(bundle::ES_TOPIC, "orders");
        let outcomes = apply(&db, 2, &stamped(non_atomic(vec![create, change]), None));
        let verdicts = verdicts(&outcomes);
        assert!(verdicts.iter().all(rejected), "{verdicts:?}");
        assert!(!has_table(&db, "x_projections"));
        assert!(registry_row(&db, "x").is_none());
        assert_eq!(
            registry_row(&db, topic::REGISTRY_TYPE).map(|row| row.ttl),
            Some(None)
        );
    }

    /// The group-topic, the evict topic, the acks topic and `es.consumers` are never
    /// declared, so none can be given a row or a TTL that would expire the control events, purge
    /// requests, acks and positions stored in them.
    #[test]
    fn the_undeclared_core_topics_cannot_be_declared() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    created(1, &group_topic(), false, Some(1)),
                    created(2, evict::EVICT_TOPIC, false, Some(1)),
                    changed(3, &group_topic(), Some(1)),
                    changed(4, evict::EVICT_TOPIC, Some(1)),
                    created(5, bundle::kinds::ACKS_TOPIC, false, Some(1)),
                    changed(6, bundle::kinds::ACKS_TOPIC, Some(1)),
                    created(7, topic::CONSUMERS_TYPE, true, Some(1)),
                    changed(8, topic::CONSUMERS_TYPE, Some(1)),
                ]),
                None,
            ),
        );
        for outcome in verdicts(&outcomes) {
            let Outcome::Rejected(reason) = &outcome else {
                panic!("expected a rejection, got {outcome:?}");
            };
            assert!(reason.contains("exists without being declared"), "{reason}");
        }
        assert!(registry_row(&db, &group_topic()).is_none());
        assert!(registry_row(&db, evict::EVICT_TOPIC).is_none());
        assert!(registry_row(&db, bundle::kinds::ACKS_TOPIC).is_none());
        assert!(registry_row(&db, topic::CONSUMERS_TYPE).is_none());
        assert!(!has_table(&db, topic::CONSUMERS_TABLE));
    }

    /// The common way a topic gets a row first: a publish auto-creates it as a plain topic, and
    /// a later `topic.created` cannot turn it into a projection type.
    #[test]
    fn an_auto_created_topic_cannot_be_created_again_as_a_projection_type() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&id(1), "orders", "first")), None),
        );
        assert_eq!(
            registry_row(&db, "orders").map(|row| row.as_projection),
            Some(false)
        );

        let outcomes = apply(
            &db,
            3,
            &stamped(Bundle::single(created(2, "orders", true, None)), None),
        );
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
        assert!(!has_table(&db, "orders_projections"));
        assert_eq!(
            registry_row(&db, "orders").map(|row| row.as_projection),
            Some(false)
        );
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
    }

    /// A table that `topic.created { asProjection: true }` creates has the columns that the
    /// projection TTL chunk needs: the chunk turns its expired rows into tombstones and keeps the
    /// rest live.
    #[test]
    fn a_projection_chunk_tombstones_rows_of_a_declared_projection_type() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(Bundle::single(created(1, "widgets", true, None)), None),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        let widgets = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        for (n, delete_after) in [(1u64, 10), (2, 900)] {
            projection::put_row(
                &tx,
                &widgets,
                projection::ProjectionRow {
                    id: n.to_string(),
                    source_index: n,
                    headers: b"[]".to_vec(),
                    body: b"{}".to_vec(),
                    delete_after: Some(delete_after),
                    deleted_by: None,
                    upserted_at: 0,
                    upserted_log_index: 0,
                    upserted_part: 0,
                },
            )
            .expect("put");
        }
        tx.commit().expect("commit");

        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("widgets", 10),
        );
        stamp_ingested(&mut chunk, "500");
        let result = apply(&db, 3, &bundle::encode(&chunk));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);

        let conn = db.blocking_read().expect("read guard");
        let left: Vec<String> = projection::read_rows(&conn, &widgets, None, 10)
            .expect("read rows")
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(left, vec!["2".to_string()]);
        let stored: Vec<(String, Option<String>)> =
            projection::read_stored_rows(&conn, &widgets, None, 10)
                .expect("read rows")
                .into_iter()
                .map(|row| (row.id, row.deleted_by))
                .collect();
        assert_eq!(
            stored,
            vec![
                ("1".to_string(), Some(bundle::ES_TTL_TIME_CHECK.to_string())),
                ("2".to_string(), None),
            ]
        );
    }

    /// Registry rows never expire, and only `apply()`'s topic events change the registry, so a
    /// projection TTL chunk may not name it.
    #[test]
    fn a_projection_chunk_for_the_registry_is_rejected() {
        let db = store_with_registry();
        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection(topic::REGISTRY_TYPE, 10),
        );
        stamp_ingested(&mut chunk, "500");
        let result = apply(&db, 2, &bundle::encode(&chunk));
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(topic::REGISTRY_TYPE), "{reason}");
        assert!(registry_row(&db, topic::REGISTRY_TYPE).is_some());
    }

    /// Consumer positions never expire, and only acks move them, so a projection TTL chunk may
    /// not name `es.consumers`: it is rejected, and the stored position stays.
    #[test]
    fn a_projection_chunk_for_the_consumer_positions_is_rejected() {
        let db = store_with_events_to_ack();
        apply(&db, 3, &stamped(Bundle::single(ack(10, &id(3))), None));
        let before = consumer_position(&db, CONSUMER);
        assert!(before.is_some());
        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection(topic::CONSUMERS_TYPE, 10),
        );
        stamp_ingested(&mut chunk, "500");
        let result = apply(&db, 4, &bundle::encode(&chunk));
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(topic::CONSUMERS_TYPE), "{reason}");
        assert_eq!(consumer_position(&db, CONSUMER), before);
    }

    /// `apply()` checks names itself, for an entry that never passed Gate 1.
    #[test]
    fn apply_refuses_bad_projection_type_names() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    created(1, "es_widgets", true, None),
                    created(2, "Widgets", true, None),
                    created(3, "es", true, None),
                    created(4, topic::REGISTRY_TYPE, false, None),
                    created(5, "Any Plain Name", false, None),
                    created(6, "sqlite", true, None),
                    created(7, "sqlite_stat", true, None),
                    created(8, "es.widgets", true, None),
                    created(9, "es.widgets", false, None),
                    created(10, "a.b.c", true, None),
                    created(11, "sqlite.x", true, None),
                    created(12, "metrics.health", true, None),
                ]),
                None,
            ),
        );
        let verdicts = verdicts(&outcomes);
        assert!(verdicts[..4].iter().all(rejected), "{verdicts:?}");
        assert_eq!(verdicts[4], Outcome::Applied);
        assert!(verdicts[5..11].iter().all(rejected), "{verdicts:?}");
        assert_eq!(verdicts[11], Outcome::Applied);
        assert!(!has_table(&db, "es_widgets_projections"));
        assert!(!has_table(&db, "es.widgets_projections"));
        assert_eq!(registry_row(&db, "es.widgets"), None);
        assert!(registry_row(&db, "Any Plain Name").is_some());
        assert!(has_table(&db, "metrics.health_projections"));
    }

    #[test]
    fn topic_changed_needs_a_row_and_keeps_as_projection() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    changed(1, "unknown", Some(5)),
                    created(2, "orders", true, None),
                    changed(3, "orders", Some(60_000)),
                ]),
                None,
            ),
        );
        let verdicts = verdicts(&outcomes);
        assert!(rejected(&verdicts[0]), "{verdicts:?}");
        assert_eq!(verdicts[1..], [Outcome::Applied, Outcome::Applied]);
        // Both writes are at log index 2, and the later part wins.
        assert_eq!(
            registry_row(&db, "orders"),
            Some(RegistryRow {
                name: "orders".to_string(),
                as_projection: true,
                ttl: ms(60_000),
                tombstone_ttl: None,
                consensus: topic::Consensus::Required,
            })
        );

        apply(
            &db,
            3,
            &stamped(non_atomic(vec![changed(4, "orders", Some(1))]), None),
        );
        assert_eq!(registry_row(&db, "orders").map(|r| r.ttl), Some(ms(1)));
        assert_eq!(registry_source_index(&db, "orders"), Some(3));
    }

    /// `topic.created` sets a projection type's tombstone TTL. `topic.changed` keeps it when the
    /// body leaves it out, and sets it with a value, independently of the TTL.
    #[test]
    fn the_tombstone_ttl_is_set_by_topic_created_and_topic_changed() {
        let db = store_with_registry();
        let ttls = |db: &Handle| registry_row(db, "orders").map(|r| (r.ttl, r.tombstone_ttl));
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![control(
                    1,
                    topic::TOPIC_CREATED,
                    serde_json::json!({
                        "name": "orders",
                        "asProjection": true,
                        "ttl": ttl_json(None),
                        "tombstoneTtl": "PT5S",
                    }),
                )]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(ttls(&db), Some((None, ms(5_000))));

        for (n, body, expected) in [
            (
                2,
                serde_json::json!({ "name": "orders", "ttl": "PT1M" }),
                (ms(60_000), ms(5_000)),
            ),
            (
                3,
                serde_json::json!({ "name": "orders", "ttl": "PT1M", "tombstoneTtl": "PT0.009S" }),
                (ms(60_000), ms(9)),
            ),
            (
                4,
                serde_json::json!({ "name": "orders", "ttl": "PT0.001S", "tombstoneTtl": "PT0S" }),
                (ms(1), ms(0)),
            ),
        ] {
            let outcomes = apply(
                &db,
                u64::from(n) + 1,
                &stamped(
                    non_atomic(vec![control(n, topic::TOPIC_CHANGED, body)]),
                    None,
                ),
            );
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(ttls(&db), Some(expected));
        }
    }

    /// Every topic, a plain one included, has both TTLs: `topic.created` without either is
    /// refused. `topic.changed` may set either to `null`, which means never, and a field it
    /// omits is left unchanged.
    #[test]
    fn every_topic_has_both_ttls_and_topic_changed_accepts_null_as_never() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    control(
                        1,
                        topic::TOPIC_CREATED,
                        serde_json::json!({ "name": "plain", "ttl": "PT0.001S", "tombstoneTtl": "PT0.005S" }),
                    ),
                    control(
                        2,
                        topic::TOPIC_CREATED,
                        serde_json::json!({ "name": "orders", "ttl": "PT0.001S" }),
                    ),
                    control(
                        3,
                        topic::TOPIC_CREATED,
                        serde_json::json!({ "name": "orders", "tombstoneTtl": "PT0.001S" }),
                    ),
                    control(
                        4,
                        topic::TOPIC_CHANGED,
                        serde_json::json!({ "name": "plain", "ttl": null }),
                    ),
                    control(
                        5,
                        topic::TOPIC_CHANGED,
                        serde_json::json!({
                            "name": "plain",
                            "ttl": "PT0.001S",
                            "tombstoneTtl": null,
                        }),
                    ),
                    control(
                        6,
                        topic::TOPIC_CHANGED,
                        serde_json::json!({ "name": "plain", "ttl": "PT0.002S", "tombstoneTtl": "PT0.007S" }),
                    ),
                ]),
                None,
            ),
        );
        let verdicts = verdicts(&outcomes);
        assert_eq!(verdicts[0], Outcome::Applied);
        assert!(verdicts[1..3].iter().all(rejected), "{verdicts:?}");
        assert!(
            verdicts[3..].iter().all(|v| *v == Outcome::Applied),
            "{verdicts:?}"
        );
        assert_eq!(
            registry_row(&db, "plain").map(|r| (r.ttl, r.tombstone_ttl)),
            Some((ms(2), ms(7)))
        );
        assert_eq!(registry_row(&db, "orders"), None);
    }

    #[test]
    fn the_ttl_is_the_least_of_es_ttl_topic_ttl_and_governing() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![created(1, "metrics", false, Some(1_000))]),
                None,
            ),
        );
        let delete_after = |db: &Handle, n: u8| {
            stored(db)
                .into_iter()
                .find(|e| e.id == id(n))
                .expect("stored")
                .delete_after
        };

        apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![
                    with_ttl(event(&id(10), "metrics", "longer es-ttl"), 5_000),
                    with_ttl(event(&id(11), "metrics", "shorter es-ttl"), 500),
                    event(&id(12), "metrics", "no es-ttl"),
                ]),
                None,
            ),
        );
        assert_eq!(delete_after(&db, 10), Some(INGESTED_AT + 1_000));
        assert_eq!(delete_after(&db, 11), Some(INGESTED_AT + 500));
        assert_eq!(delete_after(&db, 12), Some(INGESTED_AT + 1_000));

        apply(
            &db,
            4,
            &stamped(
                non_atomic(vec![event(&id(13), "metrics", "governed")]),
                Some(100),
            ),
        );
        assert_eq!(delete_after(&db, 13), Some(INGESTED_AT + 100));

        // A change earlier in the same bundle applies to the later parts.
        apply(
            &db,
            5,
            &stamped(
                non_atomic(vec![
                    event(&id(14), "metrics", "before the change"),
                    changed(15, "metrics", Some(200)),
                    event(&id(16), "metrics", "after the change"),
                    changed(17, "metrics", None),
                    event(&id(18), "metrics", "after the change to forever"),
                ]),
                None,
            ),
        );
        assert_eq!(delete_after(&db, 14), Some(INGESTED_AT + 1_000));
        assert_eq!(delete_after(&db, 16), Some(INGESTED_AT + 200));
        assert_eq!(delete_after(&db, 18), None);
    }

    /// Only the core's own topics may be under `es.`, so an event in any other `es.` topic is
    /// refused and creates no registry row.
    #[test]
    fn an_event_in_the_core_namespace_is_rejected_unless_its_topic_is_the_cores() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    event(&id(1), "es.orders", "not the core's"),
                    event(&id(2), evict::EVICT_TOPIC, "the core's"),
                    event(&id(3), "es_orders", "not in the namespace"),
                ]),
                None,
            ),
        );
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
        assert_eq!(outcomes[1].outcome, Outcome::Applied);
        assert_eq!(outcomes[2].outcome, Outcome::Applied);
        assert_eq!(registry_row(&db, "es.orders"), None);
    }

    /// A namespaced projection type's table has a dot in its name, so every statement that names
    /// it must quote it.
    #[test]
    fn a_namespaced_projection_type_is_declared_written_read_and_expired() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![created(1, "metrics.health", true, Some(100))]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(has_table(&db, "metrics.health_projections"));
        let health = ProjectionType::new("metrics.health").expect("name");
        // A checkpoint install (`projection::install_from_staging`) runs the `IF NOT EXISTS`
        // statements again on a table that may already exist; they must find the dotted table.
        let tx = db.blocking_begin().expect("begin");
        projection::create_table(&tx, &health).expect("create the existing table again");
        tx.commit().expect("commit");

        let outcomes = apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![projection_entry(
                    topic::PROJECTION_ENTRY_UPSERTED,
                    "metrics.health",
                    1,
                    1,
                    "healthy",
                )]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        let conn = db.blocking_read().expect("read guard");
        let row = projection::read_row(&conn, &health, &id(1))
            .expect("read row")
            .expect("a row");
        assert_eq!(row.body, b"healthy");
        assert_eq!(projection::count_rows(&conn, &health).expect("count"), 1);
        assert_eq!(
            projection::count_stored_rows(&conn, &health).expect("count"),
            1
        );
        drop(conn);
        let cutoff = INGESTED_AT + 101;
        assert_eq!(
            probe(&db, "metrics.health_projections", INGESTED_AT + 100),
            event_store::Probe::Quiet
        );
        assert_eq!(
            probe(&db, "metrics.health_projections", cutoff),
            event_store::Probe::Expired
        );

        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("metrics.health", 10),
        );
        stamp_ingested(&mut chunk, cutoff.to_string());
        let result = apply(&db, 4, &bundle::encode(&chunk));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        let conn = db.blocking_read().expect("read guard");
        assert_eq!(projection::count_rows(&conn, &health).expect("count"), 0);
        assert_eq!(
            projection::count_stored_rows(&conn, &health).expect("count"),
            1,
            "the expired row is now a tombstone"
        );
    }

    /// `probe` binds the existence check and quotes the query, so a name that is not an
    /// identifier finds no table and runs nothing.
    #[test]
    fn probe_treats_a_hostile_table_name_as_a_missing_table() {
        let db = store();
        assert_eq!(
            probe(&db, r#"es_events"; DROP TABLE es_events--"#, i64::MAX),
            event_store::Probe::NoSuchTable
        );
        assert!(has_table(&db, event_store::EVENTS_TABLE));
    }

    #[test]
    fn publishing_to_an_unknown_topic_writes_its_row_when_a_registry_is_loaded() {
        let db = store_with_registry();
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    event(&id(1), "orders", "first"),
                    event(&id(2), &group_topic(), "on the group-topic"),
                    event(&id(3), evict::EVICT_TOPIC, "not declared"),
                    event(&id(4), bundle::kinds::ACKS_TOPIC, "not declared either"),
                ]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 4]);
        assert_eq!(
            registry_row(&db, "orders"),
            Some(RegistryRow {
                name: "orders".to_string(),
                as_projection: false,
                ttl: None,
                tombstone_ttl: ms(0),
                consensus: topic::Consensus::Required,
            })
        );
        assert_eq!(registry_source_index(&db, "orders"), Some(2));
        assert_eq!(registry_row(&db, &group_topic()), None);
        assert_eq!(registry_row(&db, evict::EVICT_TOPIC), None);
        assert_eq!(registry_row(&db, bundle::kinds::ACKS_TOPIC), None);

        // A later event leaves the row as it was.
        apply(
            &db,
            3,
            &stamped(non_atomic(vec![event(&id(4), "orders", "second")]), None),
        );
        assert_eq!(registry_source_index(&db, "orders"), Some(2));

        // A part that is not stored writes no row.
        let outcomes = apply(
            &db,
            4,
            &stamped(non_atomic(vec![event(&id(1), "elsewhere", "dup")]), None),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Duplicate]);
        assert_eq!(registry_row(&db, "elsewhere"), None);
    }

    /// An atomic bundle that rolls back takes the registry, its rows and the new table with it.
    #[test]
    fn an_atomic_rollback_undoes_the_registry_and_projection_tables() {
        let db = store();
        let mut parts = bootstrap();
        parts.push(created(1, "orders", true, None));
        parts.push(rejectable_part());
        let outcomes = apply(&db, 1, &stamped(Bundle::new(Headers::new(), parts), None));
        assert!(
            outcomes.iter().all(|o| rejected(&o.outcome)),
            "{outcomes:?}"
        );
        assert!(!has_table(&db, topic::REGISTRY_TABLE));
        assert!(!has_table(&db, "orders_projections"));
        assert!(stored(&db).is_empty());
    }

    fn bundle_row(db: &Handle, log_index: u64) -> Option<event_store::BundleRow> {
        event_store::read_bundle(&db.blocking_read().expect("read guard"), log_index)
            .expect("read bundle")
    }

    fn spans(message: &[u8]) -> Vec<PartSpan> {
        bundle::decode_with_spans(message).expect("decode").1
    }

    fn shredded(bytes: &[u8]) -> bool {
        bytes.iter().all(|&b| b == event_store::SHRED_BYTE)
    }

    /// An events TTL chunk whose carried stamp is `cutoff`.
    fn ttl_chunk(db: &Handle, log_index: u64, cutoff: i64) {
        bounded_ttl_chunk(db, log_index, cutoff, 10);
    }

    /// An events TTL chunk whose carried stamp is `cutoff` and whose bound is `max_events`.
    fn bounded_ttl_chunk(db: &Handle, log_index: u64, cutoff: i64, max_events: u64) {
        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(max_events),
        );
        stamp_ingested(&mut chunk, cutoff.to_string());
        assert_eq!(
            verdicts(&apply(db, log_index, &bundle::encode(&chunk))),
            vec![Outcome::Applied]
        );
    }

    /// The bundle row holds the entry's bytes as they were logged, and each event's body is a
    /// range of them rather than a copy.
    #[test]
    fn the_bundle_row_holds_the_message_as_logged() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(2), "alpha", "second"),
                ],
            ),
            None,
        );

        apply(&db, 7, &message);

        let row = bundle_row(&db, 7).expect("a row for a bundle with stored events");
        assert_eq!(row.bytes, message);
        assert_eq!(row.unstored, None);
        let rows = stored(&db);
        assert_eq!(
            rows.iter().map(|e| e.span).collect::<Vec<_>>(),
            spans(&message)
        );
        for event in rows {
            assert_eq!(message[event.span.body()], event.body[..]);
        }
    }

    /// A TTL purge overwrites each evicted event's part in its bundle, and drops the bundle row
    /// once no event is stored in it.
    #[test]
    fn a_ttl_purge_shreds_each_evicted_part_and_drops_the_emptied_bundle() {
        let db = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_ttl(event(&id(1), "alpha", "early"), 1_000),
                    with_ttl(event(&id(2), "alpha", "late"), 2_000),
                ],
            ),
            None,
        );
        apply(&db, 1, &message);
        let [early, late] = spans(&message)[..] else {
            panic!("two parts");
        };

        ttl_chunk(&db, 2, INGESTED_AT + 1_500);

        let row = bundle_row(&db, 1).expect("the late event is still stored");
        assert!(shredded(&row.bytes[early.range()]));
        assert_eq!(row.bytes[..early.start()], message[..early.start()]);
        assert_eq!(row.bytes[late.range()], message[late.range()]);
        assert_eq!(stored(&db)[0].body, b"late");
        assert!(
            bundle_row(&db, 2).is_none(),
            "a chunk stores nothing, so its entry has no row"
        );

        ttl_chunk(&db, 3, INGESTED_AT + 2_500);

        assert!(stored(&db).is_empty());
        assert!(bundle_row(&db, 1).is_none());
    }

    /// A chain purge shreds what it deletes too: a bundle with a survivor keeps its row with the
    /// deleted part overwritten, and a bundle left empty loses its row.
    #[test]
    fn a_chain_purge_shreds_each_deleted_part() {
        let db = store();
        chain_fixture(&db);
        let before = bundle_row(&db, 4).expect("C and X").bytes;
        let [c, x] = spans(&before)[..] else {
            panic!("two parts");
        };
        let request = id(50);
        apply(&db, 7, &evict_request(&request, &id(2), "physical"));

        // D at 5, then C at 4.
        evict_chunk(&db, 8, &request, &id(2), "physical", 2);

        assert!(bundle_row(&db, 5).is_none(), "D was the only event at 5");
        let row = bundle_row(&db, 4).expect("X is still stored");
        assert!(shredded(&row.bytes[c.range()]));
        assert_eq!(row.bytes[x.range()], before[x.range()]);
        // The chunk entry's row holds its progress tally, written after the logged bytes, and
        // the chunk part itself, which is not stored, is shredded.
        let logged = stamped(
            evict::chunk_bundle(&evict::EvictChunkBody {
                request: request.clone(),
                start_of_chain: id(2),
                events_caused_via_link: "physical".to_string(),
                max_events: 2,
            }),
            None,
        );
        let chunk = bundle_row(&db, 8).expect("the tally is stored");
        let [chunk_part] = spans(&logged)[..] else {
            panic!("one logged part");
        };
        assert!(shredded(&chunk.bytes[chunk_part.range()]));
        let tally = &tallies(&db)[0];
        assert_eq!(tally.1, (8, 1));
        let tally_event = stored(&db)
            .into_iter()
            .find(|e| (e.log_index, e.part) == (8, 1))
            .expect("the tally");
        assert_eq!(tally_event.span.start(), logged.len());
        assert_eq!(chunk.bytes[tally_event.span.body()], tally_event.body[..]);
    }

    /// Without the retention setting, the parts that do not become events are overwritten when
    /// the bundle is applied, and a bundle with no stored event gets no row at all.
    #[test]
    fn without_retention_unstored_parts_are_shredded_at_apply() {
        let db = store();
        let message = stamped(
            non_atomic(vec![event(&id(1), "alpha", "kept"), rejectable_part()]),
            None,
        );
        apply(&db, 1, &message);
        let [kept, rejected] = spans(&message)[..] else {
            panic!("two parts");
        };

        let row = bundle_row(&db, 1).expect("the kept event is stored");
        assert_eq!(row.bytes[kept.range()], message[kept.range()]);
        assert!(shredded(&row.bytes[rejected.range()]));
        assert_eq!(row.unstored, None);

        apply(&db, 2, &stamped(non_atomic(vec![rejectable_part()]), None));
        assert!(bundle_row(&db, 2).is_none());
    }

    /// With the retention setting, unstored parts stay readable until `es-ingested-at` plus the
    /// retention, clamped by the governing TTL; then a TTL chunk overwrites them, or deletes the
    /// row when no event is stored in it.
    #[test]
    fn with_retention_unstored_parts_are_kept_until_their_deadline() {
        let db = store();
        apply(
            &db,
            1,
            &stamped(
                Bundle::single(configured(
                    &id(1),
                    group_config::UNSTORED_PART_RETENTION_KEY,
                    "PT10S",
                )),
                None,
            ),
        );
        let message = stamped(
            non_atomic(vec![event(&id(2), "alpha", "kept"), rejectable_part()]),
            None,
        );
        apply(&db, 2, &message);
        let [kept, rejected] = spans(&message)[..] else {
            panic!("two parts");
        };
        let only_rejected = stamped(non_atomic(vec![rejectable_part()]), Some(4_000));
        apply(&db, 3, &only_rejected);

        let row = bundle_row(&db, 2).expect("a row");
        assert_eq!(row.bytes, message);
        assert_eq!(
            row.unstored,
            Some(Unstored {
                delete_after: INGESTED_AT + 10_000,
                ranges: vec![(rejected.start(), rejected.end())],
            })
        );
        let row = bundle_row(&db, 3).expect("a row, though no event is stored");
        assert_eq!(row.bytes, only_rejected);
        assert_eq!(
            row.unstored.map(|unstored| unstored.delete_after),
            Some(INGESTED_AT + 4_000),
            "the governing TTL clamps the retention"
        );

        assert_eq!(
            probe(&db, event_store::EVENTS_TABLE, INGESTED_AT + 4_000),
            event_store::Probe::Quiet
        );
        assert_eq!(
            probe(&db, event_store::EVENTS_TABLE, INGESTED_AT + 4_001),
            event_store::Probe::Expired
        );
        ttl_chunk(&db, 4, INGESTED_AT + 4_001);
        assert!(bundle_row(&db, 3).is_none());
        assert_eq!(bundle_row(&db, 2).expect("a row").bytes, message);

        ttl_chunk(&db, 5, INGESTED_AT + 10_001);
        let row = bundle_row(&db, 2).expect("the kept event is still stored");
        assert_eq!(row.bytes[kept.range()], message[kept.range()]);
        assert!(shredded(&row.bytes[rejected.range()]));
        assert_eq!(row.unstored, None);
        assert_eq!(stored(&db).iter().filter(|e| e.log_index == 2).count(), 1);
    }

    fn set_retention(db: &Handle, log_index: u64, duration: &str) {
        let part = configured(&id(40), group_config::UNSTORED_PART_RETENTION_KEY, duration);
        assert_eq!(
            verdicts(&apply(db, log_index, &stamped(Bundle::single(part), None))),
            vec![Outcome::Applied]
        );
    }

    /// An event, a chain purge request whose root is that event, and a chunk of that purge.
    fn event_request_and_chunk() -> Vec<Part<'static>> {
        let request = id(50);
        let chunk = evict::chunk_bundle(&evict::EvictChunkBody {
            request: request.clone(),
            start_of_chain: id(1),
            events_caused_via_link: "physical".to_string(),
            max_events: 10,
        })
        .parts
        .remove(0);
        vec![
            event(&id(1), "alpha", "purged"),
            evict_request_part(&request, &id(1), "physical"),
            chunk,
        ]
    }

    /// A chunk that purges an event stored earlier in its own entry shreds the event's range,
    /// with or without the retention for unstored parts, which covers only the chunk part itself.
    #[test]
    fn a_purge_in_the_events_own_entry_shreds_it_whatever_the_retention() {
        for retention in [false, true] {
            let db = store();
            if retention {
                set_retention(&db, 1, "PT10S");
            }
            let message = stamped(non_atomic(event_request_and_chunk()), None);
            assert_eq!(
                verdicts(&apply(&db, 2, &message)),
                vec![Outcome::Applied; 3]
            );
            let [purged, request, chunk] = spans(&message)[..] else {
                panic!("three parts");
            };

            assert!(
                stored(&db).iter().all(|e| e.id != id(1)),
                "the chunk purged the event"
            );
            let row = bundle_row(&db, 2).expect("the request and its tallies are stored");
            assert!(
                shredded(&row.bytes[purged.range()]),
                "retention set: {retention}"
            );
            assert_eq!(row.bytes[request.range()], message[request.range()]);
            if retention {
                assert_eq!(row.bytes[chunk.range()], message[chunk.range()]);
                assert_eq!(
                    row.unstored.map(|unstored| unstored.ranges),
                    Some(vec![(chunk.start(), chunk.end())])
                );
            } else {
                assert!(shredded(&row.bytes[chunk.range()]));
                assert_eq!(row.unstored, None);
            }
        }
    }

    /// When an atomic rejection rolls back the entry, its purge is rolled back too, so nothing
    /// was purged and every part is unstored: shredded at apply without the retention, and kept
    /// as logged with it.
    #[test]
    fn an_atomic_rollback_undoes_a_purge_in_the_events_own_entry() {
        for retention in [false, true] {
            let db = store();
            if retention {
                set_retention(&db, 1, "PT10S");
            }
            let mut parts = event_request_and_chunk();
            parts.push(rejectable_part());
            let message = stamped(Bundle::new(Headers::new(), parts), None);

            apply(&db, 2, &message);

            assert!(stored(&db).iter().all(|e| e.log_index != 2));
            if retention {
                let row = bundle_row(&db, 2).expect("every part is unstored and kept");
                assert_eq!(row.bytes, message);
                assert_eq!(
                    row.unstored.map(|unstored| unstored.ranges),
                    Some(
                        spans(&message)
                            .iter()
                            .map(|span| (span.start(), span.end()))
                            .collect()
                    )
                );
            } else {
                assert!(bundle_row(&db, 2).is_none());
            }
        }
    }

    /// A bundle whose events are all purged before the deadline for its unstored parts keeps its
    /// row, with the events shredded, until a TTL chunk passes that deadline.
    #[test]
    fn a_bundle_whose_events_are_all_purged_waits_for_its_unstored_deadline() {
        let db = store();
        set_retention(&db, 1, "PT10S");
        let message = stamped(
            non_atomic(vec![
                with_ttl(event(&id(2), "alpha", "short"), 1_000),
                rejectable_part(),
            ]),
            None,
        );
        apply(&db, 2, &message);
        let [short, rejected] = spans(&message)[..] else {
            panic!("two parts");
        };

        ttl_chunk(&db, 3, INGESTED_AT + 1_500);

        assert!(stored(&db).iter().all(|e| e.log_index != 2));
        let row = bundle_row(&db, 2).expect("the unstored part's deadline has not passed");
        assert!(shredded(&row.bytes[short.range()]));
        assert_eq!(row.bytes[rejected.range()], message[rejected.range()]);

        ttl_chunk(&db, 4, INGESTED_AT + 10_001);
        assert!(bundle_row(&db, 2).is_none());
    }

    /// A duplicate is unstored like a rejected part: kept as logged with the retention, and
    /// shredded at apply without it.
    #[test]
    fn a_skipped_duplicate_is_an_unstored_part() {
        for retention in [false, true] {
            let db = store();
            if retention {
                set_retention(&db, 1, "PT10S");
            }
            apply(
                &db,
                2,
                &stamped(Bundle::single(event(&id(2), "alpha", "first")), None),
            );
            let message = stamped(
                non_atomic(vec![
                    event(&id(2), "alpha", "again"),
                    event(&id(3), "alpha", "new"),
                ]),
                None,
            );
            assert_eq!(
                verdicts(&apply(&db, 3, &message)),
                vec![Outcome::Duplicate, Outcome::Applied]
            );
            let [duplicate, new] = spans(&message)[..] else {
                panic!("two parts");
            };

            let row = bundle_row(&db, 3).expect("the new event is stored");
            assert_eq!(row.bytes[new.range()], message[new.range()]);
            if retention {
                assert_eq!(row.bytes[duplicate.range()], message[duplicate.range()]);
                assert_eq!(
                    row.unstored.map(|unstored| unstored.ranges),
                    Some(vec![(duplicate.start(), duplicate.end())])
                );
            } else {
                assert!(shredded(&row.bytes[duplicate.range()]));
                assert_eq!(row.unstored, None);
            }
        }
    }

    // --- projection writes ---

    fn projection_entry(
        kind: &'static str,
        topic: &str,
        entity: u8,
        source_index: u64,
        body: &str,
    ) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_ID, id(entity));
        headers.push(bundle::ES_TOPIC, topic.to_string());
        headers.push(bundle::ES_SOURCE_INDEX, source_index.to_string());
        if kind == topic::PROJECTION_ENTRY_DELETED {
            headers.push(bundle::ES_DELETED_BY, deleted_by());
        }
        headers.push(bundle::CONTENT_TYPE, "text/plain");
        Part::new(headers, body.as_bytes().to_vec())
    }

    /// The `es-deleted-by` of every delete in these tests.
    fn deleted_by() -> String {
        id(250)
    }

    fn upserted(entity: u8, source_index: u64, body: &str) -> Part<'static> {
        projection_entry(
            topic::PROJECTION_ENTRY_UPSERTED,
            "widgets",
            entity,
            source_index,
            body,
        )
    }

    fn deleted(entity: u8, source_index: u64) -> Part<'static> {
        projection_entry(
            topic::PROJECTION_ENTRY_DELETED,
            "widgets",
            entity,
            source_index,
            "",
        )
    }

    fn widgets() -> ProjectionType {
        ProjectionType::new("widgets").expect("name")
    }

    /// A store with the registry, the projection type `widgets` with `ttl` and tombstones that are
    /// in effect never evicted, and the plain topic `orders`, all declared at log index 1.
    fn store_with_widgets(ttl: Option<i64>) -> Handle {
        store_with_widgets_and_tombstone_ttl(ttl, None)
    }

    /// [`store_with_widgets`], with `tombstone_ttl` as the tombstone TTL of `widgets`.
    fn store_with_widgets_and_tombstone_ttl(
        ttl: Option<i64>,
        tombstone_ttl: Option<i64>,
    ) -> Handle {
        let db = store();
        let mut parts = bootstrap();
        parts.push(control(
            1,
            topic::TOPIC_CREATED,
            serde_json::json!({
                "name": "widgets",
                "asProjection": true,
                "ttl": ttl_json(ttl),
                "tombstoneTtl": ttl_json(tombstone_ttl),
            }),
        ));
        parts.push(created(2, "orders", false, None));
        let outcomes = apply(&db, 1, &stamped(Bundle::new(Headers::new(), parts), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 4]);
        db
    }

    fn widget(db: &Handle, entity: u8) -> Option<ProjectionRow> {
        projection::read_row(
            &db.blocking_read().expect("read guard"),
            &widgets(),
            &id(entity),
        )
        .expect("read row")
    }

    /// Row `entity` of `widgets`, live or a tombstone.
    fn stored_widget(db: &Handle, entity: u8) -> Option<ProjectionRow> {
        projection::read_stored_rows(
            &db.blocking_read().expect("read guard"),
            &widgets(),
            None,
            u64::MAX,
        )
        .expect("read rows")
        .into_iter()
        .find(|row| row.id == id(entity))
    }

    /// Applies `parts` as one non-atomic entry at `log_index`.
    fn apply_parts(
        db: &Handle,
        log_index: u64,
        parts: Vec<Part>,
    ) -> (Vec<PartOutcome>, Vec<ProjectionWrite>) {
        apply_announcing(db, log_index, &stamped(non_atomic(parts), None))
    }

    /// An upsert writes the row, keeping the headers other than the four a read rebuilds, and
    /// announces it. Nothing reaches the event store: no row, no edge, and a part that reports
    /// itself not stored.
    #[test]
    fn an_upsert_writes_its_row_and_nothing_to_the_event_store() {
        let db = store_with_widgets(None);
        let events_before = stored(&db);
        let target = &events_before[0].id;

        let part = with_link(upserted(10, 5, "five"), "cause", target);
        let (outcomes, writes) = apply_parts(&db, 2, vec![part]);

        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(!outcomes[0].stored, "{outcomes:?}");
        assert_eq!(stored(&db), events_before);
        assert_eq!(edge_count(&db), 0);

        let row = widget(&db, 10).expect("the row");
        assert_eq!(row.source_index, 5);
        assert_eq!(row.body, b"five");
        assert_eq!(row.delete_after, None);
        let headers: Headers = serde_json::from_slice(&row.headers).expect("headers");
        assert_eq!(headers.get(bundle::CONTENT_TYPE), Some("text/plain"));
        assert!(headers.contains(bundle::ES_LINKS));
        for rebuilt in topic::REBUILT_HEADERS {
            assert!(!headers.contains(rebuilt), "{rebuilt}");
        }
        assert_eq!(
            writes,
            vec![ProjectionWrite::Upserted {
                projection_type: widgets(),
                row,
            }]
        );
    }

    /// A write to an entity is never a Duplicate, because every write to it repeats its `es-id`.
    /// One whose source index does not outrank the stored row's is Applied and changes nothing.
    #[test]
    fn an_upsert_that_does_not_outrank_the_stored_row_is_applied_and_changes_nothing() {
        let db = store_with_widgets(None);
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);

        for (log_index, source_index) in [(3, 5), (4, 4)] {
            let (outcomes, writes) =
                apply_parts(&db, log_index, vec![upserted(10, source_index, "stale")]);
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(writes, vec![]);
            assert_eq!(widget(&db, 10).expect("row").body, b"five");
        }

        let (outcomes, writes) = apply_parts(&db, 5, vec![upserted(10, 6, "six")]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes.len(), 1);
        assert_eq!(widget(&db, 10).expect("row").body, b"six");
    }

    /// A delete replaces the row with a tombstone under the same guard: one that does not outrank
    /// the stored row is Applied and changes nothing.
    #[test]
    fn a_delete_leaves_a_tombstone_only_when_it_outranks_the_row() {
        let db = store_with_widgets(None);
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        let events_before = stored(&db);

        for (log_index, part) in [(3, deleted(10, 5)), (4, deleted(10, 4))] {
            let (outcomes, writes) = apply_parts(&db, log_index, vec![part]);
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(writes, vec![]);
        }
        assert_eq!(widget(&db, 10).expect("row").body, b"five");

        let (outcomes, writes) = apply_parts(&db, 6, vec![deleted(10, 6)]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(!outcomes[0].stored);
        assert_eq!(widget(&db, 10), None);
        let tombstone = stored_widget(&db, 10).expect("a tombstone");
        assert_eq!(tombstone.source_index, 6);
        assert_eq!(tombstone.deleted_by, Some(deleted_by()));
        assert_eq!(
            writes,
            vec![ProjectionWrite::Deleted {
                projection_type: widgets(),
                id: id(10),
                source_index: 6,
                deleted_by: deleted_by(),
                bypassed: false,
            }]
        );
        assert_eq!(stored(&db), events_before);

        // A delete that does not outrank the tombstone changes nothing either.
        let (outcomes, writes) = apply_parts(&db, 7, vec![deleted(10, 6)]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes, vec![]);
    }

    /// The tombstone keeps the delete's source index, so an upsert that arrives after it with a
    /// lower one is Applied, changes nothing, and leaves the row hidden.
    #[test]
    fn a_stale_upsert_after_a_delete_changes_nothing() {
        let db = store_with_widgets(None);
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        apply_parts(&db, 3, vec![deleted(10, 9)]);

        for (log_index, source_index) in [(4, 7), (5, 9)] {
            let (outcomes, writes) =
                apply_parts(&db, log_index, vec![upserted(10, source_index, "stale")]);
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(writes, vec![]);
            assert_eq!(widget(&db, 10), None);
            assert_eq!(stored_widget(&db, 10).expect("tombstone").source_index, 9);
        }
    }

    /// An upsert that outranks the tombstone replaces it, and the row is live again.
    #[test]
    fn a_newer_upsert_after_a_delete_writes_the_row_again() {
        let db = store_with_widgets(None);
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        apply_parts(&db, 3, vec![deleted(10, 9)]);
        assert_eq!(widget(&db, 10), None);

        let (outcomes, writes) = apply_parts(&db, 4, vec![upserted(10, 10, "ten")]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes.len(), 1);
        let row = widget(&db, 10).expect("row");
        assert_eq!(row.body, b"ten");
        assert_eq!(row.deleted_by, None);
    }

    /// A delete of an entity with no row leaves a tombstone too, which refuses a stale upsert
    /// that arrives after it.
    #[test]
    fn a_delete_with_no_row_blocks_a_stale_upsert() {
        let db = store_with_widgets(None);
        let (outcomes, writes) = apply_parts(&db, 2, vec![deleted(11, 9)]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes.len(), 1);
        assert_eq!(widget(&db, 11), None);

        let (outcomes, writes) = apply_parts(&db, 3, vec![upserted(11, 4, "stale")]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes, vec![]);
        assert_eq!(widget(&db, 11), None);
    }

    /// A tombstone expires by the type's tombstone TTL, from the delete's ingestion stamp, whatever
    /// the type's TTL, and never when that is `null`. A row that comes back expires by the type's
    /// TTL again.
    #[test]
    fn a_tombstone_takes_its_types_tombstone_ttl() {
        let db = store_with_widgets_and_tombstone_ttl(Some(60_000), Some(5_000));
        apply_parts(&db, 2, vec![upserted(10, 1, "{}")]);
        apply_parts(&db, 3, vec![deleted(10, 2)]);
        assert_eq!(
            stored_widget(&db, 10).expect("tombstone").delete_after,
            Some(INGESTED_AT + 5_000)
        );
        apply_parts(&db, 4, vec![upserted(10, 3, "{}")]);
        assert_eq!(
            widget(&db, 10).expect("row").delete_after,
            Some(INGESTED_AT + 60_000)
        );

        let db = store_with_widgets(Some(60_000));
        apply_parts(&db, 2, vec![upserted(10, 1, "{}")]);
        apply_parts(&db, 3, vec![deleted(10, 2)]);
        assert_eq!(
            stored_widget(&db, 10).expect("tombstone").delete_after,
            None
        );
    }

    /// A projection TTL chunk for `widgets` that holds at most `max_events` rows, stamped with
    /// `cutoff` as its ingestion time.
    fn widgets_chunk(cutoff: i64, max_events: u64) -> Bundle<'static> {
        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("widgets", max_events),
        );
        stamp_ingested(&mut chunk, cutoff.to_string());
        chunk
    }

    /// The `Deleted` write that the TTL time check announces for `entity` of `widgets`.
    fn expired(entity: u8, source_index: u64) -> ProjectionWrite {
        ProjectionWrite::Deleted {
            projection_type: widgets(),
            id: id(entity),
            source_index,
            deleted_by: bundle::ES_TTL_TIME_CHECK.to_string(),
            bypassed: false,
        }
    }

    /// TTL eviction deletes an expired tombstone and announces nothing, after which a stale
    /// upsert is no longer refused.
    #[test]
    fn a_projection_chunk_evicts_an_expired_tombstone() {
        let db = store_with_widgets_and_tombstone_ttl(None, Some(10));
        apply_parts(&db, 2, vec![upserted(10, 5, "five"), deleted(11, 5)]);
        apply_parts(&db, 3, vec![deleted(10, 6)]);
        assert!(stored_widget(&db, 10).is_some());

        let chunk = widgets_chunk(INGESTED_AT + 11, 10);
        let (result, writes) = apply_announcing(&db, 4, &bundle::encode(&chunk));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(writes, vec![]);
        assert_eq!(stored_widget(&db, 10), None);
        assert_eq!(stored_widget(&db, 11), None);

        let (_, writes) = apply_parts(&db, 5, vec![upserted(10, 1, "one")]);
        assert_eq!(writes.len(), 1);
        assert_eq!(widget(&db, 10).expect("row").body, b"one");
    }

    /// An expired live row becomes a tombstone that keeps the row's own source index, is deleted
    /// by the TTL time check, and expires at the chunk's cutoff plus the tombstone TTL. The chunk
    /// announces it as an ordinary delete.
    #[test]
    fn a_projection_chunk_tombstones_an_expired_live_row() {
        let db = store_with_widgets_and_tombstone_ttl(Some(100), Some(5_000));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        let cutoff = INGESTED_AT + 101;

        let (result, writes) =
            apply_announcing(&db, 3, &bundle::encode(&widgets_chunk(cutoff, 10)));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert!(!result[0].stored);
        assert_eq!(writes, vec![expired(10, 5)]);
        assert_eq!(widget(&db, 10), None);
        assert_eq!(
            stored_widget(&db, 10),
            Some(ProjectionRow {
                id: id(10),
                source_index: 5,
                headers: b"[]".to_vec(),
                body: Vec::new(),
                delete_after: Some(cutoff + 5_000),
                deleted_by: Some(bundle::ES_TTL_TIME_CHECK.to_string()),
                upserted_at: cutoff,
                upserted_log_index: 3,
                upserted_part: 0,
            })
        );

        // A later chunk before the tombstone expires changes nothing and announces nothing.
        let (_, writes) = apply_announcing(&db, 4, &bundle::encode(&widgets_chunk(cutoff + 1, 10)));
        assert_eq!(writes, vec![]);
        assert!(stored_widget(&db, 10).is_some());

        // Once the tombstone expires, a chunk deletes it and announces nothing.
        let (_, writes) =
            apply_announcing(&db, 5, &bundle::encode(&widgets_chunk(cutoff + 5_001, 10)));
        assert_eq!(writes, vec![]);
        assert_eq!(stored_widget(&db, 10), None);
    }

    /// A store with the registry and `widgets` declared with `consensus: bypass`, `ttl`, and
    /// tombstones that are in effect never evicted.
    fn store_with_bypassed_widgets(ttl: Option<i64>) -> Handle {
        store_with_widgets_consensus("bypass", ttl)
    }

    /// A store with the registry and `widgets` declared with `consensus`, `ttl`, and tombstones
    /// that are in effect never evicted.
    fn store_with_widgets_consensus(consensus: &str, ttl: Option<i64>) -> Handle {
        let db = store();
        let mut parts = bootstrap();
        parts.push(widgets_created(1, consensus, ttl));
        let outcomes = apply(&db, 1, &stamped(Bundle::new(Headers::new(), parts), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 3]);
        db
    }

    /// A `topic.created` that declares `widgets` with `consensus`, `ttl`, and tombstones that
    /// are in effect never evicted.
    fn widgets_created(n: u8, consensus: &str, ttl: Option<i64>) -> Part<'static> {
        control(
            n,
            topic::TOPIC_CREATED,
            serde_json::json!({
                "name": "widgets",
                "asProjection": true,
                "ttl": ttl_json(ttl),
                "tombstoneTtl": ttl_json(None),
                "consensus": consensus,
            }),
        )
    }

    /// Stores `parts` as one bypassed write, stamped at [`INGESTED_AT`], as the leader does.
    fn store_bypassed_parts(
        db: &Handle,
        parts: Vec<Part<'static>>,
    ) -> (AppResponse, Vec<(ProjectionType, ProjectionRow)>) {
        let mut bundle = non_atomic(parts);
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, INGESTED_AT.to_string());
        let mut tx = db.blocking_begin().expect("begin");
        let stored = store_bypassed(&mut tx, 1, bundle, &mut Vec::new()).expect("store");
        tx.commit().expect("commit");
        stored
    }

    fn consensus_header(row: &ProjectionRow) -> Option<String> {
        let headers: Headers = serde_json::from_slice(&row.headers).expect("headers");
        headers.get(bundle::ES_CONSENSUS).map(str::to_string)
    }

    /// Every `es-consensus` value that `row` stores, in order.
    fn consensus_headers(row: &ProjectionRow) -> Vec<String> {
        let headers: Headers = serde_json::from_slice(&row.headers).expect("headers");
        headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(bundle::ES_CONSENSUS))
            .map(|(_, value)| value.to_string())
            .collect()
    }

    /// `consensus` is part of the registry row, left out of its body when it is `required`, and
    /// part of the comparison that makes a repeated `topic.created` a no-op.
    #[test]
    fn consensus_is_stored_in_the_registry_row_and_compared_on_re_create() {
        let db = store_with_bypassed_widgets(None);
        assert_eq!(
            registry_row(&db, "widgets").map(|row| row.consensus),
            Some(topic::Consensus::Bypass)
        );
        let body = |name: &str| {
            projection::read_row(
                &db.blocking_read().expect("read guard"),
                &ProjectionType::registry(),
                name,
            )
            .expect("read")
            .expect("row")
            .body
        };
        let widgets: serde_json::Value = serde_json::from_slice(&body("widgets")).expect("json");
        assert_eq!(widgets["consensus"], "bypass");
        let registry: serde_json::Value =
            serde_json::from_slice(&body(topic::REGISTRY_TYPE)).expect("json");
        assert!(registry.get("consensus").is_none(), "{registry}");
        let entry = registry::lookup(&db.blocking_read().expect("read guard"), "widgets")
            .expect("lookup")
            .expect("entry");
        assert_eq!(entry.consensus, topic::Consensus::Bypass);

        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    widgets_created(2, "bypass", None),
                    widgets_created(3, "required", None),
                ]),
                None,
            ),
        );
        assert_eq!(outcomes[0].outcome, Outcome::Applied);
        assert!(!outcomes[0].stored);
        assert!(rejected(&outcomes[1].outcome), "{outcomes:?}");
        assert_eq!(
            registry_row(&db, "widgets").map(|row| row.consensus),
            Some(topic::Consensus::Bypass)
        );
        // A bypass type cannot be re-created without the field either.
        let outcomes = apply(
            &db,
            3,
            &stamped(Bundle::single(created(4, "widgets", true, None)), None),
        );
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
    }

    /// A `required` or `bypass` type cannot change to `optional`.
    #[test]
    fn a_type_cannot_be_re_created_as_optional() {
        for (consensus, expected) in [
            ("required", topic::Consensus::Required),
            ("bypass", topic::Consensus::Bypass),
        ] {
            let db = store_with_widgets_consensus(consensus, None);
            let outcomes = apply(
                &db,
                2,
                &stamped(Bundle::single(widgets_created(2, "optional", None)), None),
            );
            assert!(rejected(&outcomes[0].outcome), "{consensus}: {outcomes:?}");
            assert_eq!(
                registry_row(&db, "widgets").map(|row| row.consensus),
                Some(expected),
                "{consensus}"
            );
        }
    }

    /// `optional` is immutable like the other settings: a repeated `topic.created` is a no-op
    /// only when it also says `optional`.
    #[test]
    fn an_optional_type_cannot_be_re_created_with_another_setting() {
        let db = store_with_widgets_consensus("optional", None);
        assert_eq!(
            registry_row(&db, "widgets").map(|row| row.consensus),
            Some(topic::Consensus::Optional)
        );
        let outcomes = apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    widgets_created(2, "optional", None),
                    widgets_created(3, "required", None),
                    widgets_created(4, "bypass", None),
                ]),
                None,
            ),
        );
        assert_eq!(outcomes[0].outcome, Outcome::Applied);
        assert!(!outcomes[0].stored);
        assert!(rejected(&outcomes[1].outcome), "{outcomes:?}");
        assert!(rejected(&outcomes[2].outcome), "{outcomes:?}");
        assert_eq!(
            registry_row(&db, "widgets").map(|row| row.consensus),
            Some(topic::Consensus::Optional)
        );
    }

    /// The `es-consensus` that a write to an `optional` type sends is a request, and is never
    /// stored. A logged write that asked for `required` stores no `es-consensus`, and a bypassed
    /// write that asked for `bypass` stores exactly one `es-consensus`, the server's bypass
    /// marker.
    #[test]
    fn a_requested_es_consensus_is_not_stored() {
        let db = store_with_widgets_consensus("optional", None);
        let mut logged = upserted(10, 5, "five");
        logged
            .headers
            .push(bundle::ES_CONSENSUS, bundle::ES_CONSENSUS_REQUIRED);
        let (outcomes, _) = apply_parts(&db, 2, vec![logged]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(
            consensus_headers(&widget(&db, 10).expect("row")),
            Vec::<String>::new()
        );

        let mut bypassed = upserted(11, 5, "five");
        bypassed
            .headers
            .push(bundle::ES_CONSENSUS, bundle::ES_CONSENSUS_BYPASS);
        let (response, _) = store_bypassed_parts(&db, vec![bypassed]);
        assert_eq!(verdicts(&response.parts), vec![Outcome::Applied]);
        assert_eq!(
            consensus_headers(&widget(&db, 11).expect("row")),
            vec![bundle::ES_CONSENSUS_BYPASS.to_string()]
        );
    }

    /// A write to a bypass type that reaches the log is applied as any other, and its row does
    /// not carry `es-consensus`, which marks only a write that skipped the log.
    #[test]
    fn a_logged_write_to_a_bypass_type_is_applied_without_the_header() {
        let db = store_with_bypassed_widgets(None);
        let (outcomes, writes) = apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(writes.len(), 1);
        assert_eq!(consensus_header(&widget(&db, 10).expect("row")), None);
    }

    /// A bypassed write's row takes its `delete_after` from the stamp, carries `es-consensus`,
    /// and expires through the log like any other row. The tombstone that expiry leaves went
    /// through the log, so it carries no `es-consensus` and is announced as a delete that was not
    /// bypassed.
    #[test]
    fn a_bypassed_row_expires_through_the_log_without_the_header() {
        let db = store_with_bypassed_widgets(Some(100));
        let (response, stored) = store_bypassed_parts(&db, vec![upserted(10, 5, "five")]);
        assert_eq!(verdicts(&response.parts), vec![Outcome::Applied]);
        assert_eq!(stored.len(), 1);
        let row = widget(&db, 10).expect("row");
        assert_eq!(consensus_header(&row).as_deref(), Some("bypass"));
        assert_eq!(row.delete_after, Some(INGESTED_AT + 100));

        let (result, writes) = apply_announcing(
            &db,
            2,
            &bundle::encode(&widgets_chunk(INGESTED_AT + 101, 10)),
        );
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(writes, vec![expired(10, 5)]);
        let tombstone = stored_widget(&db, 10).expect("tombstone");
        assert_eq!(tombstone.headers, b"[]");
    }

    /// With a tombstone TTL of `null`, the tombstone that expiry leaves is kept forever: it has
    /// no `delete_after`.
    #[test]
    fn a_tombstone_left_by_expiry_with_a_null_tombstone_ttl_never_expires() {
        let db = store_with_widgets(Some(100));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);

        let (_, writes) = apply_announcing(
            &db,
            3,
            &bundle::encode(&widgets_chunk(INGESTED_AT + 101, 10)),
        );
        assert_eq!(writes, vec![expired(10, 5)]);
        let tombstone = stored_widget(&db, 10).expect("a tombstone");
        assert_eq!(tombstone.delete_after, None);
        assert_eq!(
            tombstone.deleted_by.as_deref(),
            Some(bundle::ES_TTL_TIME_CHECK)
        );
    }

    /// The tombstone that expiry leaves keeps the guard working: an upsert with a lower or equal
    /// source index is refused, and a higher one writes the row again.
    #[test]
    fn the_guard_holds_after_a_row_expires() {
        let db = store_with_widgets(Some(100));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        apply(
            &db,
            3,
            &bundle::encode(&widgets_chunk(INGESTED_AT + 101, 10)),
        );

        for (log_index, source_index) in [(4, 4), (5, 5)] {
            let (outcomes, writes) =
                apply_parts(&db, log_index, vec![upserted(10, source_index, "stale")]);
            assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
            assert_eq!(writes, vec![]);
            assert_eq!(widget(&db, 10), None);
        }

        let (_, writes) = apply_parts(&db, 6, vec![upserted(10, 6, "six")]);
        assert_eq!(writes.len(), 1);
        let row = widget(&db, 10).expect("row");
        assert_eq!(row.body, b"six");
        assert_eq!(row.deleted_by, None);
        assert_eq!(row.delete_after, Some(INGESTED_AT + 100));
    }

    /// The tombstone that expiry leaves guards deletes too: a delete with an equal source index
    /// changes nothing and is not announced, and a higher one replaces the deleter.
    #[test]
    fn a_delete_after_a_row_expires_is_guarded() {
        let db = store_with_widgets(Some(100));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        apply(
            &db,
            3,
            &bundle::encode(&widgets_chunk(INGESTED_AT + 101, 10)),
        );

        let (_, writes) = apply_parts(&db, 4, vec![deleted(10, 5)]);
        assert_eq!(writes, vec![]);
        assert_eq!(
            stored_widget(&db, 10)
                .expect("tombstone")
                .deleted_by
                .as_deref(),
            Some(bundle::ES_TTL_TIME_CHECK)
        );

        let (_, writes) = apply_parts(&db, 5, vec![deleted(10, 6)]);
        assert_eq!(writes.len(), 1);
        let tombstone = stored_widget(&db, 10).expect("tombstone");
        assert_eq!(tombstone.source_index, 6);
        assert_ne!(
            tombstone.deleted_by.as_deref(),
            Some(bundle::ES_TTL_TIME_CHECK)
        );
    }

    /// With a tombstone TTL of 0, expiry leaves no tombstone: the chunk deletes the row outright
    /// and still announces it as a delete. Nothing guards the entity afterwards, so a stale upsert
    /// writes it again.
    #[test]
    fn a_zero_tombstone_ttl_deletes_an_expired_row_outright() {
        let db = store_with_widgets_and_tombstone_ttl(Some(100), Some(0));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        let cutoff = INGESTED_AT + 101;

        let (_, writes) = apply_announcing(&db, 3, &bundle::encode(&widgets_chunk(cutoff, 10)));
        assert_eq!(writes, vec![expired(10, 5)]);
        assert_eq!(stored_widget(&db, 10), None);

        let (_, writes) = apply_parts(&db, 4, vec![upserted(10, 1, "stale")]);
        assert_eq!(writes.len(), 1);
        assert_eq!(widget(&db, 10).expect("row").body, b"stale");
    }

    /// With a tombstone TTL of 0, a delete that wins the guard removes the row outright and is
    /// announced, and one that loses it changes nothing. A delete of an entity with no row leaves
    /// nothing behind.
    #[test]
    fn a_zero_tombstone_ttl_makes_a_delete_remove_the_row_outright() {
        let db = store_with_widgets_and_tombstone_ttl(None, Some(0));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);

        let (_, writes) = apply_parts(&db, 3, vec![deleted(10, 5)]);
        assert_eq!(writes, vec![]);
        assert!(widget(&db, 10).is_some());

        let (outcomes, writes) = apply_parts(&db, 4, vec![deleted(10, 6), deleted(11, 1)]);
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 2]);
        assert!(
            matches!(
                &writes[..],
                [
                    ProjectionWrite::Deleted { id: first, source_index: 6, bypassed: false, .. },
                    ProjectionWrite::Deleted { id: second, source_index: 1, bypassed: false, .. },
                ] if *first == id(10) && *second == id(11)
            ),
            "{writes:?}"
        );
        assert_eq!(stored_widget(&db, 10), None);
        assert_eq!(stored_widget(&db, 11), None);
    }

    /// A projection TTL chunk must name its projection type.
    #[test]
    fn a_projection_chunk_without_a_projection_type_is_rejected() {
        let db = store_with_widgets(Some(100));
        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody {
                max_events: 10,
                projection_type: None,
            },
        );
        stamp_ingested(&mut chunk, (INGESTED_AT + 101).to_string());
        let (result, writes) = apply_announcing(&db, 2, &bundle::encode(&chunk));
        assert_eq!(writes, vec![]);
        match &result[0].outcome {
            Outcome::Rejected(reason) => {
                assert!(reason.contains("needs a projection_type"), "{reason}")
            }
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    /// Live rows and tombstones share one `(delete_after, id)` order and one bound.
    #[test]
    fn a_projection_chunk_takes_rows_and_tombstones_in_one_order() {
        let db = store_with_widgets_and_tombstone_ttl(Some(100), Some(10));
        // Row 10 expires at INGESTED_AT + 100, and the tombstone of 11 at INGESTED_AT + 10.
        apply_parts(&db, 2, vec![upserted(10, 5, "five"), deleted(11, 5)]);
        let cutoff = INGESTED_AT + 101;

        let (_, writes) = apply_announcing(&db, 3, &bundle::encode(&widgets_chunk(cutoff, 1)));
        assert_eq!(writes, vec![]);
        assert_eq!(stored_widget(&db, 11), None);
        assert!(widget(&db, 10).is_some());

        let (_, writes) = apply_announcing(&db, 4, &bundle::encode(&widgets_chunk(cutoff, 1)));
        assert_eq!(writes, vec![expired(10, 5)]);
        assert_eq!(widget(&db, 10), None);
    }

    /// An atomic entry that is rolled back takes the chunk's tombstones and its announcements
    /// with it.
    #[test]
    fn a_rolled_back_projection_chunk_announces_nothing() {
        let db = store_with_widgets(Some(100));
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);

        let mut chunk = widgets_chunk(INGESTED_AT + 101, 10);
        chunk.parts.push(rejectable_part());
        let (outcomes, writes) = apply_announcing(&db, 3, &bundle::encode(&chunk));
        assert!(
            outcomes.iter().all(|o| rejected(&o.outcome)),
            "{outcomes:?}"
        );
        assert_eq!(writes, vec![]);
        assert_eq!(widget(&db, 10).expect("row").body, b"five");
    }

    /// Gate 1 requires a UUID `es-deleted-by` on a delete, but `apply()` must still map a missing
    /// one to a verdict.
    #[test]
    fn a_delete_without_deleted_by_is_rejected() {
        let db = store_with_widgets(None);
        apply_parts(&db, 2, vec![upserted(10, 5, "five")]);
        let mut part = upserted(10, 6, "");
        part.headers
            .set(bundle::ES_EVENT_KIND, topic::PROJECTION_ENTRY_DELETED);
        let (outcomes, writes) = apply_parts(&db, 3, vec![part]);
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
        assert_eq!(writes, vec![]);
        assert!(widget(&db, 10).is_some());
    }

    /// A projection write needs a topic that is a projection type other than the registry.
    #[test]
    fn a_projection_write_to_a_topic_that_is_not_a_projection_type_is_rejected() {
        let db = store_with_widgets(None);
        let events_before = stored(&db);
        for topic in ["orders", "undeclared", topic::REGISTRY_TYPE] {
            for kind in [
                topic::PROJECTION_ENTRY_UPSERTED,
                topic::PROJECTION_ENTRY_DELETED,
            ] {
                let (outcomes, writes) =
                    apply_parts(&db, 2, vec![projection_entry(kind, topic, 10, 1, "{}")]);
                assert!(rejected(&outcomes[0].outcome), "{topic} {kind}");
                assert_eq!(writes, vec![]);
            }
        }
        assert_eq!(stored(&db), events_before);
        assert_eq!(registry_row(&db, "undeclared"), None);

        // Without a registry, no topic is a projection type.
        let db = store();
        let (outcomes, _) = apply_parts(&db, 1, vec![upserted(10, 1, "{}")]);
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
    }

    /// Gate 1 requires a valid `es-source-index`, but `apply()` must still map a missing or
    /// malformed one to a verdict.
    #[test]
    fn a_projection_write_with_a_missing_or_malformed_source_index_is_rejected() {
        let db = store_with_widgets(None);
        for source_index in [None, Some("-1")] {
            let mut part = upserted(10, 1, "{}");
            let mut headers = Headers::new();
            for (name, value) in part.headers.iter() {
                if name != bundle::ES_SOURCE_INDEX {
                    headers.push(name.to_string(), value.to_string());
                }
            }
            if let Some(value) = source_index {
                headers.push(bundle::ES_SOURCE_INDEX, value);
            }
            part.headers = headers;
            let (outcomes, _) = apply_parts(&db, 2, vec![part]);
            assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
            assert_eq!(widget(&db, 10), None);
        }
    }

    /// A projection type takes only projection writes; an ordinary event to it is not stored.
    #[test]
    fn an_ordinary_event_to_a_projection_type_is_rejected() {
        let db = store_with_widgets(None);
        let events_before = stored(&db);
        let (outcomes, _) = apply_parts(&db, 2, vec![event(&id(10), "widgets", "plain")]);
        assert!(rejected(&outcomes[0].outcome), "{outcomes:?}");
        assert_eq!(stored(&db), events_before);
        assert_eq!(widget(&db, 10), None);
    }

    /// The row expires at the entry's ingestion stamp plus the type's TTL. The governing TTL is
    /// the event window's, and does not apply.
    #[test]
    fn an_upserted_row_takes_its_types_ttl() {
        let db = store_with_widgets(Some(60_000));
        apply_announcing(
            &db,
            2,
            &stamped(non_atomic(vec![upserted(10, 1, "{}")]), Some(1_000)),
        );
        assert_eq!(
            widget(&db, 10).expect("row").delete_after,
            Some(INGESTED_AT + 60_000)
        );
    }

    /// An atomic rollback takes the row with it, and announces nothing.
    #[test]
    fn an_atomic_rollback_undoes_and_does_not_announce_projection_writes() {
        let db = store_with_widgets(None);
        let (outcomes, writes) = apply_announcing(
            &db,
            2,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![upserted(10, 1, "{}"), rejectable_part()],
                ),
                None,
            ),
        );
        assert!(
            outcomes.iter().all(|o| rejected(&o.outcome)),
            "{outcomes:?}"
        );
        assert_eq!(writes, vec![]);
        assert_eq!(widget(&db, 10), None);
    }

    /// The registry is a projection type, so its writes are announced too: `topic.created`,
    /// `topic.changed`, and the row that a publish to an unknown topic creates.
    #[test]
    fn registry_writes_are_announced() {
        let db = store_with_registry();
        let (outcomes, writes) = apply_parts(
            &db,
            2,
            vec![
                created(1, "widgets", true, None),
                changed(2, "widgets", Some(5_000)),
                event(&id(3), "orders", "first"),
            ],
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 3]);
        let announced: Vec<(String, u64)> = writes
            .iter()
            .map(|write| match write {
                ProjectionWrite::Upserted {
                    projection_type,
                    row,
                } => {
                    assert!(projection_type.is_registry(), "{write:?}");
                    (row.id.clone(), row.source_index)
                }
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            announced,
            vec![
                ("widgets".to_string(), 2),
                ("widgets".to_string(), 2),
                ("orders".to_string(), 2),
            ]
        );
    }

    // --- event tombstones ---

    /// A store with the registry and the plain topic `orders`, declared at log index 1 with
    /// `ttl` and `tombstone_ttl`.
    fn store_with_orders(ttl: Option<i64>, tombstone_ttl: Option<i64>) -> Handle {
        let db = store();
        let mut parts = bootstrap();
        parts.push(control(
            1,
            topic::TOPIC_CREATED,
            serde_json::json!({
                "name": "orders",
                "ttl": ttl_json(ttl),
                "tombstoneTtl": ttl_json(tombstone_ttl),
            }),
        ));
        let outcomes = apply(&db, 1, &stamped(Bundle::new(Headers::new(), parts), None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 3]);
        db
    }

    /// Every `es_events` row in `orders`, tombstones included, in position order.
    fn orders_rows(db: &Handle) -> Vec<EventRow> {
        event_store::read_page(
            &db.blocking_read().expect("read guard"),
            event_store::EVENTS_TABLE,
            None,
            u64::MAX,
        )
        .expect("read rows")
        .into_iter()
        .filter(|row| row.topic == "orders")
        .collect()
    }

    /// Step 1 turns an expired event into a tombstone: it keeps its id, position, topic, kind and
    /// ingestion stamp, is deleted by the TTL time check, and expires at the cutoff plus the
    /// topic's tombstone TTL. Its bytes are shredded, its headers cleared and its link edges
    /// deleted, while its bundle row stays. Every read skips it, and dedup still refuses its id.
    #[test]
    fn an_expired_event_becomes_a_tombstone_that_readers_skip_and_dedup_still_sees() {
        let db = store_with_orders(Some(100), Some(5_000));
        let target = id(10);
        let message = stamped(
            non_atomic(vec![
                event(&target, "orders", "expires"),
                with_link(event(&id(11), "other", "links to it"), "cause", &target),
            ]),
            None,
        );
        apply(&db, 2, &message);
        assert_eq!(edge_count(&db), 1);
        let [expiring, linking] = spans(&message)[..] else {
            panic!("two parts");
        };

        let cutoff = INGESTED_AT + 101;
        ttl_chunk(&db, 3, cutoff);

        let empty_headers = serde_json::to_vec(&Headers::new()).expect("headers");
        assert_eq!(
            orders_rows(&db),
            vec![EventRow {
                id: target.clone(),
                log_index: 2,
                part: 0,
                topic: "orders".to_string(),
                event_kind: "test.happened".to_string(),
                headers: empty_headers,
                span: expiring,
                ingested_at: INGESTED_AT,
                delete_after: Some(cutoff + 5_000),
                deleted_by: Some(bundle::ES_TTL_TIME_CHECK.to_string()),
            }]
        );
        assert_eq!(edge_count(&db), 0);
        let row = bundle_row(&db, 2).expect("the tombstone and its neighbour keep the row");
        assert!(shredded(&row.bytes[expiring.range()]));
        assert_eq!(row.bytes[linking.range()], message[linking.range()]);

        let conn = db.blocking_read().expect("read guard");
        assert!(event_store::read_all(&conn)
            .expect("read all")
            .iter()
            .all(|event| event.id != target));
        assert_eq!(
            event_store::read_one(&conn, "orders", &target).expect("read one"),
            None
        );
        assert_eq!(
            event_store::read_by_id(&conn, &target).expect("read by id"),
            None
        );
        assert_eq!(
            event_store::read_range(&conn, "orders", &event_store::EventRange::default())
                .expect("read range"),
            vec![]
        );
        assert_eq!(
            event_store::read_after(&conn, Some("orders"), None, 10).expect("read after"),
            vec![]
        );
        assert_eq!(
            event_store::count_after(&conn, Some("orders"), None, 10).expect("count after"),
            0
        );
        drop(conn);

        let again = apply(
            &db,
            4,
            &stamped(Bundle::single(event(&target, "orders", "again")), None),
        );
        assert_eq!(verdicts(&again), vec![Outcome::Duplicate]);
    }

    /// A new event cannot link to a tombstone.
    #[test]
    fn a_link_to_a_tombstone_is_skipped() {
        let db = store_with_orders(Some(100), Some(5_000));
        let target = id(10);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&target, "orders", "expires")), None),
        );
        ttl_chunk(&db, 3, INGESTED_AT + 101);

        let source = with_link(event(&id(11), "other", "too late"), "cause", &target);
        let result = apply(&db, 4, &stamped(Bundle::single(source), None));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(edge_count(&db), 0);
    }

    /// Step 1 also deletes the edges that an expired event is the source of, so that the live
    /// event it linked to no longer finds the tombstone among its linking events.
    #[test]
    fn a_tombstone_loses_the_links_it_made() {
        let db = store_with_orders(Some(100), Some(5_000));
        let target = id(11);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&target, "other", "stays")), None),
        );
        apply(
            &db,
            3,
            &stamped(
                Bundle::single(with_link(
                    event(&id(10), "orders", "expires"),
                    "cause",
                    &target,
                )),
                None,
            ),
        );
        assert_eq!(edge_count(&db), 1);

        ttl_chunk(&db, 4, INGESTED_AT + 101);

        assert_eq!(orders_rows(&db).len(), 1, "the tombstone");
        assert_eq!(edge_count(&db), 0);
        let conn = db.blocking_read().expect("read guard");
        assert!(event_store::links_to(&conn, &target, None)
            .expect("links to")
            .is_empty());
    }

    /// Step 2: a chunk past the tombstone's `delete_after` deletes it, and then the bundle row that
    /// nothing points into. Only then is the id free to arrive again.
    #[test]
    fn a_later_chunk_deletes_the_tombstone_and_then_its_bundle() {
        let db = store_with_orders(Some(100), Some(5_000));
        let target = id(10);
        let resubmit = || stamped(Bundle::single(event(&target, "orders", "again")), None);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&target, "orders", "expires")), None),
        );
        let cutoff = INGESTED_AT + 101;
        ttl_chunk(&db, 3, cutoff);

        ttl_chunk(&db, 4, cutoff + 5_000);
        assert_eq!(
            orders_rows(&db).len(),
            1,
            "a tombstone at the cutoff survives"
        );
        assert!(bundle_row(&db, 2).is_some());
        assert_eq!(
            verdicts(&apply(&db, 5, &resubmit())),
            vec![Outcome::Duplicate]
        );

        ttl_chunk(&db, 6, cutoff + 5_001);
        assert_eq!(orders_rows(&db), vec![]);
        assert!(bundle_row(&db, 2).is_none());

        assert_eq!(
            verdicts(&apply(&db, 7, &resubmit())),
            vec![Outcome::Applied]
        );
        assert_eq!(stored(&db).last().expect("stored").body, b"again");
    }

    /// With a tombstone TTL of 0, step 1 deletes the expired event outright, with its bundle row,
    /// and leaves nothing for dedup.
    #[test]
    fn a_zero_tombstone_ttl_deletes_an_expired_event_outright() {
        let db = store_with_orders(Some(100), Some(0));
        let target = id(10);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&target, "orders", "expires")), None),
        );

        ttl_chunk(&db, 3, INGESTED_AT + 101);

        assert_eq!(orders_rows(&db), vec![]);
        assert!(bundle_row(&db, 2).is_none());
        let again = apply(
            &db,
            4,
            &stamped(Bundle::single(event(&target, "orders", "again")), None),
        );
        assert_eq!(verdicts(&again), vec![Outcome::Applied]);
    }

    /// A topic's TTLs may be `null`: an event that only the topic would expire never expires, and
    /// an event that `es-ttl` expires leaves a tombstone that is never deleted.
    #[test]
    fn null_ttls_never_expire() {
        let db = store_with_orders(None, None);
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    event(&id(10), "orders", "kept"),
                    with_ttl(event(&id(11), "orders", "expires"), 100),
                ]),
                None,
            ),
        );

        ttl_chunk(&db, 3, INGESTED_AT + 101);

        let rows = orders_rows(&db);
        let shape: Vec<_> = rows
            .iter()
            .map(|row| (row.id.as_str(), row.delete_after, row.deleted_by.is_some()))
            .collect();
        assert_eq!(
            shape,
            vec![
                (id(10).as_str(), None, false),
                (id(11).as_str(), None, true),
            ]
        );
        assert_eq!(
            probe(&db, event_store::EVENTS_TABLE, i64::MAX),
            event_store::Probe::Quiet
        );
    }

    /// Live events and tombstones share one `(delete_after, id)` order and one bound, and are
    /// picked before anything changes.
    #[test]
    fn an_events_chunk_takes_live_events_and_tombstones_in_one_order() {
        let db = store_with_orders(Some(100), Some(10));
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    with_ttl(event(&id(10), "orders", "first"), 50),
                    event(&id(11), "orders", "second"),
                ]),
                None,
            ),
        );
        // Event 10 becomes a tombstone that expires at INGESTED_AT + 61, before event 11 at + 100.
        ttl_chunk(&db, 3, INGESTED_AT + 51);
        let tombstoned = |db: &Handle| -> Vec<(String, bool)> {
            orders_rows(db)
                .into_iter()
                .map(|row| (row.id, row.deleted_by.is_some()))
                .collect()
        };
        assert_eq!(tombstoned(&db), vec![(id(10), true), (id(11), false)]);

        bounded_ttl_chunk(&db, 4, INGESTED_AT + 101, 1);
        assert_eq!(tombstoned(&db), vec![(id(11), false)]);

        bounded_ttl_chunk(&db, 5, INGESTED_AT + 101, 1);
        assert_eq!(tombstoned(&db), vec![(id(11), true)]);
    }

    /// A tombstoned root is not a member of its chain: its purge completes with zero and leaves
    /// the tombstone to its own TTL.
    #[test]
    fn a_purge_whose_root_is_a_tombstone_completes_with_zero() {
        let db = store_with_orders(Some(100), Some(5_000));
        let root = id(10);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&root, "orders", "expires")), None),
        );
        ttl_chunk(&db, 3, INGESTED_AT + 101);
        let request = id(50);
        apply(&db, 4, &evict_request(&request, &root, "physical"));

        assert_eq!(
            evict_chunk(&db, 5, &request, &root, "physical", 10),
            vec![Outcome::Applied]
        );

        assert_eq!(purges(&db), vec![]);
        assert_eq!(
            tallies(&db),
            vec![(
                evict::EVENTS_EVICT_COMPLETED.to_string(),
                (5, 2),
                evict::EvictTallyBody::new(&request, 0)
            )]
        );
        assert_eq!(orders_rows(&db).len(), 1);
    }

    /// A request that expires into a tombstone partway through its purge loses the edges from
    /// its progress events, and a later progress event gets none, so the completion total counts
    /// no progress, as when the request is deleted outright (`a_purge_outlives_its_request`).
    #[test]
    fn a_purge_whose_request_becomes_a_tombstone_counts_no_progress() {
        let db = store_with_orders(Some(100), Some(5_000));
        let root = id(2);
        apply(
            &db,
            2,
            &stamped(Bundle::single(event(&root, "alpha", "R")), None),
        );
        apply(
            &db,
            3,
            &stamped(
                Bundle::single(with_link(event(&id(3), "alpha", "A"), "physical", &root)),
                None,
            ),
        );
        apply(
            &db,
            4,
            &stamped(
                Bundle::single(with_link(event(&id(4), "alpha", "B"), "physical", &id(3))),
                None,
            ),
        );
        let request = id(50);
        let mut request_part = evict_request_part(&request, &root, "physical");
        request_part.headers.set(bundle::ES_TOPIC, "orders");
        apply(&db, 5, &stamped(Bundle::single(request_part), None));

        evict_chunk(&db, 6, &request, &root, "physical", 1);
        ttl_chunk(&db, 7, INGESTED_AT + 101);
        assert_eq!(
            orders_rows(&db)[0].deleted_by.as_deref(),
            Some(bundle::ES_TTL_TIME_CHECK),
            "the request is a tombstone"
        );
        evict_chunk(&db, 8, &request, &root, "physical", 10);

        assert_eq!(purges(&db), vec![]);
        assert_eq!(
            tallies(&db),
            vec![
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (6, 1),
                    evict::EvictTallyBody::new(&request, 1)
                ),
                (
                    evict::EVENTS_EVICT_PROGRESS.to_string(),
                    (8, 1),
                    evict::EvictTallyBody::new(&request, 2)
                ),
                (
                    evict::EVENTS_EVICT_COMPLETED.to_string(),
                    (8, 2),
                    evict::EvictTallyBody::new(&request, 0)
                ),
            ]
        );
    }

    // --- TTL recalculation ---

    /// [`stamped`], with `ingested_at` as the ingestion stamp.
    fn stamped_at(mut bundle: Bundle, ingested_at: i64, governing_ttl: Option<i64>) -> Vec<u8> {
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, ingested_at.to_string());
        bundle
            .headers
            .set(bundle::ES_GOVERNING_TTL, ttl_text(governing_ttl));
        bundle::encode(&bundle)
    }

    /// A `topic.changed` of `name` to `ttl`, with `recalculate_existing` and the other fields of
    /// `extra`.
    fn recalculating(
        n: u8,
        name: &str,
        ttl: Option<i64>,
        recalculate_existing: serde_json::Value,
        extra: serde_json::Value,
    ) -> Part<'static> {
        let mut body = serde_json::json!({
            "name": name,
            "ttl": ttl_json(ttl),
            "recalculateExisting": recalculate_existing,
        });
        if let serde_json::Value::Object(extra) = extra {
            body.as_object_mut().expect("an object").extend(extra);
        }
        control(n, topic::TOPIC_CHANGED, body)
    }

    /// Applies one `topic.ttl_recalc_chunk` for the recalculation at `(recalc_log_index, 0)` as
    /// the entry at `log_index`, under `governing_ttl`.
    fn recalc_chunk(
        db: &Handle,
        log_index: u64,
        recalc_log_index: u64,
        max_rows: u64,
        governing_ttl: Option<i64>,
    ) -> Vec<PartOutcome> {
        recalc_chunk_at(
            db,
            log_index,
            (recalc_log_index, 0),
            max_rows,
            governing_ttl,
        )
    }

    /// [`recalc_chunk`], for the recalculation at `(recalc_log_index, recalc_part)`.
    fn recalc_chunk_at(
        db: &Handle,
        log_index: u64,
        (recalc_log_index, recalc_part): (u64, u32),
        max_rows: u64,
        governing_ttl: Option<i64>,
    ) -> Vec<PartOutcome> {
        let chunk = ttl::recalc_chunk_bundle(
            GroupId::nil(),
            &ttl::TtlRecalcChunkBody {
                recalc_log_index,
                recalc_part,
                max_rows,
            },
        );
        apply(db, log_index, &stamped(chunk, governing_ttl))
    }

    fn recalcs(db: &Handle) -> Vec<OngoingRecalc> {
        event_store::read_recalcs(&db.blocking_read().expect("read guard")).expect("read recalcs")
    }

    fn delete_after_of(db: &Handle, n: u8) -> Option<i64> {
        stored(db)
            .into_iter()
            .find(|e| e.id == id(n))
            .expect("stored")
            .delete_after
    }

    /// The `topic.ttl_recalc_completed` events stored so far, with their positions.
    fn recalc_completions(db: &Handle) -> Vec<((u64, u32), ttl::TtlRecalcCompletedBody)> {
        stored(db)
            .into_iter()
            .filter(|e| e.event_kind == ttl::TOPIC_TTL_RECALC_COMPLETED)
            .map(|e| {
                assert_eq!(e.topic, group_topic());
                (
                    (e.log_index, e.part),
                    ttl::TtlRecalcCompletedBody::decode(&e.body).expect("a completion body"),
                )
            })
            .collect()
    }

    /// Relative mode recomputes each event from its own `ingested_at` and `es-ttl`, the new topic
    /// TTL, and the governing TTL stamped on the chunk's entry. The bound is the `topic.changed`'s
    /// own position: events from earlier parts of its entry are recalculated, and events at or
    /// after it, later parts of the same entry included, are left alone. The chunk that finds
    /// fewer events than its bound completes the recalculation.
    ///
    /// The events after the change were ingested under a governing TTL of 1_500, so they would
    /// recompute to a different value under the chunk's, which has none. The first chunk has no
    /// governing TTL, so the topic TTL decides; a second recalculation's chunk runs under a
    /// governing TTL of 2_000, which caps it.
    #[test]
    fn a_relative_recalculation_respects_es_ttl_and_the_governing_ttl() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![created(1, "metrics", false, Some(1_000))]),
                None,
            ),
        );
        apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![
                    with_ttl(event(&id(10), "metrics", "longer es-ttl"), 5_000),
                    with_ttl(event(&id(11), "metrics", "shorter es-ttl"), 500),
                    event(&id(12), "metrics", "no es-ttl"),
                    event(&id(19), "orders", "another topic"),
                ]),
                None,
            ),
        );
        let outcomes = apply(
            &db,
            4,
            &stamped(
                non_atomic(vec![
                    event(&id(13), "metrics", "earlier in the change's own entry"),
                    recalculating(
                        15,
                        "metrics",
                        Some(3_000),
                        serde_json::json!({ "mode": "relative" }),
                        serde_json::json!({}),
                    ),
                    with_ttl(event(&id(16), "metrics", "later in that entry"), 10_000),
                ]),
                Some(1_500),
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied; 3]);
        assert_eq!(
            recalcs(&db),
            vec![OngoingRecalc {
                log_index: 4,
                part: 1,
                request_id: id(15),
                topic: "metrics".to_string(),
                target: RecalcTarget::Relative {
                    ttl: ms(3_000),
                    tombstone_ttl: None,
                },
                cursor: RecalcCursor::Events(None),
            }]
        );
        apply(
            &db,
            5,
            &stamped(
                non_atomic(vec![with_ttl(event(&id(14), "metrics", "after"), 10_000)]),
                Some(1_500),
            ),
        );
        assert_eq!(delete_after_of(&db, 13), Some(INGESTED_AT + 1_000));
        assert_eq!(delete_after_of(&db, 14), Some(INGESTED_AT + 1_500));
        assert_eq!(delete_after_of(&db, 16), Some(INGESTED_AT + 1_500));
        let orders_before = delete_after_of(&db, 19);

        let chunk = ttl::recalc_chunk_bundle(
            GroupId::nil(),
            &ttl::TtlRecalcChunkBody {
                recalc_log_index: 4,
                recalc_part: 1,
                max_rows: 10,
            },
        );
        let outcomes = apply(&db, 6, &stamped(chunk, None));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(!outcomes[0].stored);

        assert_eq!(delete_after_of(&db, 10), Some(INGESTED_AT + 3_000));
        assert_eq!(delete_after_of(&db, 11), Some(INGESTED_AT + 500));
        assert_eq!(delete_after_of(&db, 12), Some(INGESTED_AT + 3_000));
        assert_eq!(
            delete_after_of(&db, 13),
            Some(INGESTED_AT + 3_000),
            "an earlier part of the topic.changed entry is recalculated"
        );
        assert_eq!(
            delete_after_of(&db, 16),
            Some(INGESTED_AT + 1_500),
            "a later part of the topic.changed entry is left alone"
        );
        assert_eq!(
            delete_after_of(&db, 14),
            Some(INGESTED_AT + 1_500),
            "an event after the topic.changed is left alone"
        );
        assert_eq!(delete_after_of(&db, 19), orders_before);

        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(
            recalc_completions(&db),
            vec![(
                (6, 1),
                ttl::TtlRecalcCompletedBody {
                    request: id(15),
                    name: "metrics".to_string(),
                    recalc_log_index: 4,
                    recalc_part: 1,
                }
            )]
        );
        let linked: Vec<String> = event_store::links_to(
            &db.blocking_read().expect("read guard"),
            &id(15),
            Some(evict::TALLY_LINK),
        )
        .expect("links_to")
        .into_iter()
        .map(|(_, event)| event.id)
        .collect();
        assert_eq!(linked, vec![evict::synthesized_id(6, 1)]);

        // The governing TTL of the chunk's own entry caps the recomputed value.
        apply(
            &db,
            7,
            &stamped(
                non_atomic(vec![recalculating(
                    17,
                    "metrics",
                    Some(3_000),
                    serde_json::json!({ "mode": "relative" }),
                    serde_json::json!({}),
                )]),
                None,
            ),
        );
        recalc_chunk(&db, 8, 7, 10, Some(2_000));
        assert_eq!(delete_after_of(&db, 10), Some(INGESTED_AT + 2_000));
        assert_eq!(delete_after_of(&db, 11), Some(INGESTED_AT + 500));
        assert_eq!(delete_after_of(&db, 12), Some(INGESTED_AT + 2_000));
        assert_eq!(delete_after_of(&db, 14), Some(INGESTED_AT + 2_000));
        assert_eq!(recalcs(&db), vec![]);
    }

    /// A relative recalculation to a `null` TTL leaves an event with `es-ttl: null`, under no
    /// governing TTL, with no `delete_after`.
    #[test]
    fn a_relative_recalculation_to_a_null_ttl_leaves_no_delete_after() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    created(1, "metrics", false, Some(1_000)),
                    event(&id(10), "metrics", "e"),
                    with_ttl(event(&id(11), "metrics", "own es-ttl"), 500),
                ]),
                None,
            ),
        );
        assert_eq!(delete_after_of(&db, 10), Some(INGESTED_AT + 1_000));
        assert_eq!(delete_after_of(&db, 11), Some(INGESTED_AT + 500));
        apply(
            &db,
            3,
            &stamped(
                non_atomic(vec![recalculating(
                    15,
                    "metrics",
                    None,
                    serde_json::json!({ "mode": "relative" }),
                    serde_json::json!({}),
                )]),
                None,
            ),
        );
        recalc_chunk(&db, 4, 3, 10, None);
        assert_eq!(delete_after_of(&db, 10), None);
        assert_eq!(
            delete_after_of(&db, 11),
            Some(INGESTED_AT + 500),
            "an event's own es-ttl still applies under the largest topic TTL"
        );
        assert_eq!(recalcs(&db), vec![]);
    }

    /// The recalculation row is written in the `topic.changed`'s savepoint, so an atomic
    /// rollback takes it, and the registry change, with the event.
    #[test]
    fn an_atomic_rollback_takes_the_recalculation_row_with_the_change() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![created(1, "metrics", false, Some(1_000))]),
                None,
            ),
        );
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    recalculating(
                        15,
                        "metrics",
                        Some(3_000),
                        serde_json::json!({ "mode": "relative" }),
                        serde_json::json!({}),
                    ),
                    rejectable_part(),
                ],
            ),
            None,
        );
        let outcomes = apply(&db, 3, &message);
        assert!(
            outcomes.iter().all(|o| rejected(&o.outcome)),
            "{outcomes:?}"
        );
        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(registry_row(&db, "metrics").expect("row").ttl, ms(1_000));
    }

    /// Absolute mode sets `deleteAfter` on every event, capped by each event's own
    /// `ingested_at` plus the governing TTL of the chunk's entry.
    #[test]
    fn an_absolute_recalculation_is_capped_by_the_governing_ttl() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(non_atomic(vec![created(1, "orders", false, None)]), None),
        );
        apply(
            &db,
            3,
            &stamped_at(
                non_atomic(vec![event(&id(10), "orders", "early")]),
                INGESTED_AT,
                None,
            ),
        );
        apply(
            &db,
            4,
            &stamped_at(
                non_atomic(vec![event(&id(11), "orders", "late")]),
                INGESTED_AT + 45_000,
                None,
            ),
        );
        assert_eq!(delete_after_of(&db, 10), None);
        let outcomes = apply(
            &db,
            5,
            &stamped(
                non_atomic(vec![recalculating(
                    15,
                    "orders",
                    None,
                    serde_json::json!({ "mode": "absolute", "deleteAfter": INGESTED_AT + 50_000 }),
                    serde_json::json!({}),
                )]),
                None,
            ),
        );
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);

        recalc_chunk(&db, 6, 5, 10, Some(10_000));
        assert_eq!(delete_after_of(&db, 10), Some(INGESTED_AT + 10_000));
        assert_eq!(delete_after_of(&db, 11), Some(INGESTED_AT + 50_000));
        assert_eq!(recalcs(&db), vec![]);
    }

    /// A recalculation larger than one chunk moves its cursor chunk by chunk, and only the chunk
    /// that finds fewer rows than its bound completes it.
    ///
    /// The events span two entries, so the second chunk resumes in a later entry at a part number
    /// below the cursor's: a cursor clause that compared parts across entries would skip them.
    #[test]
    fn a_recalculation_advances_its_cursor_across_chunks() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(non_atomic(vec![created(1, "orders", false, None)]), None),
        );
        apply(
            &db,
            3,
            &stamped(
                non_atomic((10..12).map(|n| event(&id(n), "orders", "e")).collect()),
                None,
            ),
        );
        apply(
            &db,
            4,
            &stamped(
                non_atomic((12..15).map(|n| event(&id(n), "orders", "e")).collect()),
                None,
            ),
        );
        apply(
            &db,
            5,
            &stamped(
                non_atomic(vec![recalculating(
                    15,
                    "orders",
                    None,
                    serde_json::json!({ "mode": "absolute", "deleteAfter": 7 }),
                    serde_json::json!({}),
                )]),
                None,
            ),
        );
        let changed = |db: &Handle| {
            (10..15)
                .filter(|&n| delete_after_of(db, n) == Some(7))
                .count()
        };

        recalc_chunk(&db, 6, 5, 2, None);
        assert_eq!(changed(&db), 2);
        assert_eq!(recalcs(&db)[0].cursor, RecalcCursor::Events(Some((3, 1))));
        assert_eq!(recalc_completions(&db), vec![]);

        recalc_chunk(&db, 7, 5, 2, None);
        assert_eq!(changed(&db), 4);
        assert_eq!(recalcs(&db)[0].cursor, RecalcCursor::Events(Some((4, 1))));
        assert_eq!(recalc_completions(&db), vec![]);

        recalc_chunk(&db, 8, 5, 2, None);
        assert_eq!(changed(&db), 5);
        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(recalc_completions(&db).len(), 1);
    }

    /// A chunk whose recalculation is not recorded, because it has finished or never existed, is
    /// applied and changes nothing.
    #[test]
    fn a_stale_recalculation_chunk_is_a_no_op() {
        let db = store_with_registry();
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    created(1, "orders", false, None),
                    event(&id(10), "orders", "e"),
                ]),
                None,
            ),
        );
        let before = stored(&db);
        let outcomes = recalc_chunk(&db, 3, 2, 10, Some(1));
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert!(!outcomes[0].stored);
        assert_eq!(stored(&db), before);
        assert_eq!(recalcs(&db), vec![]);
    }

    /// `tombstonePurgeAfter` needs a projection type, and the registry has no TTL to
    /// recalculate. A rejected `topic.changed` records no recalculation, and neither does a
    /// duplicate.
    #[test]
    fn a_recalculation_that_does_not_apply_records_nothing() {
        let db = store_with_widgets(None);
        let outcomes = apply_parts(
            &db,
            2,
            vec![
                recalculating(
                    15,
                    "orders",
                    None,
                    serde_json::json!({ "mode": "absolute", "tombstonePurgeAfter": 1 }),
                    serde_json::json!({}),
                ),
                recalculating(
                    16,
                    topic::REGISTRY_TYPE,
                    None,
                    serde_json::json!({ "mode": "relative" }),
                    serde_json::json!({}),
                ),
            ],
        )
        .0;
        assert!(
            outcomes.iter().all(|o| rejected(&o.outcome)),
            "{outcomes:?}"
        );
        assert_eq!(recalcs(&db), vec![]);

        let relative = || {
            recalculating(
                17,
                "orders",
                None,
                serde_json::json!({ "mode": "relative" }),
                serde_json::json!({}),
            )
        };
        apply_parts(&db, 3, vec![relative()]);
        let outcomes = apply_parts(&db, 4, vec![relative()]).0;
        assert_eq!(verdicts(&outcomes), vec![Outcome::Duplicate]);
        assert_eq!(recalcs(&db).len(), 1);
    }

    /// Every projection write records the entry that made it: an upsert, a delete, and the
    /// tombstone that the TTL time check leaves.
    #[test]
    fn projection_rows_record_the_entry_that_wrote_them() {
        let db = store_with_widgets_and_tombstone_ttl(Some(100), None);
        apply_announcing(
            &db,
            2,
            &stamped_at(non_atomic(vec![upserted(10, 1, "{}")]), 5_000, None),
        );
        apply_announcing(
            &db,
            3,
            &stamped_at(
                non_atomic(vec![upserted(11, 1, "{}"), deleted(11, 2)]),
                6_000,
                None,
            ),
        );
        let row = stored_widget(&db, 10).expect("row");
        assert_eq!(
            (row.upserted_at, row.upserted_log_index, row.upserted_part),
            (5_000, 2, 0)
        );
        let tombstone = stored_widget(&db, 11).expect("tombstone");
        assert_eq!(
            (
                tombstone.upserted_at,
                tombstone.upserted_log_index,
                tombstone.upserted_part
            ),
            (6_000, 3, 1)
        );

        apply(&db, 4, &bundle::encode(&widgets_chunk(7_000, 10)));
        let tombstone = stored_widget(&db, 10).expect("expired");
        assert!(tombstone.deleted_by.is_some());
        assert_eq!(
            (tombstone.upserted_at, tombstone.upserted_log_index),
            (7_000, 4)
        );
    }

    /// Relative mode recomputes a live row from its `upserted_at` and the new TTL, and a
    /// tombstone from its `upserted_at` and the new tombstone TTL. Neither is capped by the
    /// governing TTL.
    #[test]
    fn a_relative_recalculation_recomputes_projection_rows_and_tombstones() {
        let db = store_with_widgets_and_tombstone_ttl(Some(60_000), Some(5_000));
        apply_announcing(
            &db,
            2,
            &stamped_at(
                non_atomic(vec![upserted(10, 1, "{}"), upserted(11, 1, "{}")]),
                INGESTED_AT,
                None,
            ),
        );
        apply_announcing(
            &db,
            3,
            &stamped_at(non_atomic(vec![deleted(11, 2)]), INGESTED_AT + 1_000, None),
        );
        let outcomes = apply_parts(
            &db,
            4,
            vec![recalculating(
                15,
                "widgets",
                Some(10_000),
                serde_json::json!({ "mode": "relative" }),
                serde_json::json!({ "tombstoneTtl": "PT2S" }),
            )],
        )
        .0;
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        assert_eq!(
            recalcs(&db)[0].target,
            RecalcTarget::Relative {
                ttl: ms(10_000),
                tombstone_ttl: ms(2_000),
            }
        );

        recalc_chunk(&db, 5, 4, 10, Some(1));
        assert_eq!(
            stored_widget(&db, 10).expect("row").delete_after,
            Some(INGESTED_AT + 10_000)
        );
        assert_eq!(
            stored_widget(&db, 11).expect("tombstone").delete_after,
            Some(INGESTED_AT + 1_000 + 2_000)
        );
        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(recalc_completions(&db).len(), 1);
    }

    /// A relative recalculation whose body has no `tombstoneTtl` keeps the type's current
    /// tombstone TTL, and recomputes tombstones from it.
    ///
    /// The tombstone is written under a tombstone TTL of 5_000, and a plain `topic.changed` then
    /// raises it to 7_000 without touching the tombstone, so only the recalculation can move it.
    #[test]
    fn a_relative_recalculation_keeps_the_current_tombstone_ttl() {
        let db = store_with_widgets_and_tombstone_ttl(Some(60_000), Some(5_000));
        apply_parts(&db, 2, vec![upserted(10, 1, "{}")]);
        apply_announcing(
            &db,
            3,
            &stamped_at(non_atomic(vec![deleted(10, 2)]), INGESTED_AT + 1_000, None),
        );
        apply_parts(
            &db,
            4,
            vec![control(
                14,
                topic::TOPIC_CHANGED,
                serde_json::json!({
                    "name": "widgets",
                    "ttl": "PT1M",
                    "tombstoneTtl": "PT7S",
                }),
            )],
        );
        assert_eq!(
            stored_widget(&db, 10).expect("tombstone").delete_after,
            Some(INGESTED_AT + 1_000 + 5_000),
            "a plain topic.changed leaves the tombstone alone"
        );
        apply_parts(
            &db,
            5,
            vec![recalculating(
                15,
                "widgets",
                Some(10_000),
                serde_json::json!({ "mode": "relative" }),
                serde_json::json!({}),
            )],
        );
        assert_eq!(
            recalcs(&db)[0].target,
            RecalcTarget::Relative {
                ttl: ms(10_000),
                tombstone_ttl: ms(7_000),
            }
        );
        recalc_chunk(&db, 6, 5, 10, None);
        assert_eq!(
            stored_widget(&db, 10).expect("tombstone").delete_after,
            Some(INGESTED_AT + 1_000 + 7_000)
        );
        assert_eq!(recalcs(&db), vec![]);
    }

    /// Absolute mode sets `deleteAfter` on live rows and `tombstonePurgeAfter` on tombstones, and
    /// leaves a class alone when its field is absent. The bound is the `topic.changed`'s own
    /// position: a row from an earlier part of its entry is recalculated, and rows written at or
    /// after it, a later part of the same entry included, keep the TTL they were written with.
    #[test]
    fn an_absolute_recalculation_sets_projection_rows_and_tombstones() {
        let db = store_with_widgets_and_tombstone_ttl(Some(60_000), Some(5_000));
        apply_parts(&db, 2, vec![upserted(10, 1, "{}"), upserted(11, 1, "{}")]);
        apply_parts(&db, 3, vec![deleted(11, 2)]);
        apply_parts(
            &db,
            4,
            vec![
                upserted(13, 1, "{}"),
                recalculating(
                    15,
                    "widgets",
                    Some(60_000),
                    serde_json::json!({ "mode": "absolute", "deleteAfter": 777 }),
                    serde_json::json!({}),
                ),
                upserted(14, 1, "{}"),
            ],
        );
        apply_parts(&db, 5, vec![upserted(12, 1, "{}")]);
        for log_index in 6..=8 {
            recalc_chunk_at(&db, log_index, (4, 1), 1, None);
        }
        assert_eq!(stored_widget(&db, 10).expect("row").delete_after, Some(777));
        assert_eq!(
            stored_widget(&db, 13).expect("earlier part").delete_after,
            Some(777),
            "a row from an earlier part of the topic.changed entry is recalculated"
        );
        assert_eq!(
            stored_widget(&db, 14).expect("later part").delete_after,
            Some(INGESTED_AT + 60_000),
            "a row from a later part of the topic.changed entry is left alone"
        );
        assert_eq!(
            stored_widget(&db, 11).expect("tombstone").delete_after,
            Some(INGESTED_AT + 5_000),
            "no tombstonePurgeAfter, so the tombstone is left alone"
        );
        assert_eq!(
            stored_widget(&db, 12).expect("later row").delete_after,
            Some(INGESTED_AT + 60_000),
            "a row written after the topic.changed is left alone"
        );
        assert_eq!(recalcs(&db), vec![]);

        apply_parts(
            &db,
            9,
            vec![recalculating(
                16,
                "widgets",
                Some(60_000),
                serde_json::json!({ "mode": "absolute", "tombstonePurgeAfter": 888 }),
                serde_json::json!({}),
            )],
        );
        recalc_chunk(&db, 10, 9, 10, None);
        assert_eq!(stored_widget(&db, 10).expect("row").delete_after, Some(777));
        assert_eq!(
            stored_widget(&db, 11).expect("tombstone").delete_after,
            Some(888)
        );
        assert_eq!(
            stored_widget(&db, 12).expect("later row").delete_after,
            Some(INGESTED_AT + 60_000)
        );
        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(recalc_completions(&db).len(), 2);

        // Both fields at once: live rows and tombstones each get their own value, one row per
        // chunk, and a row written after the bound keeps its TTL.
        apply_parts(
            &db,
            11,
            vec![recalculating(
                18,
                "widgets",
                Some(60_000),
                serde_json::json!({
                    "mode": "absolute",
                    "deleteAfter": 999,
                    "tombstonePurgeAfter": 1111,
                }),
                serde_json::json!({}),
            )],
        );
        apply_parts(&db, 12, vec![upserted(19, 1, "{}")]);
        for log_index in 13..=18 {
            recalc_chunk(&db, log_index, 11, 1, None);
        }
        for n in [10, 12, 13, 14] {
            assert_eq!(
                stored_widget(&db, n).expect("row").delete_after,
                Some(999),
                "live row {n}"
            );
        }
        assert_eq!(
            stored_widget(&db, 11).expect("tombstone").delete_after,
            Some(1111)
        );
        assert_eq!(
            stored_widget(&db, 19)
                .expect("row after the bound")
                .delete_after,
            Some(INGESTED_AT + 60_000)
        );
        assert_eq!(recalcs(&db), vec![]);
        assert_eq!(recalc_completions(&db).len(), 3);
    }

    /// A recalculation of an events topic leaves its tombstones alone: each keeps the purge time
    /// that its TTL chunk gave it, while the live events get the new value.
    #[test]
    fn a_recalculation_leaves_event_tombstones_alone() {
        let db = store_with_orders(Some(100), Some(5_000));
        apply(
            &db,
            2,
            &stamped(
                non_atomic(vec![
                    event(&id(10), "orders", "stays live"),
                    with_ttl(event(&id(11), "orders", "expires"), 50),
                ]),
                None,
            ),
        );
        let cutoff = INGESTED_AT + 51;
        ttl_chunk(&db, 3, cutoff);
        let tombstone_delete_after = |db: &Handle| {
            orders_rows(db)
                .into_iter()
                .find(|row| row.id == id(11))
                .expect("the tombstone")
                .delete_after
        };
        assert_eq!(tombstone_delete_after(&db), Some(cutoff + 5_000));

        let outcomes = apply_parts(
            &db,
            4,
            vec![recalculating(
                15,
                "orders",
                Some(100),
                serde_json::json!({ "mode": "absolute", "deleteAfter": 7 }),
                serde_json::json!({}),
            )],
        )
        .0;
        assert_eq!(verdicts(&outcomes), vec![Outcome::Applied]);
        recalc_chunk(&db, 5, 4, 10, None);

        assert_eq!(delete_after_of(&db, 10), Some(7));
        assert_eq!(tombstone_delete_after(&db), Some(cutoff + 5_000));
        assert_eq!(recalcs(&db), vec![]);
    }
}
