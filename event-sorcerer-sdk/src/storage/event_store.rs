//! The global per-group event store — the table `apply()` demuxes a bundle's
//! parts into, and the substrate every apply-time read depends on.
//!
//! One shared table per group rather than one per topic
//! (`docs/adr/0004-one-shared-event-store-table-per-group.md`): a bundle's
//! parts are routinely bound for different topics, and one atomic multi-row
//! insert across a shared table is considerably more natural than one across N
//! dynamically-named ones. A topic is therefore a label on a row, not a table —
//! which is also why nothing here *creates* a topic: publishing into an unknown
//! topic is the creation, so a part may publish into a topic an earlier part of
//! the same bundle created, at no cost.
//!
//! Everything here is a deterministic function of the log prefix —
//! **apply-visible state**, in `CONTEXT.md`'s terms. Nothing reads a clock: the
//! `ingested_at` a `delete_after` derives from is leader-stamped into the entry,
//! and an eviction cutoff is carried by the entry that triggers it
//! (`docs/adr/0005-log-driven-ttl-eviction.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use eaux_sql_builder::state::select::{Limited, Sourced};
use eaux_sql_builder::state::{NoRows, Rows};
use eaux_sql_builder::turso::{self, SQLITE_MASTER};
use eaux_sql_builder::{
    col, count_all, int_literal, not_exists, null, param, text_literal, val, Column, ColumnType,
    Cte, Detached, Expr, Ident, PreparedStatement, Query, References, Value as Bound,
};
use serde::{Deserialize, Serialize};
use turso_core::{LimboError, Value};

use crate::storage::archive;
use crate::storage::bundle_files;
use crate::storage::pack;
use crate::storage::turso_db::{Conn, SqlExt, TursoStatement};

use crate::bundle::{self, Headers, PartSpan};
use crate::topic::RecalcMode;

/// The event store's schema.
///
/// `delete_after` is deliberately **nullable**: `NULL` is the never-evict
/// marker, and it needs no special-casing in the eviction predicate, since any
/// comparison against `NULL` evaluates to `NULL` rather than `TRUE`.
///
/// Two indexes, with very different access patterns. `(topic, log_index)` is
/// what per-topic cursor-based subscribe reads, and is the last surviving reason
/// per-topic tables were ever wanted. `(delete_after, id)` is the eviction
/// chunk's shape — the one
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs` calls
/// `ASCENDING_INDEX` and measures production against.
///
/// A row whose `deleted_by` is set is a **tombstone**: an event that a TTL chunk expired, whose
/// bytes are shredded, whose `headers` are an empty list and whose link edges are gone. It keeps
/// its id, position, topic, kind, ingestion stamp and range, so dedup ([`contains`]) still refuses
/// its id and its bundle row is kept, until its own `delete_after` passes and a chunk deletes it
/// ([`chunk`]). Every read for clients leaves tombstones out; checkpoints carry them.
///
/// `es_link_edges` is the reverse index over `es-links`: one row per entry, `source_id` being the
/// event that carries the link and `target_id` the event it names. Both ids reference `es_events`
/// with `ON DELETE CASCADE`, so an edge goes away when either end is evicted
/// (`turso-conformance/tests/claim_on_delete_cascade.rs`). The primary key's order serves
/// [`links_to`]; the `source_id` index serves the cascade from the source side. The cascade runs
/// inside the eviction chunk's `DELETE`, so a chunk's bound counts events, not edges: evicting a
/// target that many events link to deletes all of those edges in the same `apply()`.
///
/// The cascade needs `PRAGMA foreign_keys`, which is per connection and off by default. This SQL
/// runs only when the group db is created, so the pragma is not here: `turso_db::open` turns it
/// on for the connection it makes.
///
/// `es_evict_purges` holds the ongoing chain purges: one row per applied `events.evict_immediately`
/// request whose chain has not yet been emptied, keyed by the request's own position. It has
/// no foreign key to `es_events`, because a purge must outlive its request if the request's own
/// retention runs out first. See [`OngoingPurge`].
///
/// `es_ttl_recalcs` holds the ongoing TTL recalculations: one row per applied
/// `topic.changed { recalculateExisting }` whose rows have not all been recomputed yet, keyed by
/// the event's own position. See [`OngoingRecalc`].
///
/// `es_group_config` is the group-configuration projection: the latest value of each key set by
/// an applied `group.configured` event (`crate::group_config`).
///
/// `es_bundles` has one row for each applied bundle, keyed by log index, and the bundle's bytes
/// as they were logged are in a file named for that index
/// (`crate::storage::bundle_files`, `docs/adr/0029-hot-bundle-bytes-live-in-files.md`). The row
/// holds only the `unstored_*` metadata of [`BundleRow`]. `es_events` points into the bytes:
/// `part_start`, `body_start` and `part_end` are the event's [`PartSpan`] within them. An event's
/// body is read from there, so the bytes are stored once, and the parsed `headers` beside them are
/// what reads filter on. See [`BundleRow`] for when a row exists, and [`SHRED_BYTE`] for what a
/// purge does to the bytes. Nothing here ever changes `es_raft_log`.
///
/// `es_archive_index` and `es_pending_scrub` are member-local and not replicated: once a bundle's
/// body is archived, `es_archive_index` names the archive file that holds it, and the hot file is
/// gone. `apply()` never reads an archived body. A purge records the ranges it must overwrite in
/// `es_pending_scrub`, whether the bytes are in a hot file, a pack file or an archive file, and a sweep
/// overwrites them after the transaction commits
/// (`crate::storage::archive`, `docs/adr/0027-archived-bundle-bodies-are-member-local.md`).
///
/// `es_bundle_locator`, member-local too, says where the surviving bytes of a packed bundle are
/// (`crate::storage::pack`, `docs/adr/0032-compact-packs-survivors-across-bundles.md`).
///
/// `es_checkpoint_staging` holds the events of a checkpoint that this member is receiving, with
/// `es_events`'s columns, and `es_checkpoint_staging_bundles` holds their bundles, with
/// `es_bundles`'s columns and the bytes, until [`replace_all_from_staging`] swaps them in
/// (`crate::storage::checkpoint`). The events table has no `id` index: rows arrive in position
/// order, and are read back only in that order.
pub fn init_statements() -> Vec<TursoStatement<NoRows>> {
    let event = || References::new(ES_EVENTS, ID).on_delete_cascade();
    vec![
        bundle_table(ES_BUNDLES, None),
        index(
            Ident::from_static("es_bundles_unstored_delete_after"),
            ES_BUNDLES,
            [UNSTORED_DELETE_AFTER, LOG_INDEX],
        ),
        event_table_columns(create_table(ES_EVENTS), text(ID).primary_key()).build(),
        index(
            Ident::from_static("es_events_topic_log_index"),
            ES_EVENTS,
            [TOPIC, LOG_INDEX],
        ),
        index(
            Ident::from_static("es_events_delete_after_id"),
            ES_EVENTS,
            [DELETE_AFTER, ID],
        ),
        index(
            Ident::from_static("es_events_position"),
            ES_EVENTS,
            [LOG_INDEX, PART],
        ),
        create_table(ES_LINK_EDGES)
            .column(text(LINK_KEY).not_null())
            .column(text(TARGET_ID).not_null().references(event()))
            .column(text(SOURCE_ID).not_null().references(event()))
            .primary_key([TARGET_ID, LINK_KEY, SOURCE_ID])
            .build(),
        index(
            Ident::from_static("es_link_edges_source_id"),
            ES_LINK_EDGES,
            [SOURCE_ID],
        ),
        create_table(ES_EVICT_PURGES)
            .column(integer(LOG_INDEX).not_null())
            .column(integer(PART).not_null())
            .column(text(REQUEST_ID).not_null())
            .column(text(START_OF_CHAIN).not_null())
            .column(text(LINK_KEY).not_null())
            .primary_key([LOG_INDEX, PART])
            .build(),
        create_table(ES_TTL_RECALCS)
            .column(integer(LOG_INDEX).not_null())
            .column(integer(PART).not_null())
            .column(text(REQUEST_ID).not_null())
            .column(text(TOPIC).not_null())
            .column(integer(AS_PROJECTION).not_null())
            .column(text(MODE).not_null())
            .column(integer(TTL_MILLIS))
            .column(integer(TOMBSTONE_TTL_MILLIS))
            .column(integer(DELETE_AFTER))
            .column(integer(TOMBSTONE_PURGE_AFTER))
            .column(integer(CURSOR_LOG_INDEX))
            .column(integer(CURSOR_PART))
            .column(text(CURSOR_ID))
            .primary_key([LOG_INDEX, PART])
            .build(),
        create_table(ES_GROUP_CONFIG)
            .column(text(KEY).primary_key())
            .column(text(VALUE).not_null())
            .build(),
        event_table_columns(create_table(ES_CHECKPOINT_STAGING), text(ID).not_null())
            .primary_key([LOG_INDEX, PART])
            .build(),
        bundle_table(ES_CHECKPOINT_STAGING_BUNDLES, Some(blob(BYTES).not_null())),
        create_table(ES_BUNDLE_LOCATOR)
            .column(integer(LOG_INDEX).not_null())
            .column(integer(SEGMENT_START).not_null())
            .column(integer(SEGMENT_LEN).not_null())
            .column(text(FILE).not_null())
            .column(integer(FILE_OFFSET).not_null())
            .column(integer(BUNDLE_LEN).not_null())
            .primary_key([LOG_INDEX, SEGMENT_START])
            .build(),
        index(
            Ident::from_static("es_bundle_locator_file"),
            ES_BUNDLE_LOCATOR,
            [FILE, LOG_INDEX],
        ),
        create_table(ES_ARCHIVE_INDEX)
            .column(integer(LOG_INDEX).primary_key())
            .column(text(FILE).not_null())
            .build(),
        create_table(ES_PENDING_SCRUB)
            .column(integer(LOG_INDEX).not_null())
            .column(text(FILE).not_null())
            .column(integer(RANGE_START).not_null())
            .column(integer(RANGE_END).not_null())
            .build(),
        index(
            Ident::from_static("es_pending_scrub_position"),
            ES_PENDING_SCRUB,
            [LOG_INDEX, FILE],
        ),
    ]
}

fn create_table(name: Ident) -> turso::CreateTableStart<Detached> {
    turso::create_table(Detached, name).if_not_exists()
}

fn integer(name: Ident) -> Column {
    Column::new(name, ColumnType::Integer)
}

fn text(name: Ident) -> Column {
    Column::new(name, ColumnType::Text)
}

fn blob(name: Ident) -> Column {
    Column::new(name, ColumnType::Blob)
}

/// The columns of `es_events` and `es_checkpoint_staging`, which differ only in `id`.
fn event_table_columns(
    table: turso::CreateTableStart<Detached>,
    id: Column,
) -> turso::CreateTable<Detached, eaux_sql_builder::state::ddl::Columns> {
    table
        .column(id)
        .column(integer(LOG_INDEX).not_null())
        .column(integer(PART).not_null())
        .column(text(TOPIC).not_null())
        .column(text(EVENT_KIND).not_null())
        .column(blob(HEADERS).not_null())
        .column(integer(PART_START).not_null())
        .column(integer(BODY_START).not_null())
        .column(integer(PART_END).not_null())
        .column(integer(INGESTED_AT).not_null())
        .column(integer(DELETE_AFTER))
        .column(text(DELETED_BY))
}

/// The columns of `es_bundles` and `es_checkpoint_staging_bundles`, which differ only in
/// `bytes`: `es_bundles` has none, because its bytes are in a file, and staging holds them
/// (`bytes`).
fn bundle_table(name: Ident, bytes: Option<Column>) -> TursoStatement<NoRows> {
    let table = create_table(name).column(integer(LOG_INDEX).primary_key());
    let table = match bytes {
        Some(bytes) => table.column(bytes),
        None => table,
    };
    table
        .column(integer(UNSTORED_DELETE_AFTER))
        .column(text(UNSTORED_RANGES))
        .build()
}

fn index<const N: usize>(name: Ident, table: Ident, columns: [Ident; N]) -> TursoStatement<NoRows> {
    turso::create_index(Detached, name)
        .if_not_exists()
        .on(table, columns)
        .build()
}

/// Statements that fail to prepare on a db whose event store has an older layout, such as one
/// whose `es_events` held each body in a `body` column and that had no `es_bundles`
/// (`crate::storage::turso_db::open`).
pub fn layout_probes() -> Vec<TursoStatement<Rows>> {
    vec![
        layout_probe(ES_BUNDLES, BUNDLE_META_COLUMNS),
        layout_probe(ES_EVENTS, EVENT_COLUMNS),
        layout_probe(ES_CHECKPOINT_STAGING_BUNDLES, BUNDLE_COLUMNS),
        layout_probe(ES_CHECKPOINT_STAGING, EVENT_COLUMNS),
        layout_probe(ES_ARCHIVE_INDEX, [LOG_INDEX, FILE]),
        layout_probe(
            ES_BUNDLE_LOCATOR,
            [
                LOG_INDEX,
                SEGMENT_START,
                SEGMENT_LEN,
                FILE,
                FILE_OFFSET,
                BUNDLE_LEN,
            ],
        ),
        layout_probe(ES_PENDING_SCRUB, [LOG_INDEX, FILE, RANGE_START, RANGE_END]),
    ]
}

fn layout_probe<const N: usize>(table: Ident, columns: [Ident; N]) -> TursoStatement<Rows> {
    turso::select(Detached, columns)
        .from(table)
        .limit(int_literal(0))
        .build()
}

/// The byte that a purge writes over every byte of an event's part in its bundle's stored
/// bytes, in the same transaction that deletes the event's row. One fixed value, so that every
/// member's `es_bundles` bytes stay identical after the same purges. `0x55` is ASCII `U`, so a
/// shredded range reads as a run of one letter.
///
/// Overwriting has the same physical guarantee as a `DELETE`: turso rewrites pages, so the old
/// bytes can survive in the WAL and in free pages (CONTEXT.md, **Shred**).
pub const SHRED_BYTE: u8 = 0x55;

/// The bundle store's table name; see [`init_statements`].
pub const BUNDLES_TABLE: &str = "es_bundles";

/// The bundles of a checkpoint being received; see [`init_statements`].
pub const STAGING_BUNDLES_TABLE: &str = "es_checkpoint_staging_bundles";

/// The event store's table name, and `events.ttl_chunk`'s target.
pub const EVENTS_TABLE: &str = "es_events";

/// The reverse index over `es-links`; see [`init_statements`].
pub const LINK_EDGES_TABLE: &str = "es_link_edges";

/// The ongoing chain purges; see [`init_statements`] and [`OngoingPurge`].
pub const PURGES_TABLE: &str = "es_evict_purges";

/// The ongoing TTL recalculations; see [`init_statements`] and [`OngoingRecalc`].
pub const RECALCS_TABLE: &str = "es_ttl_recalcs";

/// The group-configuration projection; see [`init_statements`].
pub const GROUP_CONFIG_TABLE: &str = "es_group_config";

/// The events of a checkpoint being received; see [`init_statements`].
pub const STAGING_TABLE: &str = "es_checkpoint_staging";

/// Which archive file holds the body of each archived bundle, member-local and not replicated;
/// see [`init_statements`] and [`crate::storage::archive`].
pub const ARCHIVE_INDEX_TABLE: &str = "es_archive_index";

/// The ranges of bundle files, hot or archived, that purges have recorded and the sweep has not
/// yet overwritten, member-local and not replicated; see [`crate::storage::archive`].
pub const PENDING_SCRUB_TABLE: &str = "es_pending_scrub";

/// Where the surviving bytes of each packed bundle are, member-local and not replicated; see
/// [`init_statements`] and [`crate::storage::pack`].
pub const BUNDLE_LOCATOR_TABLE: &str = "es_bundle_locator";

/// The core tables [`init_statements`] creates.
pub const TABLES: &[&str] = &[
    BUNDLES_TABLE,
    EVENTS_TABLE,
    LINK_EDGES_TABLE,
    PURGES_TABLE,
    RECALCS_TABLE,
    GROUP_CONFIG_TABLE,
    STAGING_TABLE,
    STAGING_BUNDLES_TABLE,
    ARCHIVE_INDEX_TABLE,
    PENDING_SCRUB_TABLE,
    BUNDLE_LOCATOR_TABLE,
];

macro_rules! idents {
    ($($name:ident = $text:expr),* $(,)?) => {
        $(pub(crate) const $name: Ident = Ident::from_static($text);)*
    };
}

idents! {
    ES_BUNDLES = BUNDLES_TABLE,
    ES_EVENTS = EVENTS_TABLE,
    ES_LINK_EDGES = LINK_EDGES_TABLE,
    ES_EVICT_PURGES = PURGES_TABLE,
    ES_TTL_RECALCS = RECALCS_TABLE,
    ES_GROUP_CONFIG = GROUP_CONFIG_TABLE,
    ES_CHECKPOINT_STAGING = STAGING_TABLE,
    ES_CHECKPOINT_STAGING_BUNDLES = STAGING_BUNDLES_TABLE,
    ES_ARCHIVE_INDEX = ARCHIVE_INDEX_TABLE,
    ES_PENDING_SCRUB = PENDING_SCRUB_TABLE,
    ES_BUNDLE_LOCATOR = BUNDLE_LOCATOR_TABLE,
    SEGMENT_START = "segment_start",
    SEGMENT_LEN = "segment_len",
    FILE_OFFSET = "file_offset",
    BUNDLE_LEN = "bundle_len",
    PURGE = "p",
    FILE = "file",
    RANGE_START = "range_start",
    RANGE_END = "range_end",
    CHAIN = "chain",
    EVENT = "e",
    BUNDLE = "b",
    LINK = "l",
    CHAIN_MEMBER = "c",
    NAME = "name",
    TYPE = "type",
    KEY = "key",
    VALUE = "value",
    ID = "id",
    LOG_INDEX = "log_index",
    PART = "part",
    TOPIC = "topic",
    EVENT_KIND = "event_kind",
    HEADERS = "headers",
    PART_START = "part_start",
    BODY_START = "body_start",
    PART_END = "part_end",
    INGESTED_AT = "ingested_at",
    DELETE_AFTER = "delete_after",
    DELETED_BY = "deleted_by",
    BYTES = "bytes",
    UNSTORED_DELETE_AFTER = "unstored_delete_after",
    UNSTORED_RANGES = "unstored_ranges",
    LINK_KEY = "link_key",
    TARGET_ID = "target_id",
    SOURCE_ID = "source_id",
    REQUEST_ID = "request_id",
    START_OF_CHAIN = "start_of_chain",
    AS_PROJECTION = "as_projection",
    MODE = "mode",
    TTL_MILLIS = "ttl_millis",
    TOMBSTONE_TTL_MILLIS = "tombstone_ttl_millis",
    TOMBSTONE_PURGE_AFTER = "tombstone_purge_after",
    CURSOR_LOG_INDEX = "cursor_log_index",
    CURSOR_PART = "cursor_part",
    CURSOR_ID = "cursor_id",
}

/// The columns of `es_events` and `es_checkpoint_staging`, in [`row_values`]'s order.
const EVENT_COLUMNS: [Ident; 12] = [
    ID,
    LOG_INDEX,
    PART,
    TOPIC,
    EVENT_KIND,
    HEADERS,
    PART_START,
    BODY_START,
    PART_END,
    INGESTED_AT,
    DELETE_AFTER,
    DELETED_BY,
];

/// The column list of `es_checkpoint_staging_bundles`, in [`bundle_at`]'s order.
const BUNDLE_COLUMNS: [Ident; 4] = [LOG_INDEX, BYTES, UNSTORED_DELETE_AFTER, UNSTORED_RANGES];

/// The column list of `es_bundles`, which has no bytes: [`BUNDLE_COLUMNS`] without `bytes`.
const BUNDLE_META_COLUMNS: [Ident; 3] = [LOG_INDEX, UNSTORED_DELETE_AFTER, UNSTORED_RANGES];

/// The columns of `es_evict_purges`, in [`OngoingPurge`]'s order.
const PURGE_COLUMNS: [Ident; 5] = [LOG_INDEX, PART, REQUEST_ID, START_OF_CHAIN, LINK_KEY];

/// The columns of `es_ttl_recalcs`, in [`OngoingRecalc`]'s order.
const RECALC_COLUMNS: [Ident; 13] = [
    LOG_INDEX,
    PART,
    REQUEST_ID,
    TOPIC,
    AS_PROJECTION,
    MODE,
    TTL_MILLIS,
    TOMBSTONE_TTL_MILLIS,
    DELETE_AFTER,
    TOMBSTONE_PURGE_AFTER,
    CURSOR_LOG_INDEX,
    CURSOR_PART,
    CURSOR_ID,
];

/// A table name that arrives at run time, such as a projection table's, as an identifier.
pub(crate) fn table_ident(name: &str) -> Result<Ident, LimboError> {
    Ident::new(name).map_err(|e| LimboError::InvalidArgument(format!("table name {name:?}: {e}")))
}

/// An event's address within its group: `(log_index, part)`.
pub type Position = (u64, u32);

/// The position past every part of entry `index`.
pub fn end_of(index: u64) -> Position {
    (index, u32::MAX)
}

/// One event as it lives in the store.
///
/// `log_index` and `part` are the own-position half `apply()` fills, since the
/// log index does not exist until the entry commits; `ingested_at` is the half
/// the leader stamped before proposing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEvent {
    /// The event's `es-id` — its permanent identity, and the dedup key.
    pub id: String,
    pub log_index: u64,
    pub part: u32,
    pub topic: String,
    pub event_kind: String,
    /// The part's headers, JSON-encoded.
    pub headers: Vec<u8>,
    /// Where the event's part lies in the stored bytes of the bundle at `log_index`.
    pub span: PartSpan,
    /// The event's body, read from the bundle's stored bytes at `span`.
    pub body: Vec<u8>,
    pub ingested_at: i64,
    /// `None` means never evict.
    pub delete_after: Option<i64>,
}

/// An event that a TTL chunk expired: what an expiry notice says about it. The position is the
/// event's own, not the chunk's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpiredEvent {
    pub id: String,
    pub topic: String,
    pub log_index: u64,
    pub part: u32,
}

/// One `es_events` row as it is written: a [`StoredEvent`] without its body, which lives in
/// `es_bundles` at `span`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRow {
    pub id: String,
    pub log_index: u64,
    pub part: u32,
    pub topic: String,
    pub event_kind: String,
    /// The part's headers, JSON-encoded.
    pub headers: Vec<u8>,
    pub span: PartSpan,
    pub ingested_at: i64,
    pub delete_after: Option<i64>,
    /// Set only on a tombstone: who expired the event, [`bundle::ES_TTL_TIME_CHECK`].
    pub deleted_by: Option<String>,
}

impl From<StoredEvent> for EventRow {
    fn from(event: StoredEvent) -> Self {
        Self {
            id: event.id,
            log_index: event.log_index,
            part: event.part,
            topic: event.topic,
            event_kind: event.event_kind,
            headers: event.headers,
            span: event.span,
            ingested_at: event.ingested_at,
            delete_after: event.delete_after,
            deleted_by: None,
        }
    }
}

impl EventRow {
    /// The [`StoredEvent`] that this row describes, with `body` read from its bundle. Only a live
    /// row describes one.
    pub fn with_body(self, body: Vec<u8>) -> StoredEvent {
        StoredEvent {
            id: self.id,
            log_index: self.log_index,
            part: self.part,
            topic: self.topic,
            event_kind: self.event_kind,
            headers: self.headers,
            span: self.span,
            body,
            ingested_at: self.ingested_at,
            delete_after: self.delete_after,
        }
    }
}

/// One `es_bundles` row: a bundle's bytes as they were logged, keyed by its log index.
///
/// `apply()` writes the row from the entry's message, in the entry's own transaction. The bytes
/// are the logged bytes, followed by any events that `apply()` writes itself (a chain purge
/// chunk's progress and completion events), which have no bytes of their own in the entry.
///
/// A part that does not become an event (a control part, a rejected part of a non-atomic
/// bundle, a duplicate, or any part of an atomic bundle that a rejection rolled back) is
/// governed by the group configuration key
/// [`crate::group_config::UNSTORED_PART_RETENTION_KEY`], read when the entry is applied. Unset,
/// such parts are overwritten with [`SHRED_BYTE`] before the row is written, and an entry in
/// which no event was stored gets no row. Set, `unstored_delete_after` is `es-ingested-at` plus
/// that duration, clamped by the governing TTL, and `unstored_ranges` lists those parts'
/// ranges; the TTL chunk that passes `unstored_delete_after` overwrites them and clears both
/// columns. The two columns are set together or not at all, as [`Unstored`]; `unstored` is
/// `None` when the row keeps no unstored parts.
///
/// A row is deleted once no `es_events` row, live or a tombstone, points into it and its
/// `unstored_delete_after` has passed or is unset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleRow {
    pub log_index: u64,
    pub bytes: Vec<u8>,
    pub unstored: Option<Unstored>,
}

/// `(start, end)` byte ranges into a bundle's stored bytes.
pub type Ranges = Vec<(usize, usize)>;

/// The unstored parts of a bundle that are kept until `delete_after`: the `unstored_delete_after`
/// and `unstored_ranges` columns of its `es_bundles` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unstored {
    pub delete_after: i64,
    pub ranges: Ranges,
}

pub(crate) fn blob_at(row: &turso_core::Row, index: usize) -> Result<Vec<u8>, LimboError> {
    let value: &Value = row.get(index)?;
    match value {
        Value::Blob(bytes) => Ok(bytes.clone()),
        other => Err(LimboError::ConversionError(format!(
            "column {index} is {other:?}, expected a blob"
        ))),
    }
}

fn nullable_int_at(row: &turso_core::Row, index: usize) -> Result<Option<i64>, LimboError> {
    let value: &Value = row.get(index)?;
    match value {
        Value::Null => Ok(None),
        Value::Numeric(turso_core::Numeric::Integer(n)) => Ok(Some(*n)),
        other => Err(LimboError::ConversionError(format!(
            "column {index} is {other:?}, expected an integer or null"
        ))),
    }
}

/// Is an event with this id already stored, live or a tombstone?
///
/// The dedup window tracks the event's own retention plus its topic's tombstone TTL rather than
/// the log's: once its tombstone is deleted, nothing of the event is left for dedup, so its id is
/// free to arrive again. An event that a chain purge evicts leaves no tombstone, so its id is
/// free at once. That is only deterministic because eviction is log-anchored — see
/// `docs/adr/0005-log-driven-ttl-eviction.md` and
/// `docs/adr/0023-ttl-expiry-tombstones-an-event.md`.
pub fn contains(conn: &Conn, id: &str) -> Result<bool, LimboError> {
    any_row(
        conn.select([int_literal(1)])
            .from(ES_EVENTS)
            .where_(col(ID).eq(val(id)))
            .limit(int_literal(1))
            .prepare()?,
    )
}

/// Is a live event with this id stored? This is the condition under which [`insert_links`]
/// records an edge to it.
pub fn contains_live(conn: &Conn, id: &str) -> Result<bool, LimboError> {
    any_row(
        conn.select([int_literal(1)])
            .from(ES_EVENTS)
            .where_(col(ID).eq(val(id)).and(col(DELETED_BY).is_null()))
            .limit(int_literal(1))
            .prepare()?,
    )
}

/// The position of the stored event with this id, if there is one. Looked up by the same id
/// index as [`contains`].
pub fn position_of(conn: &Conn, id: &str) -> Result<Option<Position>, LimboError> {
    let mut found = None;
    conn.select([LOG_INDEX, PART])
        .from(ES_EVENTS)
        .where_(col(ID).eq(val(id)))
        .limit(int_literal(1))
        .query(|row| {
            found = Some((row.get::<i64>(0)? as u64, row.get::<i64>(1)? as u32));
            Ok(())
        })?;
    Ok(found)
}

/// Insert one event, treating a duplicate id as a no-op.
///
/// `ON CONFLICT DO NOTHING` rather than a plain `INSERT`: a dedup conflict is
/// never a failure in either atomicity mode, so it must not be able to abort the
/// transaction its bundle-mates are landing in.
pub fn insert(conn: &Conn, event: EventRow) -> Result<(), LimboError> {
    conn.insert_into(ES_EVENTS)
        .columns(EVENT_COLUMNS)
        .values(row_values(event).map(val))
        .on_conflict([ID])
        .do_nothing()
        .execute()
}

/// The values `insert` binds, in the column order of its `INSERT`. Takes the event by value so
/// its headers move into the bound blob rather than being copied here. turso still copies bound
/// blobs internally (see `issue-01a210ce-5a8a-...-turso-op-variable-clones-params.md` in
/// earlye/nqaf).
fn row_values(event: EventRow) -> [Bound; 12] {
    [
        /* 0: id */ Bound::Text(event.id),
        /* 1: log_index */ Bound::Integer(event.log_index as i64),
        /* 2: part */ Bound::Integer(event.part as i64),
        /* 3: topic */ Bound::Text(event.topic),
        /* 4: event_kind */ Bound::Text(event.event_kind),
        /* 5: headers */ Bound::Blob(event.headers),
        /* 6: part_start */ Bound::Integer(event.span.start() as i64),
        /* 7: body_start */ Bound::Integer(event.span.body_start() as i64),
        /* 8: part_end */ Bound::Integer(event.span.end() as i64),
        /* 9: ingested_at */ Bound::Integer(event.ingested_at),
        /* 10: delete_after */
        Bound::from(event.delete_after),
        /* 11: deleted_by */
        Bound::from(event.deleted_by),
    ]
}

/// Write `row` into `table` ([`BUNDLES_TABLE`] or [`STAGING_BUNDLES_TABLE`]), replacing any row
/// at its log index. A resumed checkpoint stream sends a bundle again, and the replace makes
/// that harmless.
///
/// A row of [`BUNDLES_TABLE`] has its bytes written first, to the bundle's file, durable under its
/// final name before the row is inserted. The caller's transaction commits after that, so a
/// committed row always has its file. A transaction that does not commit leaves the file behind,
/// and the sweep removes it, or a replay of the same entry writes the same bytes again. A staged
/// row keeps its bytes in the table.
pub fn insert_bundle(conn: &Conn, table: &str, row: BundleRow) -> Result<(), LimboError> {
    let (delete_after, ranges) = match &row.unstored {
        Some(unstored) => (
            Some(unstored.delete_after),
            Some(
                serde_json::to_string(&unstored.ranges)
                    .expect("a list of ranges is always serializable"),
            ),
        ),
        None => (None, None),
    };
    if table == BUNDLES_TABLE {
        // A reapplied entry or an install writes a new hot file, which is then the bundle's
        // only copy: locator rows of an earlier compaction of this log index must go.
        pack::retire(conn, row.log_index)?;
        conn.bundles().write(row.log_index, &row.bytes)?;
        return conn
            .insert_into(ES_BUNDLES)
            .or_replace()
            .columns(BUNDLE_META_COLUMNS)
            .values([val(row.log_index as i64), val(delete_after), val(ranges)])
            .execute();
    }
    conn.insert_into(table_ident(table)?)
        .or_replace()
        .columns(BUNDLE_COLUMNS)
        .values([
            val(row.log_index as i64),
            val(row.bytes),
            val(delete_after),
            val(ranges),
        ])
        .execute()
}

/// The bundle in `row`: `BUNDLE_COLUMNS` for a staged one, with its bytes, or
/// `BUNDLE_META_COLUMNS` for one of `es_bundles`, whose `bytes` are empty here and which
/// [`read_bundles`] fills in from the file.
fn bundle_at(row: &turso_core::Row, with_bytes: bool) -> Result<BundleRow, LimboError> {
    let (delete_after_column, ranges_column) = if with_bytes { (2, 3) } else { (1, 2) };
    let log_index: i64 = row.get(0)?;
    let ranges: &Value = row.get(ranges_column)?;
    let ranges: Option<Ranges> = match ranges {
        Value::Null => None,
        other => {
            let text = other.to_text().ok_or_else(|| {
                LimboError::ConversionError(format!(
                    "unstored_ranges on bundle {log_index} is {other:?}, expected text or null"
                ))
            })?;
            Some(serde_json::from_str(text).map_err(|e| {
                LimboError::ConversionError(format!(
                    "corrupt unstored_ranges on bundle {log_index}: {e}"
                ))
            })?)
        }
    };
    let unstored = match (nullable_int_at(row, delete_after_column)?, ranges) {
        (Some(delete_after), Some(ranges)) => Some(Unstored {
            delete_after,
            ranges,
        }),
        (None, None) => None,
        _ => {
            return Err(LimboError::ConversionError(format!(
                "bundle {log_index} has only one of unstored_delete_after and unstored_ranges"
            )))
        }
    };
    let bytes = if with_bytes {
        blob_at(row, 1)?
    } else {
        Vec::new()
    };
    Ok(BundleRow {
        log_index: log_index as u64,
        bytes,
        unstored,
    })
}

/// The stored bytes of the bundle at `log_index`, with every pending scrub applied: from the
/// bundle's hot file, from a pack file once it is compacted ([`crate::storage::pack`]), or from
/// the archive once it is archived ([`crate::storage::archive`]). `None` if there is no row.
///
/// A file that is missing or unreadable is an error to the caller. `apply()` never calls this: it
/// reads bodies only from the entry that it is applying, and from the hot bundles of earlier
/// entries that it has to (a chain purge's progress events).
pub fn resolve_bundle_bytes(conn: &Conn, log_index: u64) -> Result<Option<Vec<u8>>, LimboError> {
    if !bundle_exists(conn, log_index)? {
        return Ok(None);
    }
    if archive::archived_file(conn, log_index)?.is_some() {
        return archive::read_archived(conn, log_index).map(Some);
    }
    if let Some(packed) = pack::packed(conn, log_index)? {
        return packed.read(conn, 0, packed.bundle_len).map(Some);
    }
    let mut bytes = conn.bundles().read(log_index)?;
    let pending = archive::pending_ranges(conn, log_index, &bundle_files::file_name(log_index))?;
    shred_bytes(&mut bytes, &pending);
    Ok(Some(bytes))
}

/// Does `es_bundles` have a row at `log_index`?
pub(crate) fn bundle_exists(conn: &Conn, log_index: u64) -> Result<bool, LimboError> {
    any_row(
        conn.select([int_literal(1)])
            .from(ES_BUNDLES)
            .where_(col(LOG_INDEX).eq(val(saturating_i64(log_index))))
            .limit(int_literal(1))
            .prepare()?,
    )
}

/// The log index of every `es_bundles` row, in order.
pub(crate) fn bundle_log_indexes(conn: &Conn) -> Result<Vec<u64>, LimboError> {
    let mut out = Vec::new();
    conn.select([LOG_INDEX])
        .from(ES_BUNDLES)
        .order_by([LOG_INDEX])
        .query(|row| {
            out.push(row.get::<i64>(0)? as u64);
            Ok(())
        })?;
    Ok(out)
}

/// At most `limit` bundles from `table` ([`BUNDLES_TABLE`] or [`STAGING_BUNDLES_TABLE`]) from
/// log index `from` on, in log index order. The bytes of an `es_bundles` row are read from its
/// file ([`resolve_bundle_bytes`]).
pub fn read_bundles(
    conn: &Conn,
    table: &str,
    from: u64,
    limit: u64,
) -> Result<Vec<BundleRow>, LimboError> {
    let hot = table == BUNDLES_TABLE;
    let mut rows: Vec<BundleRow> = Vec::new();
    let select = if hot {
        conn.select(BUNDLE_META_COLUMNS)
    } else {
        conn.select(BUNDLE_COLUMNS)
    };
    select
        .from(table_ident(table)?)
        .where_(col(LOG_INDEX).ge(val(saturating_i64(from))))
        .order_by([LOG_INDEX])
        .limit(val(saturating_i64(limit)))
        .query(|row| {
            rows.push(bundle_at(row, !hot)?);
            Ok(())
        })?;
    if hot {
        for row in &mut rows {
            row.bytes = resolve_bundle_bytes(conn, row.log_index)?.ok_or_else(|| {
                LimboError::InternalError(format!(
                    "bundle {} has a row and no bytes",
                    row.log_index
                ))
            })?;
        }
    }
    Ok(rows)
}

/// The bundle at `log_index`, if it has a row.
pub fn read_bundle(conn: &Conn, log_index: u64) -> Result<Option<BundleRow>, LimboError> {
    Ok(read_bundles(conn, BUNDLES_TABLE, log_index, 1)?
        .into_iter()
        .find(|row| row.log_index == log_index))
}

/// Purge each `(start, end)` range of the bundle at `log_index`, in the caller's transaction:
/// record it in `es_pending_scrub`. Reads apply the recorded ranges from the moment this
/// transaction commits, so a purged range is unreadable through the store at once, and
/// [`archive::sweep_shreds`] overwrites it with [`SHRED_BYTE`] in the bundle's file afterwards
/// (ADR 0029). The sweep is eventual and best-effort: a purge is made after sensitive data has
/// already leaked, so prompt cleanup matters more than atomicity.
///
/// The bundle must have a row, because an event is stored at `log_index`. A missing row is a
/// storage error. The entry that `apply()` is applying has no row yet, so its own ranges never
/// come here: [`chunk`] and [`chain_chunk`] return them, and `apply()` shreds them in memory as it
/// writes the file.
///
/// This touches no file, so it is safe inside `apply()`.
pub fn shred(conn: &Conn, log_index: u64, ranges: &[(usize, usize)]) -> Result<(), LimboError> {
    if ranges.is_empty() {
        return Ok(());
    }
    if !bundle_exists(conn, log_index)? {
        return Err(LimboError::InternalError(format!(
            "events are stored at log index {log_index}, but it has no {BUNDLES_TABLE} row"
        )));
    }
    archive::record_shreds(conn, log_index, ranges)
}

/// Overwrite each `(start, end)` range of `bytes` with [`SHRED_BYTE`]. Every range comes from a
/// span that `apply()` found in these bytes, so it lies within them; one that does not is a bug,
/// and in a release build it is clamped to `bytes`.
pub fn shred_bytes(bytes: &mut [u8], ranges: &[(usize, usize)]) {
    for &(start, end) in ranges {
        debug_assert!(
            start <= end && end <= bytes.len(),
            "range ({start}, {end}) is outside {} bytes",
            bytes.len()
        );
        let end = end.min(bytes.len());
        if start < end {
            bytes[start..end].fill(SHRED_BYTE);
        }
    }
}

/// The `(start, end)` ranges of the events stored at `log_index`.
pub fn event_ranges_at(conn: &Conn, log_index: u64) -> Result<Ranges, LimboError> {
    let mut out = Vec::new();
    conn.select([PART_START, PART_END])
        .from(ES_EVENTS)
        .where_(col(LOG_INDEX).eq(val(log_index as i64)))
        .query(|row| {
            out.push((row.get::<i64>(0)? as usize, row.get::<i64>(1)? as usize));
            Ok(())
        })?;
    Ok(out)
}

/// Delete each bundle among `log_indexes` that no event points into, unless its
/// `unstored_delete_after` is at or after `now`, the purging entry's `es-ingested-at`. The same
/// `<` as the eviction predicate ([`chunk`]).
fn delete_unreferenced_bundles(
    conn: &Conn,
    log_indexes: impl IntoIterator<Item = u64>,
    now: i64,
) -> Result<(), LimboError> {
    for index in log_indexes {
        let log_index = param(index as i64);
        conn.delete()
            .from(ES_BUNDLES)
            .where_(
                col(LOG_INDEX)
                    .eq(&log_index)
                    .and(
                        col(UNSTORED_DELETE_AFTER)
                            .is_null()
                            .or(col(UNSTORED_DELETE_AFTER).lt(val(now))),
                    )
                    .and(not_exists(
                        turso::select(Detached, [int_literal(1)])
                            .from(ES_EVENTS)
                            .where_(col(LOG_INDEX).eq(&log_index)),
                    )),
            )
            .execute()?;
        archive::forget_if_deleted(conn, index)?;
        pack::forget_if_deleted(conn, index)?;
    }
    Ok(())
}

/// The `(log_index, part_start, part_end)` of every event that `stmt`, a statement over
/// `es_events` returning `log_index, part_start, part_end`, finds, grouped by log index.
fn ranges_by_bundle(
    stmt: PreparedStatement<'_, Conn, Rows>,
) -> Result<BTreeMap<u64, Ranges>, LimboError> {
    let mut out: BTreeMap<u64, Ranges> = BTreeMap::new();
    stmt.query(|row| {
        let log_index = row.get::<i64>(0)? as u64;
        let range = (row.get::<i64>(1)? as usize, row.get::<i64>(2)? as usize);
        out.entry(log_index).or_default().push(range);
        Ok(())
    })?;
    Ok(out)
}

/// Shred the bundle ranges of the events that are about to be deleted, which `doomed` lists
/// by bundle, except those of `applying`, the entry being applied, whose row is not written yet.
/// Returns those, for `apply()` to shred as it writes the row, and the log indexes of the other
/// bundles.
fn shred_doomed(
    conn: &Conn,
    doomed: BTreeMap<u64, Ranges>,
    applying: u64,
) -> Result<(Ranges, Vec<u64>), LimboError> {
    let mut own = Vec::new();
    let mut others = Vec::new();
    for (log_index, ranges) in doomed {
        if log_index == applying {
            own = ranges;
        } else {
            shred(conn, log_index, &ranges)?;
            others.push(log_index);
        }
    }
    Ok((own, others))
}

/// Every stored event, in position order. Like every read for clients, it leaves tombstones out.
///
/// `(log_index, part)` is the event's address, so ordering by it is ordering by
/// position — which is what makes two members' stores comparable element for
/// element.
pub fn read_all(conn: &Conn) -> Result<Vec<StoredEvent>, LimboError> {
    let mut out = Vec::new();
    select_events()
        .where_(live())
        .order_by([EVENT.col(LOG_INDEX), EVENT.col(PART)])
        .prepare(conn)?
        .query(|row| {
            out.push(event_at(row, 0)?);
            Ok(())
        })?;
    resolve_bodies(conn, out)
}

/// The event with this id, if it is stored in `topic`.
///
/// An id stored under a different topic is `None`, the same as an id that was never published,
/// has expired or has been evicted: the caller addressed the event through `topic`, and it is not
/// there.
pub fn read_one(conn: &Conn, topic: &str, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut found = Vec::new();
    select_events()
        .where_(
            EVENT
                .col(ID)
                .eq(val(id))
                .and(EVENT.col(TOPIC).eq(val(topic)))
                .and(live()),
        )
        .prepare(conn)?
        .query(|row| {
            found.push(event_at(row, 0)?);
            Ok(())
        })?;
    Ok(resolve_bodies(conn, found)?.pop())
}

/// The event with this id, whatever topic it is stored in. Dedup is by id alone (see
/// [`contains`]), so this is the stored copy that a resubmitted id was deduplicated against, or
/// `None` when it was deduplicated against a tombstone.
pub fn read_by_id(conn: &Conn, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut found = Vec::new();
    select_events()
        .where_(EVENT.col(ID).eq(val(id)).and(live()))
        .prepare(conn)?
        .query(|row| {
            found.push(event_at(row, 0)?);
            Ok(())
        })?;
    Ok(resolve_bodies(conn, found)?.pop())
}

/// Where a bounded read of one topic stops: the `?until=` query parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Until {
    /// Stop after the last event at this log index. Inclusive.
    Index(u64),
    /// Stop before the first event ingested after this time, in milliseconds since the epoch.
    /// Inclusive.
    IngestedAt(i64),
}

/// The bounds of a read over one topic: the `?since=`, `?until=` and `?length=` query parameters.
///
/// `since` and an index `until` are RAFT log indexes, not positions within the topic. When both
/// `until` and `length` are given, the first one reached ends the read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EventRange {
    /// Only events after this log index. Exclusive.
    ///
    /// One log entry can hold several events of the same topic, and `length` counts events, so
    /// a page cut short by `length` can end partway through an entry. Passing that entry's index
    /// as the next `since` would skip the rest of it. A client can resume safely only from the
    /// index of an entry that it has read to the end.
    pub since: Option<u64>,
    /// Where the read stops; see [`Until`].
    pub until: Option<Until>,
    /// At most this many events.
    pub length: Option<u64>,
}

/// The events in `topic` within `range`, in position order.
///
/// A time bound ends the read at the first event ingested after it, rather than filtering such
/// events out. `ingested_at` is each leader's own clock reading, so it need not rise with the log
/// index across a leader change. Stopping at the first one keeps the result a contiguous run of
/// the topic's history with no gaps, the same as the other bounds. `run_with_row_callback` cannot
/// end a statement early, so the rows after a time bound are still scanned, and then discarded.
pub fn read_range(
    conn: &Conn,
    topic: &str,
    range: &EventRange,
) -> Result<Vec<StoredEvent>, LimboError> {
    let since = range
        .since
        .map(|since| EVENT.col(LOG_INDEX).gt(val(saturating_i64(since))));
    let until = match range.until {
        Some(Until::Index(until)) => Some(EVENT.col(LOG_INDEX).le(val(saturating_i64(until)))),
        _ => None,
    };
    let mut out = Vec::new();
    let mut past_time_bound = false;
    select_events()
        .where_(
            EVENT
                .col(TOPIC)
                .eq(val(topic))
                .and(live())
                .and_opt(since)
                .and_opt(until),
        )
        .order_by([EVENT.col(LOG_INDEX), EVENT.col(PART)])
        .limit_opt(range.length.map(|length| val(saturating_i64(length))))
        .prepare(conn)?
        .query(|row| {
            if past_time_bound {
                return Ok(());
            }
            let event = event_at(row, 0)?;
            if let Some(Until::IngestedAt(until)) = range.until {
                if event.ingested_at > until {
                    past_time_bound = true;
                    return Ok(());
                }
            }
            out.push(event);
            Ok(())
        })?;
    resolve_bodies(conn, out)
}

/// A client-supplied `u64` as a SQL integer. Log indexes are stored as `i64`, so an index past
/// `i64::MAX` already lies beyond every stored row, and a `LIMIT` of `i64::MAX` is as good as
/// none. Saturating keeps the `since` and `until` comparisons and the `LIMIT` correct.
fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// The columns that [`event_at`] reads, in its order, over `es_events e`: those of
/// [`EVENT_COLUMNS`]. The body is not among them; it is cut from the bundle's bytes by
/// [`resolve_bodies`].
fn select_events() -> turso::Select<Detached, Sourced> {
    let columns: Vec<Expr> = EVENT_COLUMNS
        .iter()
        .map(|column| EVENT.col(column))
        .collect();
    let columns: [Expr; 12] = columns.try_into().expect("12 event columns");
    turso::select(Detached, columns).from(ES_EVENTS.alias(EVENT))
}

/// The condition, over `es_events e`, that leaves tombstones out.
fn live() -> Expr {
    EVENT.col(DELETED_BY).is_null()
}

/// The columns of [`select_events`], in its order, starting at column `first`.
fn event_at(row: &turso_core::Row, first: usize) -> Result<EventRow, LimboError> {
    row_at(row, first)
}

/// Where the bytes of one bundle come from when bodies are cut from them.
enum BodySource {
    /// The hot file, read a range at a time, with the pending scrub ranges that the file does not
    /// show yet.
    Hot(Ranges),
    /// A compacted bundle's locator rows, read a range at a time.
    Packed(pack::Packed),
    /// The archive file's record, read whole, with its pending scrub ranges already applied.
    Archived(Vec<u8>),
}

impl BodySource {
    /// How `log_index`'s bytes are kept, or an error if it has no `es_bundles` row.
    fn open(conn: &Conn, event: &EventRow) -> Result<Self, LimboError> {
        let log_index = event.log_index;
        if !bundle_exists(conn, log_index)? {
            return Err(LimboError::ConversionError(format!(
                "event {} has no body in bundle {log_index}: the bundle has no row",
                event.id
            )));
        }
        if archive::archived_file(conn, log_index)?.is_some() {
            return archive::read_archived(conn, log_index).map(Self::Archived);
        }
        if let Some(packed) = pack::packed(conn, log_index)? {
            return Ok(Self::Packed(packed));
        }
        archive::pending_ranges(conn, log_index, &bundle_files::file_name(log_index)).map(Self::Hot)
    }

    /// The body of `event`, bytes `body_start..end` of its bundle.
    fn body(&self, conn: &Conn, event: &EventRow) -> Result<Vec<u8>, LimboError> {
        let (start, end) = (event.span.body_start(), event.span.end());
        match self {
            Self::Packed(packed) => packed.read(conn, start, end),
            Self::Archived(bytes) => bytes.get(start..end).map(<[u8]>::to_vec).ok_or_else(|| {
                LimboError::ConversionError(format!(
                    "event {} has a range outside bundle {}",
                    event.id, event.log_index
                ))
            }),
            Self::Hot(pending) => {
                let mut body = conn
                    .bundles()
                    .read_range(event.log_index, start, end)
                    .map_err(|e| {
                        LimboError::ConversionError(format!(
                            "event {} has no body in bundle {}: {e}",
                            event.id, event.log_index
                        ))
                    })?;
                for &(from, to) in pending {
                    let (from, to) = (from.max(start), to.min(end));
                    if from < to {
                        body[from - start..to - start].fill(SHRED_BYTE);
                    }
                }
                Ok(body)
            }
        }
    }
}

/// The events of `reads`, each with its body, which is read from its bundle's file with every
/// pending scrub applied. How a bundle is kept is looked up once for each run of events in one
/// bundle.
fn resolve_bodies(conn: &Conn, reads: Vec<EventRow>) -> Result<Vec<StoredEvent>, LimboError> {
    let mut source: Option<(u64, BodySource)> = None;
    let mut out = Vec::with_capacity(reads.len());
    for row in reads {
        if source.as_ref().map(|(log_index, _)| *log_index) != Some(row.log_index) {
            source = Some((row.log_index, BodySource::open(conn, &row)?));
        }
        let body = source.as_ref().expect("set above").1.body(conn, &row)?;
        out.push(row.with_body(body));
    }
    Ok(out)
}

/// An [`EventRow`] from [`EVENT_COLUMNS`] starting at column `first`.
fn row_at(row: &turso_core::Row, first: usize) -> Result<EventRow, LimboError> {
    let log_index: i64 = row.get(first + 1)?;
    let part: i64 = row.get(first + 2)?;
    let offset = |n| row.get::<i64>(first + n).map(|v| v as usize);
    let (start, body_start, end) = (offset(6)?, offset(7)?, offset(8)?);
    let span = PartSpan::new(start, body_start, end).ok_or_else(|| {
        LimboError::ConversionError(format!(
            "event at log index {log_index} has an out-of-order range ({start}, {body_start}, \
             {end})"
        ))
    })?;
    Ok(EventRow {
        id: row.get::<String>(first)?,
        log_index: log_index as u64,
        part: part as u32,
        topic: row.get::<String>(first + 3)?,
        event_kind: row.get::<String>(first + 4)?,
        headers: blob_at(row, first + 5)?,
        span,
        ingested_at: row.get(first + 9)?,
        delete_after: nullable_int_at(row, first + 10)?,
        deleted_by: match row.get::<&Value>(first + 11)? {
            Value::Null => None,
            Value::Text(text) => Some(text.as_str().to_string()),
            other => {
                return Err(LimboError::ConversionError(format!(
                    "deleted_by is {other:?}, expected text or null"
                )))
            }
        },
    })
}

/// How many rows `table` holds. `table` is the unquoted name, such as
/// `crate::topic::ProjectionTable::name()`, never its quoted `Display`; this quotes it.
pub fn count(conn: &Conn, table: &str) -> Result<u64, LimboError> {
    let mut count = 0;
    conn.select([count_all()])
        .from(table_ident(table)?)
        .query(|row| {
            count = row.get::<i64>(0)? as u64;
            Ok(())
        })?;
    Ok(count)
}

/// At most `limit` event rows from `table` ([`EVENTS_TABLE`] or [`STAGING_TABLE`]) past `after`,
/// in position order, without their bodies. A checkpoint is read and restored page by page so
/// that no step holds the whole store in memory. Both tables are indexed on `(log_index, part)`,
/// so a page seeks to `after` rather than sorting the table.
pub fn read_page(
    conn: &Conn,
    table: &str,
    after: Option<Position>,
    limit: u64,
) -> Result<Vec<EventRow>, LimboError> {
    let (index, part) = after_bounds(after);
    let index = param(index);
    let mut out = Vec::new();
    conn.select(EVENT_COLUMNS)
        .from(table_ident(table)?)
        .where_(
            col(LOG_INDEX)
                .ge(&index)
                .and(col(LOG_INDEX).gt(&index).or(col(PART).gt(val(part)))),
        )
        .order_by([LOG_INDEX, PART])
        .limit(val(saturating_i64(limit)))
        .query(|row| {
            out.push(row_at(row, 0)?);
            Ok(())
        })?;
    Ok(out)
}

/// `(log_index, part)` of the position to read past, `(-1, -1)` for "from the start".
fn after_bounds(after: Option<Position>) -> (i64, i64) {
    match after {
        Some((index, part)) => (saturating_i64(index), i64::from(part)),
        None => (-1, -1),
    }
}

/// The event rows stored at `log_index` past part `after_part`, in part order, without their
/// bodies.
pub fn rows_at(
    conn: &Conn,
    log_index: u64,
    after_part: Option<u32>,
) -> Result<Vec<EventRow>, LimboError> {
    let mut out = Vec::new();
    conn.select(EVENT_COLUMNS)
        .from(ES_EVENTS)
        .where_(
            col(LOG_INDEX)
                .eq(val(saturating_i64(log_index)))
                .and(col(PART).gt(val(after_part.map_or(-1, i64::from)))),
        )
        .order_by([PART])
        .query(|row| {
            out.push(row_at(row, 0)?);
            Ok(())
        })?;
    Ok(out)
}

/// At most `limit` events past `after`, in position order: in `topic`, or in every topic when it
/// is `None`. A subscription reads its history this way, a page at a time, so that it never holds
/// a whole range in memory.
pub fn read_after(
    conn: &Conn,
    topic: Option<&str>,
    after: Option<Position>,
    limit: u64,
) -> Result<Vec<StoredEvent>, LimboError> {
    let mut out = Vec::new();
    after_position(select_events(), topic, after, limit)
        .prepare(conn)?
        .query(|row| {
            out.push(event_at(row, 0)?);
            Ok(())
        })?;
    resolve_bodies(conn, out)
}

/// What [`seek_ingested_at`] found in one page.
#[derive(Debug, PartialEq, Eq)]
pub enum Seek {
    /// The position of the first event of the page ingested at or after the time.
    Found(Position),
    /// Every event of a full page is older. The search goes on past this position.
    More(Position),
    /// Every event up to the end of the store is older.
    End,
}

/// Looks at up to `limit` events past `after`, in position order, in `topic` or in every topic,
/// for the first one ingested at or after `ingested_at`. Tombstones are left out. `ingested_at`
/// need not rise with position (see [`read_range`]), so the search cannot skip ahead. It takes a
/// page at a time so that the caller can release the db between pages.
pub fn seek_ingested_at(
    conn: &Conn,
    topic: Option<&str>,
    ingested_at: i64,
    after: Option<Position>,
    limit: u64,
) -> Result<Seek, LimboError> {
    let mut found = None;
    let mut last = None;
    let mut seen = 0;
    let columns = [
        EVENT.col(LOG_INDEX),
        EVENT.col(PART),
        EVENT.col(INGESTED_AT),
    ];
    after_position(
        turso::select(Detached, columns).from(ES_EVENTS.alias(EVENT)),
        topic,
        after,
        limit,
    )
    .prepare(conn)?
    .query(|row| {
        let position = (row.get::<i64>(0)? as u64, row.get::<i64>(1)? as u32);
        if found.is_none() && row.get::<i64>(2)? >= ingested_at {
            found = Some(position);
        }
        last = Some(position);
        seen += 1;
        Ok(())
    })?;
    Ok(match (found, last) {
        (Some(found), _) => Seek::Found(found),
        (None, Some(last)) if seen == limit => Seek::More(last),
        _ => Seek::End,
    })
}

/// How many events lie past `after`, in `topic` or in every topic, counting no further than
/// `cap`, so that the answer costs at most `cap` rows however far behind `after` is.
pub fn count_after(
    conn: &Conn,
    topic: Option<&str>,
    after: Option<Position>,
    cap: u64,
) -> Result<u64, LimboError> {
    let inner = after_position(
        turso::select(Detached, [int_literal(1)]).from(ES_EVENTS.alias(EVENT)),
        topic,
        after,
        cap,
    );
    let mut count = 0;
    turso::select(Detached, [count_all()])
        .from(inner)
        .prepare(conn)?
        .query(|row| {
            count = row.get::<i64>(0)? as u64;
            Ok(())
        })?;
    Ok(count)
}

/// `head`, a select over `es_events e`, past the position `after`, leaving tombstones out, in
/// `topic` when it is set, in position order and limited to `limit` rows.
fn after_position(
    head: turso::Select<Detached, Sourced>,
    topic: Option<&str>,
    after: Option<Position>,
    limit: u64,
) -> turso::Select<Detached, Limited> {
    let (index, part) = after_bounds(after);
    let index = param(index);
    head.where_(
        EVENT
            .col(LOG_INDEX)
            .ge(&index)
            .and(
                EVENT
                    .col(LOG_INDEX)
                    .gt(&index)
                    .or(EVENT.col(PART).gt(val(part))),
            )
            .and(live())
            .and_opt(topic.map(|topic| EVENT.col(TOPIC).eq(val(topic)))),
    )
    .order_by([EVENT.col(LOG_INDEX), EVENT.col(PART)])
    .limit(val(saturating_i64(limit)))
}

/// Add one event to the checkpoint being received.
pub fn stage(conn: &Conn, event: EventRow) -> Result<(), LimboError> {
    conn.insert_into(ES_CHECKPOINT_STAGING)
        .columns(EVENT_COLUMNS)
        .values(row_values(event).map(val))
        .execute()
}

/// Discard the checkpoint being received: its events and bundles, and its projection rows
/// (`crate::storage::projection::STAGING_TABLE`).
pub fn clear_staging(conn: &Conn) -> Result<(), LimboError> {
    conn.delete().from(ES_CHECKPOINT_STAGING).execute()?;
    conn.delete()
        .from(ES_CHECKPOINT_STAGING_BUNDLES)
        .execute()?;
    crate::storage::projection::clear_staging(conn)
}

/// Replace the whole store with the staged checkpoint's bundles and events, and empty the
/// staging tables. A checkpoint install copies the staged projection rows first.
///
/// A checkpoint carries no link edges; `es_link_edges` is rebuilt from the events' stored
/// `es-links`.
/// Events are restored in position order, each followed by its own edges, so the skip rule in
/// [`insert_links`] sees what `apply()` saw: an edge whose target sits at a later position was
/// skipped when its source was applied, and is skipped here too.
pub fn replace_all_from_staging(conn: &Conn) -> Result<(), LimboError> {
    const PAGE: u64 = 256;
    /// Bundles can be large, so they move a few at a time.
    const BUNDLE_PAGE: u64 = 8;
    conn.delete().from(ES_LINK_EDGES).execute()?;
    conn.delete().from(ES_EVENTS).execute()?;
    conn.delete().from(ES_BUNDLES).execute()?;
    archive::clear_index(conn)?;
    pack::clear(conn)?;
    // The staged bundles are written as hot files. A pending scrub of an old hot file must not
    // reach the new file of the same log index, and no pack of the old state stays in use, so
    // the sweep removes those whole. The archive files' pending scrubs stay.
    archive::clear_hot_pending(conn)?;
    let mut from = 0;
    loop {
        let page = read_bundles(conn, STAGING_BUNDLES_TABLE, from, BUNDLE_PAGE)?;
        let Some(last) = page.last() else { break };
        from = last.log_index.saturating_add(1);
        for row in page {
            insert_bundle(conn, BUNDLES_TABLE, row)?;
        }
    }
    let mut after = None;
    loop {
        let page = read_page(conn, STAGING_TABLE, after, PAGE)?;
        let Some(last) = page.last() else { break };
        after = Some((last.log_index, last.part));
        for event in page {
            let headers: Headers = serde_json::from_slice(&event.headers).map_err(|e| {
                LimboError::ConversionError(format!("corrupt headers on event {}: {e}", event.id))
            })?;
            let links = links_in(&headers);
            let source_id = event.id.clone();
            insert(conn, event)?;
            insert_links(conn, &source_id, &links)?;
        }
    }
    clear_staging(conn)
}

/// A part's `es-links` entries, as `(link_key, target_id)` pairs.
///
/// Empty when the header is absent or is not a JSON object, and an entry whose value is not a
/// string is left out. Neither case is an error: Gate 1 and `structural_checks` already reject
/// such a header, and `apply()` must not return an error for one.
pub fn links_in(headers: &Headers) -> Vec<(String, String)> {
    let Some(raw) = headers.get(bundle::ES_LINKS) else {
        return Vec::new();
    };
    let Ok(map) = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(raw) else {
        return Vec::new();
    };
    map.into_iter()
        .filter_map(|(key, value)| match value {
            serde_json::Value::String(target) => Some((key, target)),
            _ => None,
        })
        .collect()
}

/// Record one edge per link from `source_id`, skipping any whose target is not stored or is a
/// tombstone.
///
/// The skip comes from the `SELECT ... FROM es_events WHERE id = ? AND deleted_by IS NULL`: a
/// missing or tombstoned target gives no row to insert, so the event is still stored, and a part
/// is never rejected because some other event expired or was evicted.
///
/// The result depends only on which ids are live in `es_events`, which every member sees
/// identically while it applies the log.
///
/// Runs on the caller's `conn`, so the edges commit or roll back with the event insert they
/// accompany: inside `apply()`'s part savepoint, or inside a checkpoint install's transaction.
pub fn insert_links(
    conn: &Conn,
    source_id: &str,
    links: &[(String, String)],
) -> Result<(), LimboError> {
    for (link_key, target_id) in links {
        conn.insert_into(ES_LINK_EDGES)
            .columns([LINK_KEY, TARGET_ID, SOURCE_ID])
            .select(
                turso::select(Detached, [val(link_key.as_str()), col(ID), val(source_id)])
                    .from(ES_EVENTS)
                    .where_(
                        col(ID)
                            .eq(val(target_id.as_str()))
                            .and(col(DELETED_BY).is_null()),
                    ),
            )
            .execute()?;
    }
    Ok(())
}

/// The events that link to `target_id`, each with the link key it matched under.
///
/// `link_key` narrows the result to one key. Ordered by the source's position, then by key, since
/// one source may link to the same target under several keys.
pub fn links_to(
    conn: &Conn,
    target_id: &str,
    link_key: Option<&str>,
) -> Result<Vec<(String, StoredEvent)>, LimboError> {
    links_to_of_kind(conn, target_id, link_key, None)
}

/// [`links_to`] narrowed to sources of `event_kind`. Bodies are resolved only for the sources
/// that match, so a caller inside `apply()` never reads the body of an event it did not ask for.
pub fn links_to_of_kind(
    conn: &Conn,
    target_id: &str,
    link_key: Option<&str>,
    event_kind: Option<&str>,
) -> Result<Vec<(String, StoredEvent)>, LimboError> {
    let mut columns = vec![LINK.col(LINK_KEY)];
    columns.extend(EVENT_COLUMNS.iter().map(|column| EVENT.col(column)));
    let columns: [Expr; 13] = columns
        .try_into()
        .expect("the link key and 12 event columns");
    let mut out = Vec::new();
    turso::select(Detached, columns)
        .from(ES_LINK_EDGES.alias(LINK))
        .join(
            ES_EVENTS.alias(EVENT),
            EVENT.col(ID).eq(LINK.col(SOURCE_ID)),
        )
        .where_(
            LINK.col(TARGET_ID)
                .eq(val(target_id))
                .and_opt(link_key.map(|key| LINK.col(LINK_KEY).eq(val(key))))
                .and_opt(event_kind.map(|kind| EVENT.col(EVENT_KIND).eq(val(kind)))),
        )
        .order_by([EVENT.col(LOG_INDEX), EVENT.col(PART), LINK.col(LINK_KEY)])
        .prepare(conn)?
        .query(|row| {
            out.push((row.get::<String>(0)?, event_at(row, 1)?));
            Ok(())
        })?;
    let (keys, reads): (Vec<_>, Vec<_>) = out.into_iter().unzip();
    Ok(keys.into_iter().zip(resolve_bodies(conn, reads)?).collect())
}

/// Does this table exist?
///
/// Reading `sqlite_master` for a table *name* is apply-visible: every table this
/// state machine has is created either by `init_statements`, which is identical on
/// every member, or by `apply()` itself. What would not be apply-visible is
/// which indexes back it or how it is physically laid out, and this asks
/// neither.
pub fn table_exists(conn: &Conn, name: &str) -> Result<bool, LimboError> {
    any_row(
        conn.select([int_literal(1)])
            .from(SQLITE_MASTER)
            .where_(
                col(TYPE)
                    .eq(text_literal("table"))
                    .and(col(NAME).eq(val(name))),
            )
            .limit(int_literal(1))
            .prepare()?,
    )
}

/// One bounded, deterministically ordered eviction chunk, in two steps
/// (`docs/adr/0023-ttl-expiry-tombstones-an-event.md`).
///
/// The pick (the `id IN (…)` subselect, [`doomed_ids`]) has the shape that
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs` measures; the statement around it is
/// a `SELECT`, and the writes that follow go one id at a time. Two properties of the pick matter.
/// **Bounded**, because the chunk runs on the single serial applier, and an unbounded
/// `DELETE` after a TTL reduction stalls the log for its whole duration.
/// **Ordered by `(delete_after, id)`**, because members may
/// legitimately differ in physical storage shape — so an unordered `LIMIT n`
/// removes whatever rows the plan reaches first, which is not a group-wide
/// constant. The `id` tiebreak is load-bearing on its own: a `topic.changed` with
/// `recalculateExisting: { mode: "absolute", deleteAfter }` stamps an arbitrary
/// number of rows with one identical `delete_after` (each `topic.ttl_recalc_chunk`
/// writes it row by row, with `UPDATE ... WHERE id = ?`), and without the tiebreak
/// the boundary *inside* that cohort is again a property of the plan.
///
/// The predicate is `<`, never `<=`: a row sitting exactly at the cutoff
/// survives. [`probe`] must spell it the same way, or the two disagree
/// about the boundary and the driver loop either spins or over-evicts.
///
/// `cutoff` and `max_events` are integer literals only in the pick, so that its text has the
/// shape the conformance test measures; the bundle half of the chunk binds them.
///
/// Live events and tombstones are picked together, in that one order and under that one bound,
/// before anything changes, so a chunk never deletes a tombstone that it made. Then:
///
/// 1. Each live event's range is overwritten with [`SHRED_BYTE`]. If `tombstone_ttl` gives its
///    topic `0`, its row is deleted, and its link edges go by cascade. Otherwise it becomes a
///    tombstone: `deleted_by` is [`bundle::ES_TTL_TIME_CHECK`], `headers` an empty list,
///    `delete_after` the cutoff plus the topic's tombstone TTL (unset when that is never), and its
///    link edges are deleted.
/// 2. Each tombstone's row is deleted.
///
/// A chunk also looks after `es_bundles` ([`BundleRow`]), in the same transaction. A bundle that
/// the picked events pointed into is deleted once no event, live or a tombstone, points into it
/// and its `unstored_delete_after` is unset or below the cutoff. Then at most `max_events`
/// bundles whose `unstored_delete_after` is below the cutoff are dealt with, ordered by
/// `(unstored_delete_after, log_index)` for the same reason as the events: one that no event
/// points into is deleted, and in any other the `unstored_ranges` are overwritten and both
/// columns cleared.
///
/// `applying` is the log index of the entry that carries the chunk. Its bundle row is not
/// written yet, so the ranges of expired events stored at that index are returned rather than
/// shredded here; see [`shred_doomed`].
///
/// Also returns each event that this chunk expired, whether it is now a tombstone or deleted,
/// in position order, for the expiry notice
/// (`docs/adr/0034-event-expiry-notices-are-ephemeral.md`).
///
/// A projection TTL chunk works the same way on a projection table, through
/// `crate::storage::projection::expire`, which picks its rows with the same predicate and order.
pub fn chunk(
    conn: &Conn,
    cutoff: i64,
    max_events: u64,
    applying: u64,
    mut tombstone_ttl: impl FnMut(&str) -> Result<Option<Duration>, LimboError>,
) -> Result<(Ranges, Vec<ExpiredEvent>), LimboError> {
    let mut due = Vec::new();
    conn.select([
        col(ID),
        col(TOPIC),
        col(DELETED_BY).is_null(),
        col(LOG_INDEX),
        col(PART_START),
        col(PART_END),
        col(PART),
    ])
    .from(ES_EVENTS)
    .where_(col(ID).in_(doomed_ids(cutoff, saturating_i64(max_events))))
    .query(|row| {
        due.push((
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<i64>(2)? != 0,
            row.get::<i64>(3)? as u64,
            (row.get::<i64>(4)? as usize, row.get::<i64>(5)? as usize),
            row.get::<i64>(6)? as u32,
        ));
        Ok(())
    })?;

    let mut announced = Vec::new();
    let mut ttls: BTreeMap<String, Option<Duration>> = BTreeMap::new();
    let mut expired: BTreeMap<u64, Ranges> = BTreeMap::new();
    let mut bundles = BTreeSet::new();
    let mut tombstoned = Vec::new();
    let mut deleted = Vec::new();
    for (id, topic, live, log_index, range, part) in due {
        bundles.insert(log_index);
        if !live {
            deleted.push(id);
            continue;
        }
        announced.push(ExpiredEvent {
            id: id.clone(),
            topic: topic.clone(),
            log_index,
            part,
        });
        expired.entry(log_index).or_default().push(range);
        let ttl = match ttls.get(&topic) {
            Some(&ttl) => ttl,
            None => {
                let ttl = tombstone_ttl(&topic)?;
                ttls.insert(topic, ttl);
                ttl
            }
        };
        if crate::storage::registry::keeps_tombstones(ttl) {
            tombstoned.push((id, crate::storage::registry::expires_at(cutoff, ttl)));
        } else {
            deleted.push(id);
        }
    }
    let (own, _) = shred_doomed(conn, expired, applying)?;
    for (id, delete_after) in tombstoned {
        tombstone(conn, &id, delete_after)?;
    }
    for id in deleted {
        conn.delete()
            .from(ES_EVENTS)
            .where_(col(ID).eq(val(id)))
            .execute()?;
    }
    bundles.remove(&applying);
    delete_unreferenced_bundles(conn, bundles, cutoff)?;
    evict_unstored(conn, cutoff, max_events)?;
    announced.sort_by_key(|event| (event.log_index, event.part));
    Ok((own, announced))
}

/// The pick of events to evict: the ids of the `limit` rows of `es_events` whose `delete_after` is
/// below `cutoff`, ordered by `(delete_after, id)`. `cutoff` and `limit` are written into the text.
fn doomed_ids(cutoff: i64, limit: i64) -> Query {
    turso::select(Detached, [ID])
        .from(ES_EVENTS)
        .where_(col(DELETE_AFTER).lt(int_literal(cutoff)))
        .order_by([DELETE_AFTER, ID])
        .limit(int_literal(limit))
        .into()
}

/// The stored headers of an event tombstone: an empty list.
pub(crate) fn tombstone_headers() -> Vec<u8> {
    serde_json::to_vec(&Headers::new()).expect("an empty header list is always serializable")
}

/// Step 1 of [`chunk`] for an event that its topic keeps a tombstone of: clear its headers, mark
/// it deleted by the TTL time check, expiring at `delete_after`, and delete its link edges.
fn tombstone(conn: &Conn, id: &str, delete_after: Option<i64>) -> Result<(), LimboError> {
    conn.update(ES_EVENTS)
        .set(HEADERS, val(tombstone_headers()))
        .set(DELETE_AFTER, val(delete_after))
        .set(DELETED_BY, val(bundle::ES_TTL_TIME_CHECK))
        .where_(col(ID).eq(val(id)))
        .execute()?;
    for column in [SOURCE_ID, TARGET_ID] {
        conn.delete()
            .from(ES_LINK_EDGES)
            .where_(col(column).eq(val(id)))
            .execute()?;
    }
    Ok(())
}

/// The bundle half of an events chunk; see [`chunk`].
fn evict_unstored(conn: &Conn, cutoff: i64, max_bundles: u64) -> Result<(), LimboError> {
    let mut due = Vec::new();
    conn.select(BUNDLE_META_COLUMNS)
        .from(ES_BUNDLES)
        .where_(col(UNSTORED_DELETE_AFTER).lt(val(cutoff)))
        .order_by([UNSTORED_DELETE_AFTER, LOG_INDEX])
        .limit(val(saturating_i64(max_bundles)))
        .query(|row| {
            due.push(bundle_at(row, false)?);
            Ok(())
        })?;
    let log_indexes: Vec<u64> = due.iter().map(|row| row.log_index).collect();
    for row in due {
        if let Some(unstored) = &row.unstored {
            shred(conn, row.log_index, &unstored.ranges)?;
        }
        conn.update(ES_BUNDLES)
            .set(UNSTORED_DELETE_AFTER, null())
            .set(UNSTORED_RANGES, null())
            .where_(col(LOG_INDEX).eq(val(row.log_index as i64)))
            .execute()?;
    }
    delete_unreferenced_bundles(conn, log_indexes, cutoff)
}

/// What a probe found.
///
/// Three states rather than a `bool`, because "this table holds nothing expired" and "there is no
/// such table" are not the same answer and must not produce the same behaviour. Collapsing them
/// makes a misconfigured projection type look exactly like a quiet one: the sweep stops, the pass
/// reports success, and that projection is never evicted for the lifetime of the process with
/// every signal saying the system is healthy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// At least one row sits below the cutoff.
    Expired,
    /// The table is there and has nothing to evict.
    Quiet,
    /// No such table.
    NoSuchTable,
}

/// Is there any row left for a chunk to take?
///
/// An existence probe rather than `count(*)`: the driver loop only branches on
/// zero/nonzero, and `count(*)` scans the whole backlog in exactly the
/// post-TTL-reduction case the loop exists to handle. The predicate must match
/// [`chunk`]'s exactly, and for a projection table `crate::storage::projection::expire`'s too.
/// See `chunk`'s note on `<`.
///
/// This runs *outside* `apply()`, so it may simply report a missing table, where a chunk inside
/// `apply()` has to fold it into a deterministic rejection.
///
/// `table` is the unquoted name, such as a namespaced type's `metrics.health_projections`
/// (`crate::topic::ProjectionTable::name()`, never its quoted `Display`). The existence check
/// binds it, and the query that follows quotes it.
pub fn probe(conn: &Conn, table: &str, cutoff: i64) -> Result<Probe, LimboError> {
    if !table_exists(conn, table)? {
        return Ok(Probe::NoSuchTable);
    }
    let mut found = any_row(
        conn.select([int_literal(1)])
            .from(table_ident(table)?)
            .where_(col(DELETE_AFTER).lt(int_literal(cutoff)))
            .limit(int_literal(1))
            .prepare()?,
    )?;
    // An events chunk also deals with bundles whose unstored parts are due (see [`chunk`]), so
    // one of those is work for it too.
    if !found && table == EVENTS_TABLE {
        found = any_row(
            conn.select([int_literal(1)])
                .from(ES_BUNDLES)
                .where_(col(UNSTORED_DELETE_AFTER).lt(int_literal(cutoff)))
                .limit(int_literal(1))
                .prepare()?,
        )?;
    }
    Ok(if found { Probe::Expired } else { Probe::Quiet })
}

/// Does the statement return a row?
fn any_row(stmt: PreparedStatement<'_, Conn, Rows>) -> Result<bool, LimboError> {
    let mut found = false;
    stmt.query(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// One ongoing chain purge: a row of `es_evict_purges`.
///
/// Inserted in the same `apply()` that stores its `events.evict_immediately` request, and removed
/// in the `apply()` of the chunk that leaves the chain empty. `(log_index, part)` is the request's
/// position, so ordering by it is request order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OngoingPurge {
    pub log_index: u64,
    pub part: u32,
    /// The request's `es-id`.
    pub request_id: String,
    pub start_of_chain: String,
    pub link_key: String,
}

fn purge_at(row: &turso_core::Row) -> Result<OngoingPurge, LimboError> {
    let log_index: i64 = row.get(0)?;
    let part: i64 = row.get(1)?;
    Ok(OngoingPurge {
        log_index: log_index as u64,
        part: part as u32,
        request_id: row.get::<String>(2)?,
        start_of_chain: row.get::<String>(3)?,
        link_key: row.get::<String>(4)?,
    })
}

/// Record an ongoing purge.
pub fn insert_purge(conn: &Conn, purge: &OngoingPurge) -> Result<(), LimboError> {
    conn.insert_into(ES_EVICT_PURGES)
        .columns(PURGE_COLUMNS)
        .values([
            val(purge.log_index as i64),
            val(purge.part as i64),
            val(purge.request_id.as_str()),
            val(purge.start_of_chain.as_str()),
            val(purge.link_key.as_str()),
        ])
        .execute()
}

fn collect_purges(
    stmt: PreparedStatement<'_, Conn, Rows>,
) -> Result<Vec<OngoingPurge>, LimboError> {
    let mut out = Vec::new();
    stmt.query(|row| {
        out.push(purge_at(row)?);
        Ok(())
    })?;
    Ok(out)
}

fn purges() -> turso::Select<Detached, Sourced> {
    turso::select(Detached, PURGE_COLUMNS).from(ES_EVICT_PURGES)
}

/// Every ongoing purge, in request order.
pub fn read_purges(conn: &Conn) -> Result<Vec<OngoingPurge>, LimboError> {
    collect_purges(purges().order_by([LOG_INDEX, PART]).prepare(conn)?)
}

/// The oldest ongoing purge: the one the purge loop works on next.
pub fn first_purge(conn: &Conn) -> Result<Option<OngoingPurge>, LimboError> {
    Ok(collect_purges(
        purges()
            .order_by([LOG_INDEX, PART])
            .limit(int_literal(1))
            .prepare(conn)?,
    )?
    .pop())
}

/// The oldest ongoing purge for this request id, if any.
///
/// "Oldest" matters only if one id names two requests: an evicted request's id is free to arrive
/// again (see [`contains`]), so a second request with the same id can be applied while the first
/// is still running. Both then resolve to the older row until it finishes.
pub fn purge_for_request(
    conn: &Conn,
    request_id: &str,
) -> Result<Option<OngoingPurge>, LimboError> {
    Ok(collect_purges(
        purges()
            .where_(col(REQUEST_ID).eq(val(request_id)))
            .order_by([LOG_INDEX, PART])
            .limit(int_literal(1))
            .prepare(conn)?,
    )?
    .pop())
}

/// Remove the purge recorded at this request position.
pub fn delete_purge(conn: &Conn, log_index: u64, part: u32) -> Result<(), LimboError> {
    conn.delete()
        .from(ES_EVICT_PURGES)
        .where_(
            col(LOG_INDEX)
                .eq(val(log_index as i64))
                .and(col(PART).eq(val(part as i64))),
        )
        .execute()
}

/// Replace every ongoing purge with a checkpoint's.
pub fn replace_purges(conn: &Conn, purges: &[OngoingPurge]) -> Result<(), LimboError> {
    conn.delete().from(ES_EVICT_PURGES).execute()?;
    for purge in purges {
        insert_purge(conn, purge)?;
    }
    Ok(())
}

/// One ongoing TTL recalculation: a row of `es_ttl_recalcs`.
///
/// Inserted in the same `apply()` that stores its `topic.changed { recalculateExisting }`, and
/// removed in the `apply()` of the `topic.ttl_recalc_chunk` that finds fewer rows left than its
/// bound. `(log_index, part)` is the `topic.changed` event's position, so ordering by it is log
/// order, and the position is also the upper bound: rows written at or after it already have
/// the new TTL, while rows from earlier parts of the same entry were written before the change
/// and are recalculated.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OngoingRecalc {
    pub log_index: u64,
    pub part: u32,
    /// The `topic.changed` event's `es-id`.
    pub request_id: String,
    pub topic: String,
    /// What the recalculation sets.
    pub target: RecalcTarget,
    /// Where the next chunk starts, and whether the rows are events or projection rows.
    pub cursor: RecalcCursor,
}

/// What a TTL recalculation sets, by mode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecalcTarget {
    /// Recompute each row from its base time and the TTLs after the change.
    Relative {
        /// The topic's TTL after the change, `None` meaning never.
        ttl: Option<Duration>,
        /// The projection type's tombstone TTL after the change, `None` meaning never.
        tombstone_ttl: Option<Duration>,
    },
    /// Set fixed timestamps. An absent one leaves that class of rows alone.
    Absolute {
        /// `deleteAfter`, for events and live projection rows.
        delete_after: Option<i64>,
        /// `tombstonePurgeAfter`, for projection tombstones.
        tombstone_purge_after: Option<i64>,
    },
}

impl RecalcTarget {
    pub fn mode(&self) -> RecalcMode {
        match self {
            Self::Relative { .. } => RecalcMode::Relative,
            Self::Absolute { .. } => RecalcMode::Absolute,
        }
    }
}

/// Where a TTL recalculation's next chunk starts. The variant says which table holds the rows,
/// so a chunk cannot move the cursor that the other kind of topic reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecalcCursor {
    /// An events topic: the position of the last event recomputed, `None` before the first chunk.
    Events(Option<Position>),
    /// A projection type: the id of the last row recomputed, `None` before the first chunk.
    Projection(Option<String>),
}

fn recalc_at(row: &turso_core::Row) -> Result<OngoingRecalc, LimboError> {
    let log_index = row.get::<i64>(0)? as u64;
    let part = row.get::<i64>(1)? as u32;
    let recalc_conversion = |why: &str| {
        LimboError::ConversionError(format!("es_ttl_recalcs row ({log_index}, {part}): {why}"))
    };
    let mode: String = row.get(5)?;
    let target = match RecalcMode::parse(&mode) {
        Some(RecalcMode::Relative) => RecalcTarget::Relative {
            ttl: nullable_int_at(row, 6)?
                .map(|millis| duration_of_millis(millis, "ttl_millis"))
                .transpose()
                .map_err(|why| recalc_conversion(&why))?,
            tombstone_ttl: nullable_int_at(row, 7)?
                .map(|millis| duration_of_millis(millis, "tombstone_ttl_millis"))
                .transpose()
                .map_err(|why| recalc_conversion(&why))?,
        },
        Some(RecalcMode::Absolute) => RecalcTarget::Absolute {
            delete_after: nullable_int_at(row, 8)?,
            tombstone_purge_after: nullable_int_at(row, 9)?,
        },
        None => return Err(recalc_conversion(&format!("unknown mode {mode:?}"))),
    };
    let cursor_position = match (nullable_int_at(row, 10)?, nullable_int_at(row, 11)?) {
        (Some(log_index), Some(part)) => Some((log_index as u64, part as u32)),
        (None, None) => None,
        _ => return Err(recalc_conversion("the cursor is half null")),
    };
    let cursor_id = match row.get::<&Value>(12)? {
        Value::Null => None,
        Value::Text(text) => Some(text.as_str().to_string()),
        other => {
            return Err(recalc_conversion(&format!(
                "cursor_id is {other:?}, expected text or null"
            )))
        }
    };
    let cursor = match (row.get::<i64>(4)? != 0, cursor_position, cursor_id) {
        (false, position, None) => RecalcCursor::Events(position),
        (true, None, id) => RecalcCursor::Projection(id),
        _ => {
            return Err(recalc_conversion(
                "the cursor does not match the kind of topic",
            ))
        }
    };
    Ok(OngoingRecalc {
        log_index,
        part,
        request_id: row.get::<String>(2)?,
        topic: row.get::<String>(3)?,
        target,
        cursor,
    })
}

/// A stored TTL in milliseconds. A negative value is an error that names `column`, because
/// reading it as zero would make the recalculation expire everything at once.
fn duration_of_millis(millis: i64, column: &str) -> Result<Duration, String> {
    u64::try_from(millis)
        .map(Duration::from_millis)
        .map_err(|_| format!("{column} is negative: {millis}"))
}

/// Record an ongoing TTL recalculation.
pub fn insert_recalc(conn: &Conn, recalc: &OngoingRecalc) -> Result<(), LimboError> {
    let (ttl_millis, tombstone_ttl_millis, delete_after, tombstone_purge_after) =
        match recalc.target {
            RecalcTarget::Relative { ttl, tombstone_ttl } => (
                ttl.map(crate::bundle::duration::as_millis_i64),
                tombstone_ttl.map(crate::bundle::duration::as_millis_i64),
                None,
                None,
            ),
            RecalcTarget::Absolute {
                delete_after,
                tombstone_purge_after,
            } => (None, None, delete_after, tombstone_purge_after),
        };
    let (as_projection, cursor_position, cursor_id) = match &recalc.cursor {
        RecalcCursor::Events(position) => (false, *position, None),
        RecalcCursor::Projection(id) => (true, None, id.as_deref()),
    };
    conn.insert_into(ES_TTL_RECALCS)
        .columns(RECALC_COLUMNS)
        .values([
            val(recalc.log_index as i64),
            val(recalc.part as i64),
            val(recalc.request_id.as_str()),
            val(recalc.topic.as_str()),
            val(as_projection),
            val(recalc.target.mode().as_str()),
            val(ttl_millis),
            val(tombstone_ttl_millis),
            val(delete_after),
            val(tombstone_purge_after),
            val(cursor_position.map(|(log_index, _)| log_index as i64)),
            val(cursor_position.map(|(_, part)| part as i64)),
            val(cursor_id),
        ])
        .execute()
}

fn collect_recalcs(
    stmt: PreparedStatement<'_, Conn, Rows>,
) -> Result<Vec<OngoingRecalc>, LimboError> {
    let mut out = Vec::new();
    stmt.query(|row| {
        out.push(recalc_at(row)?);
        Ok(())
    })?;
    Ok(out)
}

fn recalcs() -> turso::Select<Detached, Sourced> {
    turso::select(Detached, RECALC_COLUMNS).from(ES_TTL_RECALCS)
}

/// The condition that picks the recalculation at `(log_index, part)`.
fn recalc_at_position((log_index, part): Position) -> Expr {
    col(LOG_INDEX)
        .eq(val(log_index as i64))
        .and(col(PART).eq(val(part as i64)))
}

/// Every ongoing TTL recalculation, in log order.
pub fn read_recalcs(conn: &Conn) -> Result<Vec<OngoingRecalc>, LimboError> {
    collect_recalcs(recalcs().order_by([LOG_INDEX, PART]).prepare(conn)?)
}

/// The oldest ongoing TTL recalculation: the one the TTL loop works on next.
pub fn first_recalc(conn: &Conn) -> Result<Option<OngoingRecalc>, LimboError> {
    Ok(collect_recalcs(
        recalcs()
            .order_by([LOG_INDEX, PART])
            .limit(int_literal(1))
            .prepare(conn)?,
    )?
    .pop())
}

/// The ongoing TTL recalculation recorded at this position, if any.
pub fn recalc(conn: &Conn, key: Position) -> Result<Option<OngoingRecalc>, LimboError> {
    Ok(collect_recalcs(recalcs().where_(recalc_at_position(key)).prepare(conn)?)?.pop())
}

/// Move the events cursor of the TTL recalculation recorded at `(log_index, part)` to `cursor`.
pub fn set_recalc_events_cursor(
    conn: &Conn,
    key: Position,
    cursor: Position,
) -> Result<(), LimboError> {
    conn.update(ES_TTL_RECALCS)
        .set(CURSOR_LOG_INDEX, val(cursor.0 as i64))
        .set(CURSOR_PART, val(cursor.1 as i64))
        .where_(recalc_at_position(key).and(col(AS_PROJECTION).eq(int_literal(0))))
        .execute()
}

/// Move the projection cursor of the TTL recalculation recorded at `(log_index, part)` to row
/// `cursor`.
pub fn set_recalc_projection_cursor(
    conn: &Conn,
    key: Position,
    cursor: &str,
) -> Result<(), LimboError> {
    conn.update(ES_TTL_RECALCS)
        .set(CURSOR_ID, val(cursor))
        .where_(recalc_at_position(key).and(col(AS_PROJECTION).eq(int_literal(1))))
        .execute()
}

/// Remove the TTL recalculation recorded at this position.
pub fn delete_recalc(conn: &Conn, key: Position) -> Result<(), LimboError> {
    conn.delete()
        .from(ES_TTL_RECALCS)
        .where_(recalc_at_position(key))
        .execute()
}

/// Replace every ongoing TTL recalculation with a checkpoint's.
pub fn replace_recalcs(conn: &Conn, recalcs: &[OngoingRecalc]) -> Result<(), LimboError> {
    conn.delete().from(ES_TTL_RECALCS).execute()?;
    for recalc in recalcs {
        insert_recalc(conn, recalc)?;
    }
    Ok(())
}

/// An event that a TTL recalculation chunk recomputes, as [`recalc_events_page`] returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecalcEvent {
    pub id: String,
    pub position: Position,
    /// The event's headers, JSON-encoded, from which the chunk reads its `es-ttl`.
    pub headers: Vec<u8>,
    pub ingested_at: i64,
}

/// The next events of `topic` that a TTL recalculation recomputes: at most `limit` events whose
/// position is below `bound`, the `topic.changed`'s own position, and after `after`, in position
/// order. An event stored at or after `bound` already has the new TTL, so it is left out, and so
/// is a tombstone, which keeps the purge time that its TTL chunk gave it.
///
/// A plain bounded `SELECT`, served by the `(topic, log_index)` index; the caller computes each
/// event's new `delete_after` and writes it with [`set_delete_after`].
pub fn recalc_events_page(
    conn: &Conn,
    topic: &str,
    (bound_log_index, bound_part): Position,
    after: Option<Position>,
    limit: u64,
) -> Result<Vec<RecalcEvent>, LimboError> {
    let bound_index = param(saturating_i64(bound_log_index));
    let before = col(LOG_INDEX).lt(&bound_index).or(col(LOG_INDEX)
        .eq(&bound_index)
        .and(col(PART).lt(val(bound_part as i64))));
    let past = after.map(|(log_index, part)| {
        let index = param(saturating_i64(log_index));
        col(LOG_INDEX).gt(&index).or(col(LOG_INDEX)
            .eq(&index)
            .and(col(PART).gt(val(part as i64))))
    });
    let mut out = Vec::new();
    conn.select([ID, LOG_INDEX, PART, HEADERS, INGESTED_AT])
        .from(ES_EVENTS)
        .where_(
            col(TOPIC)
                .eq(val(topic))
                .and(col(DELETED_BY).is_null())
                .and(before)
                .and_opt(past),
        )
        .order_by([LOG_INDEX, PART])
        .limit(val(saturating_i64(limit)))
        .query(|row| {
            out.push(RecalcEvent {
                id: row.get::<String>(0)?,
                position: (row.get::<i64>(1)? as u64, row.get::<i64>(2)? as u32),
                headers: blob_at(row, 3)?,
                ingested_at: row.get::<i64>(4)?,
            });
            Ok(())
        })?;
    Ok(out)
}

/// Sets event `id`'s `delete_after`, leaving the rest of its row as it is.
pub fn set_delete_after(
    conn: &Conn,
    id: &str,
    delete_after: Option<i64>,
) -> Result<(), LimboError> {
    conn.update(ES_EVENTS)
        .set(DELETE_AFTER, val(delete_after))
        .where_(col(ID).eq(val(id)))
        .execute()
}

/// Set one group configuration key, replacing any earlier value.
pub fn set_config(conn: &Conn, key: &str, value: &str) -> Result<(), LimboError> {
    conn.insert_into(ES_GROUP_CONFIG)
        .or_replace()
        .columns([KEY, VALUE])
        .values([val(key), val(value)])
        .execute()
}

/// One group configuration key's value, if it has been set.
pub fn config_value(conn: &Conn, key: &str) -> Result<Option<String>, LimboError> {
    let mut value = None;
    conn.select([VALUE])
        .from(ES_GROUP_CONFIG)
        .where_(col(KEY).eq(val(key)))
        .query(|row| {
            value = Some(row.get::<String>(0)?);
            Ok(())
        })?;
    Ok(value)
}

/// Every group configuration key and its value.
pub fn read_config(conn: &Conn) -> Result<BTreeMap<String, String>, LimboError> {
    let mut config = BTreeMap::new();
    conn.select([KEY, VALUE])
        .from(ES_GROUP_CONFIG)
        .query(|row| {
            config.insert(row.get::<String>(0)?, row.get::<String>(1)?);
            Ok(())
        })?;
    Ok(config)
}

/// Replace the whole group configuration with a checkpoint's.
pub fn replace_config(conn: &Conn, config: &BTreeMap<String, String>) -> Result<(), LimboError> {
    conn.delete().from(ES_GROUP_CONFIG).execute()?;
    for (key, value) in config {
        set_config(conn, key, value)?;
    }
    Ok(())
}

/// The chain under one link key: `?1` and every event that links to a member under `?2`,
/// transitively. `UNION`, not `UNION ALL`, so a self-link or a cycle ends the walk.
fn chain_cte(root: &str, link_key: &str) -> Cte {
    Cte::new(
        CHAIN,
        [ID],
        turso::select(Detached, [val(root)]).union(
            turso::select(Detached, [EVENT.col(SOURCE_ID)])
                .from(ES_LINK_EDGES.alias(EVENT))
                .join(
                    CHAIN.alias(CHAIN_MEMBER),
                    EVENT.col(TARGET_ID).eq(CHAIN_MEMBER.col(ID)),
                )
                .where_(EVENT.col(LINK_KEY).eq(val(link_key))),
        ),
    )
}

/// The live events that are members of `chain`.
fn in_chain() -> Expr {
    col(ID)
        .in_(turso::select(Detached, [ID]).from(CHAIN))
        .and(col(DELETED_BY).is_null())
}

/// How many members of the chain from `root` under `link_key` are still stored and live.
///
/// Counts live events rather than `chain` rows, because the seed `SELECT ?1` puts the root into
/// `chain` even once the root is gone or is a tombstone. A tombstone has no link edges, so the
/// root is the only tombstone that the walk can reach. Spelled as the companion query in
/// `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`.
pub fn chain_count(conn: &Conn, root: &str, link_key: &str) -> Result<u64, LimboError> {
    let mut count = 0;
    conn.with_recursive(chain_cte(root, link_key))
        .select([count_all()])
        .from(ES_EVENTS)
        .where_(in_chain())
        .query(|row| {
            count = row.get::<i64>(0)?;
            Ok(())
        })?;
    Ok(count as u64)
}

/// Delete the newest `max_events` live members of the chain from `root` under `link_key`. A
/// tombstoned root is left to its own TTL, so that dedup still refuses its id.
///
/// The statement is the one `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`
/// measures. Newest first by `(log_index, part)`: an edge is recorded only when its target is
/// already stored, so every member is newer than the member it links to, and what a chunk leaves
/// behind is still connected to the root. The root goes last. `ORDER BY`/`LIMIT` sit in a
/// subselect because turso's translator refuses them directly on a `DELETE`; that is the design,
/// not a fallback. Edges of deleted events go by `ON DELETE CASCADE`.
///
/// As in [`chunk`], the same subselect first finds the doomed events so that their ranges in
/// `es_bundles` are overwritten with [`SHRED_BYTE`], and a bundle that no event points into any
/// more is deleted afterwards unless its `unstored_delete_after` is at or after `now`, the
/// chunk entry's `es-ingested-at`. The ranges of doomed events stored at `applying`, the chunk
/// entry's own log index, are returned rather than shredded, as in [`chunk`].
pub fn chain_chunk(
    conn: &Conn,
    root: &str,
    link_key: &str,
    max_events: u64,
    now: i64,
    applying: u64,
) -> Result<Ranges, LimboError> {
    // One chain and one pick of the newest members go into both statements.
    let chain = chain_cte(root, link_key);
    let doomed: Query = turso::select(Detached, [ID])
        .from(ES_EVENTS)
        .where_(in_chain())
        .order_by([col(LOG_INDEX).desc(), col(PART).desc()])
        .limit(val(saturating_i64(max_events)))
        .into();
    let found = conn
        .with_recursive(chain.clone())
        .select([LOG_INDEX, PART_START, PART_END])
        .from(ES_EVENTS)
        .where_(col(ID).in_(doomed.clone()))
        .prepare()?;
    let doomed_ranges = ranges_by_bundle(found)?;
    let (own, others) = shred_doomed(conn, doomed_ranges, applying)?;

    conn.with_recursive(chain)
        .delete()
        .from(ES_EVENTS)
        .where_(col(ID).in_(doomed))
        .execute()?;
    delete_unreferenced_bundles(conn, others, now)?;
    Ok(own)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_stored_ttl_is_an_error_that_names_its_column() {
        assert_eq!(
            duration_of_millis(1_500, "ttl_millis"),
            Ok(Duration::from_millis(1_500))
        );
        for column in ["ttl_millis", "tombstone_ttl_millis"] {
            let error = duration_of_millis(-1, column).expect_err("negative");
            assert!(error.contains(column), "{error}");
        }
    }

    /// A db written before `es_bundles`, whose `es_events` holds each body in a `body` column,
    /// must be refused when it is opened, with the message that says to delete it, rather than
    /// failing on the first read with a missing-column error.
    #[test]
    fn a_store_from_before_the_bundle_table_is_refused_when_it_is_opened() {
        use crate::storage::{log, state_machine, turso_db, Storage};
        use std::sync::Arc;

        /// `es_events` and `es_checkpoint_staging` as they were before `es_bundles`: the three
        /// range columns are one `body` column.
        fn old_events(table: Ident, id: Column, keyed: bool) -> TursoStatement<NoRows> {
            let table = create_table(table)
                .column(id)
                .column(integer(LOG_INDEX).not_null())
                .column(integer(PART).not_null())
                .column(text(TOPIC).not_null())
                .column(text(EVENT_KIND).not_null())
                .column(blob(HEADERS).not_null())
                .column(blob(Ident::from_static("body")).not_null())
                .column(integer(INGESTED_AT).not_null())
                .column(integer(DELETE_AFTER))
                .column(text(DELETED_BY));
            if keyed {
                table.primary_key([LOG_INDEX, PART]).build()
            } else {
                table.build()
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().expect("platform io"));
        let storage = Storage::new(io, dir.path().join("group.db").to_str().expect("utf8"));
        let mut replaced = 0;
        let old_init: Vec<TursoStatement<NoRows>> = log::init_statements()
            .into_iter()
            .chain(state_machine::init_statements())
            .filter(|statement| !statement.sql().as_str().contains("_bundles"))
            .map(|statement| {
                let sql = statement.sql().as_str();
                if sql.starts_with(r#"CREATE TABLE IF NOT EXISTS "es_events" ("#) {
                    replaced += 1;
                    old_events(ES_EVENTS, text(ID).primary_key(), false)
                } else if sql.starts_with(r#"CREATE TABLE IF NOT EXISTS "es_checkpoint_staging" ("#)
                {
                    replaced += 1;
                    old_events(ES_CHECKPOINT_STAGING, text(ID).not_null(), true)
                } else {
                    statement
                }
            })
            .collect();
        assert_eq!(replaced, 2);
        let old_tables: Vec<&str> = log::TABLES
            .iter()
            .chain(state_machine::TABLES)
            .copied()
            .filter(|table| *table != BUNDLES_TABLE && *table != STAGING_BUNDLES_TABLE)
            .collect();
        turso_db::open(&storage, &old_tables, &old_init, &[], |_, _| Ok(())).expect("old layout");

        let err = crate::storage::open(
            &storage,
            crate::types::GroupId::nil(),
            crate::types::NodeId::now_v7(),
        )
        .err()
        .expect("the old layout must be refused");

        assert!(err.to_string().contains("older layout"), "{err:#}");
    }

    #[test]
    fn binding_an_event_moves_its_headers_rather_than_copying_them() {
        let event = EventRow {
            id: "id".to_string(),
            log_index: 1,
            part: 0,
            topic: "t".to_string(),
            event_kind: "k".to_string(),
            headers: b"[]".to_vec(),
            span: PartSpan::default(),
            ingested_at: 0,
            delete_after: None,
            deleted_by: None,
        };
        let headers = event.headers.as_ptr();

        let values = row_values(event);

        let Bound::Blob(bound_headers) = &values[5] else {
            panic!("headers should bind as a blob, got {:?}", values[5]);
        };
        assert_eq!(bound_headers.as_ptr(), headers);
    }

    #[test]
    fn links_in_reads_string_entries_and_ignores_a_malformed_header() {
        let links = |value: &str| {
            let mut headers = Headers::new();
            headers.push(bundle::ES_LINKS, value.to_string());
            links_in(&headers)
        };

        assert_eq!(links_in(&Headers::new()), vec![]);
        assert_eq!(
            links(r#"{"actor":"a","physical":"b","count":3}"#),
            vec![
                ("actor".to_string(), "a".to_string()),
                ("physical".to_string(), "b".to_string()),
            ]
        );
        assert_eq!(links("not json"), vec![]);
        assert_eq!(links(r#"["a"]"#), vec![]);
    }

    /// Events in topic `t`, as `(log_index, part, ingested_at)`, stored with the production schema.
    fn store_with(events: &[(u64, u32, i64)]) -> crate::storage::turso_db::Handle {
        let (db, _) = crate::storage::turso_db::open(
            &crate::storage::turso_db::scratch_storage(),
            TABLES,
            &init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        let db = db.handle("test");
        let tx = db.blocking_begin().expect("begin");
        for &(log_index, part, ingested_at) in events {
            let event = EventRow {
                id: format!("{log_index}.{part}"),
                log_index,
                part,
                topic: "t".to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                span: PartSpan::default(),
                ingested_at,
                delete_after: None,
                deleted_by: None,
            };
            insert(&tx, event).expect("insert");
            let bundle = BundleRow {
                log_index,
                bytes: b"-".to_vec(),
                unstored: None,
            };
            insert_bundle(&tx, BUNDLES_TABLE, bundle).expect("insert bundle");
        }
        tx.commit().expect("commit");
        db
    }

    fn ids_in_range(db: &crate::storage::turso_db::Handle, range: EventRange) -> Vec<String> {
        read_range(&db.blocking_read().expect("read guard"), "t", &range)
            .expect("read")
            .into_iter()
            .map(|event| event.id)
            .collect()
    }

    /// A chunk returns each event that it expires, whether the event is left as a tombstone or
    /// deleted. A later chunk that removes the tombstone returns nothing.
    #[test]
    fn a_chunk_returns_each_event_once_when_it_stops_being_live() {
        let db = store_with(&[]);
        let tx = db.blocking_begin().expect("begin");
        for (part, id, topic) in [(0, "tombstoned", "kept"), (1, "deleted", "none")] {
            let event = EventRow {
                id: id.to_string(),
                log_index: 1,
                part,
                topic: topic.to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                span: PartSpan::default(),
                ingested_at: 0,
                delete_after: Some(10),
                deleted_by: None,
            };
            insert(&tx, event).expect("insert");
        }
        let bundle = BundleRow {
            log_index: 1,
            bytes: b"-".to_vec(),
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, bundle).expect("insert bundle");
        let ttl = |topic: &str| {
            Ok(Some(if topic == "kept" {
                Duration::from_secs(1)
            } else {
                Duration::ZERO
            }))
        };
        let rows = || {
            let mut ids = Vec::new();
            tx.select([col(ID)])
                .from(ES_EVENTS)
                .query(|row| {
                    ids.push(row.get::<String>(0)?);
                    Ok(())
                })
                .expect("select");
            ids
        };
        let expired = |id: &str, topic: &str, part| ExpiredEvent {
            id: id.to_string(),
            topic: topic.to_string(),
            log_index: 1,
            part,
        };

        let (_, announced) = chunk(&tx, 100, 10, 99, ttl).expect("chunk");
        assert_eq!(
            announced,
            vec![
                expired("tombstoned", "kept", 0),
                expired("deleted", "none", 1),
            ]
        );
        assert_eq!(rows(), vec!["tombstoned"]);

        let (_, announced) = chunk(&tx, 100_000, 10, 100, ttl).expect("chunk");
        assert_eq!(announced, vec![]);
        assert_eq!(rows(), Vec::<String>::new());
        tx.rollback().expect("rollback");
    }

    /// `ingested_at` can go backwards after a leader change. The read stops at the first event past the
    /// bound rather than skipping it, so a later event with an earlier time is not returned.
    #[test]
    fn a_time_bound_stops_the_read_rather_than_filtering() {
        let db = store_with(&[(1, 0, 100), (2, 0, 300), (3, 0, 200)]);
        let until = |at| EventRange {
            until: Some(Until::IngestedAt(at)),
            ..EventRange::default()
        };

        assert_eq!(ids_in_range(&db, until(250)), vec!["1.0"]);
        assert_eq!(ids_in_range(&db, until(100)), vec!["1.0"]);
        assert_eq!(ids_in_range(&db, until(99)), Vec::<String>::new());
    }

    /// A page can start partway through an entry, and a count stops at its cap.
    #[test]
    fn read_after_pages_from_a_position_and_count_after_is_capped() {
        let db = store_with(&[(5, 0, 0), (5, 1, 0), (5, 2, 0), (7, 0, 0)]);
        let conn = db.blocking_read().expect("read guard");
        let ids = |topic, after, limit| -> Vec<String> {
            read_after(&conn, topic, after, limit)
                .expect("read")
                .into_iter()
                .map(|event| event.id)
                .collect()
        };

        assert_eq!(ids(None, None, 2), vec!["5.0", "5.1"]);
        assert_eq!(ids(Some("t"), Some((5, 1)), 10), vec!["5.2", "7.0"]);
        assert_eq!(ids(None, Some((5, u32::MAX)), 10), vec!["7.0"]);
        assert_eq!(ids(Some("other"), None, 10), Vec::<String>::new());

        assert_eq!(count_after(&conn, None, None, 10).expect("count"), 4);
        assert_eq!(count_after(&conn, Some("t"), None, 3).expect("count"), 3);
        assert_eq!(
            count_after(&conn, Some("other"), None, 3).expect("count"),
            0
        );
    }

    /// The search for a time goes on page by page, and finds the first event in position order
    /// even when a later one is older.
    #[test]
    fn seek_ingested_at_pages_until_it_finds_the_time() {
        let db = store_with(&[(1, 0, 100), (2, 0, 100), (3, 0, 300), (4, 0, 200)]);
        let conn = db.blocking_read().expect("read guard");
        let seek = |at, after| seek_ingested_at(&conn, None, at, after, 2).expect("seek");

        assert_eq!(seek(200, None), Seek::More((2, 0)));
        assert_eq!(seek(200, Some((2, 0))), Seek::Found((3, 0)));
        assert_eq!(seek(400, Some((2, 0))), Seek::More((4, 0)));
        assert_eq!(seek(400, Some((4, 0))), Seek::End);
        assert_eq!(seek(400, Some((3, 0))), Seek::End);
    }

    #[test]
    fn events_in_one_entry_come_back_in_part_order_and_length_can_split_the_entry() {
        let db = store_with(&[(5, 2, 0), (5, 0, 0), (5, 1, 0), (7, 0, 0)]);

        assert_eq!(
            ids_in_range(&db, EventRange::default()),
            vec!["5.0", "5.1", "5.2", "7.0"]
        );
        assert_eq!(
            ids_in_range(
                &db,
                EventRange {
                    length: Some(2),
                    ..EventRange::default()
                }
            ),
            vec!["5.0", "5.1"]
        );
        // Resuming with the split entry's index skips its last event; see `EventRange::since`.
        assert_eq!(
            ids_in_range(
                &db,
                EventRange {
                    since: Some(5),
                    ..EventRange::default()
                }
            ),
            vec!["7.0"]
        );
    }

    /// An event stored at a log index with no `es_bundles` row has nowhere to be shredded, so a
    /// purge of it fails with a storage error rather than deleting it unshredded.
    #[test]
    fn a_purge_of_an_event_whose_bundle_row_is_missing_is_a_storage_error() {
        let db = store_with(&[(1, 0, 0)]);
        let tx = db.blocking_begin().expect("begin");
        tx.delete()
            .from(ES_BUNDLES)
            .where_(col(LOG_INDEX).eq(val(1)))
            .execute()
            .expect("delete the bundle row");

        let err = chain_chunk(&tx, "1.0", "actor", 10, 0, 2)
            .expect_err("a purge with no row to shred in must fail");

        assert!(err.to_string().contains("has no es_bundles row"), "{err}");
        tx.rollback().expect("rollback");
    }

    #[test]
    fn bounds_past_i64_max_saturate() {
        let db = store_with(&[(1, 0, 0), (2, 0, 0)]);

        let since_max = EventRange {
            since: Some(u64::MAX),
            ..EventRange::default()
        };
        assert_eq!(ids_in_range(&db, since_max), Vec::<String>::new());
        let length_max = EventRange {
            length: Some(u64::MAX),
            ..EventRange::default()
        };
        assert_eq!(ids_in_range(&db, length_max), vec!["1.0", "2.0"]);
    }

    /// A recalculation row whose cursor is half null, or does not match the kind of topic, is a
    /// storage error rather than a cursor that quietly restarts the recalculation.
    #[test]
    fn a_malformed_recalculation_cursor_is_a_conversion_error() {
        for (as_projection, cursor_log_index, cursor_part, cursor_id, expected) in [
            (0, val(1), null(), null(), "the cursor is half null"),
            (
                0,
                null(),
                null(),
                val("row"),
                "the cursor does not match the kind of topic",
            ),
            (
                1,
                val(1),
                val(0),
                null(),
                "the cursor does not match the kind of topic",
            ),
        ] {
            let db = store_with(&[]);
            let tx = db.blocking_begin().expect("begin");
            tx.insert_into(ES_TTL_RECALCS)
                .columns(RECALC_COLUMNS)
                .values([
                    val(5),
                    val(0),
                    val("request"),
                    val("t"),
                    val(as_projection),
                    val("relative"),
                    val(1000),
                    null(),
                    null(),
                    null(),
                    cursor_log_index,
                    cursor_part,
                    cursor_id,
                ])
                .execute()
                .expect("insert");
            tx.commit().expect("commit");

            let err = read_recalcs(&db.blocking_read().expect("read guard"))
                .expect_err("a malformed cursor must not read");

            match err {
                LimboError::ConversionError(message) => assert!(
                    message.contains(expected),
                    "{message:?} should contain {expected:?}"
                ),
                other => panic!("expected a ConversionError, got {other:?}"),
            }
        }
    }
}
