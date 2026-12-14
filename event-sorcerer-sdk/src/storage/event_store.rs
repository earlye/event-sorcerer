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

use serde::{Deserialize, Serialize};
use turso_core::{LimboError, Value};

use crate::storage::turso_db::{Conn, Prepared, Sql};
use crate::topic::quote_identifier;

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
/// `es_bundles` holds each applied bundle's bytes as they were logged, keyed by log index, and
/// `es_events` points into it: `part_start`, `body_start` and `part_end` are the event's
/// [`PartSpan`] within the row's `bytes`. An event's body is read from there, so the bytes are
/// stored once, and the parsed `headers` beside them are what reads filter on. See
/// [`BundleRow`] for when a row exists and for its `unstored_*` columns, and [`SHRED_BYTE`] for
/// what a purge does to the bytes. Nothing here ever changes `es_raft_log`.
///
/// `es_checkpoint_staging` holds the events of a checkpoint that this member is receiving, with
/// `es_events`'s columns, and `es_checkpoint_staging_bundles` holds their bundles, with
/// `es_bundles`'s columns, until [`replace_all_from_staging`] swaps them in
/// (`crate::storage::checkpoint`). The events table has no `id` index: rows arrive in position
/// order, and are read back only in that order.
pub const INIT_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS es_bundles ( \
        log_index INTEGER PRIMARY KEY, \
        bytes BLOB NOT NULL, \
        unstored_delete_after INTEGER, \
        unstored_ranges TEXT \
    ); \
    CREATE INDEX IF NOT EXISTS es_bundles_unstored_delete_after \
        ON es_bundles (unstored_delete_after, log_index); \
    CREATE TABLE IF NOT EXISTS es_events ( \
        id TEXT PRIMARY KEY, \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        topic TEXT NOT NULL, \
        event_kind TEXT NOT NULL, \
        headers BLOB NOT NULL, \
        part_start INTEGER NOT NULL, \
        body_start INTEGER NOT NULL, \
        part_end INTEGER NOT NULL, \
        ingested_at INTEGER NOT NULL, \
        delete_after INTEGER, \
        deleted_by TEXT \
    ); \
    CREATE INDEX IF NOT EXISTS es_events_topic_log_index ON es_events (topic, log_index); \
    CREATE INDEX IF NOT EXISTS es_events_delete_after_id ON es_events (delete_after, id); \
    CREATE INDEX IF NOT EXISTS es_events_position ON es_events (log_index, part); \
    CREATE TABLE IF NOT EXISTS es_link_edges ( \
        link_key TEXT NOT NULL, \
        target_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE, \
        source_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE, \
        PRIMARY KEY (target_id, link_key, source_id) \
    ); \
    CREATE INDEX IF NOT EXISTS es_link_edges_source_id ON es_link_edges (source_id); \
    CREATE TABLE IF NOT EXISTS es_evict_purges ( \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        request_id TEXT NOT NULL, \
        start_of_chain TEXT NOT NULL, \
        link_key TEXT NOT NULL, \
        PRIMARY KEY (log_index, part) \
    ); \
    CREATE TABLE IF NOT EXISTS es_ttl_recalcs ( \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        request_id TEXT NOT NULL, \
        topic TEXT NOT NULL, \
        as_projection INTEGER NOT NULL, \
        mode TEXT NOT NULL, \
        ttl_millis INTEGER, \
        tombstone_ttl_millis INTEGER, \
        delete_after INTEGER, \
        tombstone_purge_after INTEGER, \
        cursor_log_index INTEGER, \
        cursor_part INTEGER, \
        cursor_id TEXT, \
        PRIMARY KEY (log_index, part) \
    ); \
    CREATE TABLE IF NOT EXISTS es_group_config ( \
        key TEXT PRIMARY KEY, \
        value TEXT NOT NULL \
    ); \
    CREATE TABLE IF NOT EXISTS es_checkpoint_staging ( \
        id TEXT NOT NULL, \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        topic TEXT NOT NULL, \
        event_kind TEXT NOT NULL, \
        headers BLOB NOT NULL, \
        part_start INTEGER NOT NULL, \
        body_start INTEGER NOT NULL, \
        part_end INTEGER NOT NULL, \
        ingested_at INTEGER NOT NULL, \
        delete_after INTEGER, \
        deleted_by TEXT, \
        PRIMARY KEY (log_index, part) \
    ); \
    CREATE TABLE IF NOT EXISTS es_checkpoint_staging_bundles ( \
        log_index INTEGER PRIMARY KEY, \
        bytes BLOB NOT NULL, \
        unstored_delete_after INTEGER, \
        unstored_ranges TEXT \
    );\
";

/// Statements that fail to prepare on a db whose event store has an older layout, such as one
/// whose `es_events` held each body in a `body` column and that had no `es_bundles`
/// (`crate::storage::turso_db::open`).
pub const LAYOUT_PROBES: &[&str] = &[
    "SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM es_bundles LIMIT 0",
    "SELECT id, log_index, part, topic, event_kind, headers, part_start, body_start, part_end, \
     ingested_at, delete_after, deleted_by FROM es_events LIMIT 0",
    "SELECT log_index, bytes, unstored_delete_after, unstored_ranges \
     FROM es_checkpoint_staging_bundles LIMIT 0",
    "SELECT id, log_index, part, topic, event_kind, headers, part_start, body_start, part_end, \
     ingested_at, delete_after, deleted_by FROM es_checkpoint_staging LIMIT 0",
];

/// The byte that a purge writes over every byte of an event's part in its bundle's stored
/// bytes, in the same transaction that deletes the event's row. One fixed value, so that every
/// member's `es_bundles` bytes stay identical after the same purges. `0x55` is ASCII `U`, so a
/// shredded range reads as a run of one letter.
///
/// Overwriting has the same physical guarantee as a `DELETE`: turso rewrites pages, so the old
/// bytes can survive in the WAL and in free pages (CONTEXT.md, **Shred**).
pub const SHRED_BYTE: u8 = 0x55;

/// The bundle store's table name; see [`INIT_SQL`].
pub const BUNDLES_TABLE: &str = "es_bundles";

/// The bundles of a checkpoint being received; see [`INIT_SQL`].
pub const STAGING_BUNDLES_TABLE: &str = "es_checkpoint_staging_bundles";

/// The event store's table name, and `events.ttl_chunk`'s target.
pub const EVENTS_TABLE: &str = "es_events";

/// The reverse index over `es-links`; see [`INIT_SQL`].
pub const LINK_EDGES_TABLE: &str = "es_link_edges";

/// The ongoing chain purges; see [`INIT_SQL`] and [`OngoingPurge`].
pub const PURGES_TABLE: &str = "es_evict_purges";

/// The ongoing TTL recalculations; see [`INIT_SQL`] and [`OngoingRecalc`].
pub const RECALCS_TABLE: &str = "es_ttl_recalcs";

/// The group-configuration projection; see [`INIT_SQL`].
pub const GROUP_CONFIG_TABLE: &str = "es_group_config";

/// The events of a checkpoint being received; see [`INIT_SQL`].
pub const STAGING_TABLE: &str = "es_checkpoint_staging";

/// The core tables [`INIT_SQL`] creates.
pub const TABLES: &[&str] = &[
    BUNDLES_TABLE,
    EVENTS_TABLE,
    LINK_EDGES_TABLE,
    PURGES_TABLE,
    RECALCS_TABLE,
    GROUP_CONFIG_TABLE,
    STAGING_TABLE,
    STAGING_BUNDLES_TABLE,
];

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

fn position(index: usize) -> std::num::NonZeroUsize {
    std::num::NonZeroUsize::new(index).expect("bind positions are 1-based")
}

fn blob_at(row: &turso_core::Row, index: usize) -> Result<Vec<u8>, LimboError> {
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
    exists(conn, "SELECT 1 FROM es_events WHERE id = ? LIMIT 1", id)
}

/// Is a live event with this id stored? This is the condition under which [`insert_links`]
/// records an edge to it.
pub fn contains_live(conn: &Conn, id: &str) -> Result<bool, LimboError> {
    exists(
        conn,
        "SELECT 1 FROM es_events WHERE id = ? AND deleted_by IS NULL LIMIT 1",
        id,
    )
}

/// Does `sql`, with `id` bound as its one parameter, return a row?
fn exists(conn: &Conn, sql: &'static str, id: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new(sql)?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// The position of the stored event with this id, if there is one. Looked up by the same id
/// index as [`contains`].
pub fn position_of(conn: &Conn, id: &str) -> Result<Option<Position>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "SELECT log_index, part FROM es_events WHERE id = ? LIMIT 1",
    )?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = None;
    stmt.run_with_row_callback(|row| {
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
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO es_events ({EVENT_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT (id) DO NOTHING"
    ))?)?;
    for (index, value) in row_values(event).into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

/// The columns of `es_events` and `es_checkpoint_staging`, in [`row_values`]'s order.
const EVENT_COLUMNS: &str = "id, log_index, part, topic, event_kind, headers, part_start, \
                             body_start, part_end, ingested_at, delete_after, deleted_by";

/// The values `insert` binds, in the column order of its `INSERT`. Takes the event by value so
/// its headers move into the bound blob rather than being copied here. turso still copies bound
/// blobs internally (see `issue-01a210ce-5a8a-...-turso-op-variable-clones-params.md` in
/// earlye/nqaf).
fn row_values(event: EventRow) -> [Value; 12] {
    [
        /* 0: id */ Value::build_text(event.id),
        /* 1: log_index */ Value::from_i64(event.log_index as i64),
        /* 2: part */ Value::from_i64(event.part as i64),
        /* 3: topic */ Value::build_text(event.topic),
        /* 4: event_kind */ Value::build_text(event.event_kind),
        /* 5: headers */ Value::Blob(event.headers),
        /* 6: part_start */ Value::from_i64(event.span.start() as i64),
        /* 7: body_start */ Value::from_i64(event.span.body_start() as i64),
        /* 8: part_end */ Value::from_i64(event.span.end() as i64),
        /* 9: ingested_at */ Value::from_i64(event.ingested_at),
        /* 10: delete_after */
        nullable_int(event.delete_after),
        /* 11: deleted_by */
        event.deleted_by.map_or(Value::Null, Value::build_text),
    ]
}

fn nullable_int(value: Option<i64>) -> Value {
    match value {
        Some(n) => Value::from_i64(n),
        None => Value::Null,
    }
}

/// Write `row` into `table` ([`BUNDLES_TABLE`] or [`STAGING_BUNDLES_TABLE`]), replacing any row
/// at its log index. A resumed checkpoint stream sends a bundle again, and the replace makes
/// that harmless.
pub fn insert_bundle(conn: &Conn, table: &str, row: BundleRow) -> Result<(), LimboError> {
    let (delete_after, ranges) = match &row.unstored {
        Some(unstored) => (
            Value::from_i64(unstored.delete_after),
            Value::build_text(
                serde_json::to_string(&unstored.ranges)
                    .expect("a list of ranges is always serializable"),
            ),
        ),
        None => (Value::Null, Value::Null),
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT OR REPLACE INTO {table} ({BUNDLE_COLUMNS}) VALUES (?, ?, ?, ?)"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(row.log_index as i64))?;
    stmt.bind_at(position(2), Value::Blob(row.bytes))?;
    stmt.bind_at(position(3), delete_after)?;
    stmt.bind_at(position(4), ranges)?;
    stmt.run_ignore_rows()
}

fn bundle_at(row: &turso_core::Row) -> Result<BundleRow, LimboError> {
    let log_index: i64 = row.get(0)?;
    let ranges: &Value = row.get(3)?;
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
    let unstored = match (nullable_int_at(row, 2)?, ranges) {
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
    Ok(BundleRow {
        log_index: log_index as u64,
        bytes: blob_at(row, 1)?,
        unstored,
    })
}

/// At most `limit` bundles from `table` ([`BUNDLES_TABLE`] or [`STAGING_BUNDLES_TABLE`]) from
/// log index `from` on, in log index order.
pub fn read_bundles(
    conn: &Conn,
    table: &str,
    from: u64,
    limit: u64,
) -> Result<Vec<BundleRow>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {BUNDLE_COLUMNS} FROM {table} \
          WHERE log_index >= ? ORDER BY log_index LIMIT ?"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(saturating_i64(from)))?;
    stmt.bind_at(position(2), Value::from_i64(saturating_i64(limit)))?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(bundle_at(row)?);
        Ok(())
    })?;
    Ok(out)
}

/// The bundle at `log_index`, if it has a row.
pub fn read_bundle(conn: &Conn, log_index: u64) -> Result<Option<BundleRow>, LimboError> {
    Ok(read_bundles(conn, BUNDLES_TABLE, log_index, 1)?
        .into_iter()
        .find(|row| row.log_index == log_index))
}

/// Overwrite each `(start, end)` range of the bundle at `log_index` with [`SHRED_BYTE`], in the
/// caller's transaction.
///
/// The bundle must have a row, because an event is stored at `log_index`. A missing row is a
/// storage error. The entry that `apply()` is applying has no row yet, so its own ranges never
/// come here: [`chunk`] and [`chain_chunk`] return them, and `apply()` shreds them as it writes
/// the row.
///
/// The bytes are read, changed and written back here rather than in SQL, because SQLite's `||`
/// turns blobs into text and there is no function that overwrites part of a blob.
pub fn shred(conn: &Conn, log_index: u64, ranges: &[(usize, usize)]) -> Result<(), LimboError> {
    if ranges.is_empty() {
        return Ok(());
    }
    let Some(mut row) = read_bundle(conn, log_index)? else {
        return Err(LimboError::InternalError(format!(
            "events are stored at log index {log_index}, but it has no {BUNDLES_TABLE} row"
        )));
    };
    shred_bytes(&mut row.bytes, ranges);
    let mut stmt = conn.prepare(Sql::new(
        "UPDATE es_bundles SET bytes = ? WHERE log_index = ?",
    )?)?;
    stmt.bind_at(position(1), Value::Blob(row.bytes))?;
    stmt.bind_at(position(2), Value::from_i64(log_index as i64))?;
    stmt.run_ignore_rows()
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
    let mut stmt = conn.prepare(Sql::new(
        "SELECT part_start, part_end FROM es_events WHERE log_index = ?",
    )?)?;
    stmt.bind_at(position(1), Value::from_i64(log_index as i64))?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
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
    for log_index in log_indexes {
        let mut stmt = conn.prepare(Sql::new(
            "DELETE FROM es_bundles WHERE log_index = ?1 \
               AND (unstored_delete_after IS NULL OR unstored_delete_after < ?2) \
               AND NOT EXISTS (SELECT 1 FROM es_events WHERE log_index = ?1)",
        )?)?;
        stmt.bind_at(position(1), Value::from_i64(log_index as i64))?;
        stmt.bind_at(position(2), Value::from_i64(now))?;
        stmt.run_ignore_rows()?;
    }
    Ok(())
}

/// The `(log_index, part_start, part_end)` of every event that `select`, a statement over
/// `es_events` returning `log_index, part_start, part_end`, finds, grouped by log index.
fn ranges_by_bundle(stmt: &mut Prepared<'_>) -> Result<BTreeMap<u64, Ranges>, LimboError> {
    let mut out: BTreeMap<u64, Ranges> = BTreeMap::new();
    stmt.run_with_row_callback(|row| {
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

/// The column list of `es_bundles` and `es_checkpoint_staging_bundles`, in [`bundle_at`]'s order.
const BUNDLE_COLUMNS: &str = "log_index, bytes, unstored_delete_after, unstored_ranges";

/// Every stored event, in position order. Like every read for clients, it leaves tombstones out.
///
/// `(log_index, part)` is the event's address, so ordering by it is ordering by
/// position — which is what makes two members' stores comparable element for
/// element.
pub fn read_all(conn: &Conn) -> Result<Vec<StoredEvent>, LimboError> {
    let mut out = Vec::new();
    let mut stmt = conn.prepare(Sql::new(format!(
        "{SELECT_EVENTS} WHERE {LIVE} ORDER BY e.log_index, e.part"
    ))?)?;
    stmt.run_with_row_callback(|row| {
        out.push(event_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// The event with this id, if it is stored in `topic`.
///
/// An id stored under a different topic is `None`, the same as an id that was never published,
/// has expired or has been evicted: the caller addressed the event through `topic`, and it is not
/// there.
pub fn read_one(conn: &Conn, topic: &str, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{SELECT_EVENTS} WHERE e.id = ? AND e.topic = ? AND {LIVE}"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    stmt.bind_at(position(2), Value::build_text(topic.to_string()))?;
    let mut found = None;
    stmt.run_with_row_callback(|row| {
        found = Some(event_at(row, 0)?);
        Ok(())
    })?;
    Ok(found)
}

/// The event with this id, whatever topic it is stored in. Dedup is by id alone (see
/// [`contains`]), so this is the stored copy that a resubmitted id was deduplicated against, or
/// `None` when it was deduplicated against a tombstone.
pub fn read_by_id(conn: &Conn, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{SELECT_EVENTS} WHERE e.id = ? AND {LIVE}"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = None;
    stmt.run_with_row_callback(|row| {
        found = Some(event_at(row, 0)?);
        Ok(())
    })?;
    Ok(found)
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
    let mut sql = format!("{SELECT_EVENTS} WHERE e.topic = ? AND {LIVE}");
    let mut binds = vec![Value::build_text(topic.to_string())];
    if let Some(since) = range.since {
        sql.push_str(" AND e.log_index > ?");
        binds.push(Value::from_i64(saturating_i64(since)));
    }
    if let Some(Until::Index(until)) = range.until {
        sql.push_str(" AND e.log_index <= ?");
        binds.push(Value::from_i64(saturating_i64(until)));
    }
    sql.push_str(" ORDER BY e.log_index, e.part");
    if let Some(length) = range.length {
        sql.push_str(" LIMIT ?");
        binds.push(Value::from_i64(saturating_i64(length)));
    }

    let mut stmt = conn.prepare(Sql::new(sql)?)?;
    for (index, value) in binds.into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    let mut out = Vec::new();
    let mut past_time_bound = false;
    stmt.run_with_row_callback(|row| {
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
    Ok(out)
}

/// A client-supplied `u64` as a SQL integer. Log indexes are stored as `i64`, so an index past
/// `i64::MAX` already lies beyond every stored row, and a `LIMIT` of `i64::MAX` is as good as
/// none. Saturating keeps the `since` and `until` comparisons and the `LIMIT` correct.
fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// The columns that [`event_at`] reads, in its order, over `es_events e`: those of
/// [`EVENT_COLUMNS`], then the body.
///
/// The body is cut from the event's bundle with `substr`, which works on bytes for a blob, so a
/// read copies only the body rather than the whole bundle. A `LEFT JOIN`, so that an event whose
/// bundle row is missing fails the read (`substr` of `NULL` is `NULL`, not a blob) rather than
/// silently dropping out of the result.
const SELECT_EVENTS: &str = "SELECT e.id, e.log_index, e.part, e.topic, e.event_kind, e.headers, \
                             e.part_start, e.body_start, e.part_end, e.ingested_at, \
                             e.delete_after, e.deleted_by, \
                             substr(b.bytes, e.body_start + 1, e.part_end - e.body_start) \
                             FROM es_events e LEFT JOIN es_bundles b ON b.log_index = e.log_index";

/// The condition, over `es_events e`, that leaves tombstones out.
const LIVE: &str = "e.deleted_by IS NULL";

/// The columns of [`SELECT_EVENTS`], in its order, starting at column `first`.
fn event_at(row: &turso_core::Row, first: usize) -> Result<StoredEvent, LimboError> {
    let event = row_at(row, first)?;
    let body = blob_at(row, first + 12).map_err(|e| {
        LimboError::ConversionError(format!(
            "event {} has no body in bundle {}: {e}",
            event.id, event.log_index
        ))
    })?;
    Ok(event.with_body(body))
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
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT count(*) FROM {}",
        quote_identifier(table)
    ))?)?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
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
    let (index, part) = match after {
        Some((index, part)) => (saturating_i64(index), i64::from(part)),
        None => (-1, -1),
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {EVENT_COLUMNS} FROM {table} \
          WHERE log_index >= ?1 AND (log_index > ?1 OR part > ?2) \
          ORDER BY log_index, part LIMIT ?3"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(index))?;
    stmt.bind_at(position(2), Value::from_i64(part))?;
    stmt.bind_at(position(3), Value::from_i64(saturating_i64(limit)))?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// The event rows stored at `log_index` past part `after_part`, in part order, without their
/// bodies.
pub fn rows_at(
    conn: &Conn,
    log_index: u64,
    after_part: Option<u32>,
) -> Result<Vec<EventRow>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {EVENT_COLUMNS} FROM es_events WHERE log_index = ? AND part > ? ORDER BY part"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(saturating_i64(log_index)))?;
    stmt.bind_at(
        position(2),
        Value::from_i64(after_part.map_or(-1, i64::from)),
    )?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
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
    let mut stmt = conn.prepare(Sql::new(after_sql(SELECT_EVENTS, topic))?)?;
    bind_after(&mut stmt, topic, after, limit)?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(event_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// How many events lie past `after`, in `topic` or in every topic, counting no further than
/// `cap`, so that the answer costs at most `cap` rows however far behind `after` is.
pub fn count_after(
    conn: &Conn,
    topic: Option<&str>,
    after: Option<Position>,
    cap: u64,
) -> Result<u64, LimboError> {
    let inner = after_sql("SELECT 1 FROM es_events e", topic);
    let mut stmt = conn.prepare(Sql::new(format!("SELECT count(*) FROM ({inner})"))?)?;
    bind_after(&mut stmt, topic, after, cap)?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        count = row.get::<i64>(0)? as u64;
        Ok(())
    })?;
    Ok(count)
}

/// `select` over `es_events`, past the position `?1, ?2`, leaving tombstones out, in topic `?4`
/// when `topic` is set, in position order and limited to `?3` rows. See [`bind_after`].
fn after_sql(select: &str, topic: Option<&str>) -> String {
    let in_topic = if topic.is_some() {
        " AND e.topic = ?4"
    } else {
        ""
    };
    format!(
        "{select} WHERE e.log_index >= ?1 AND (e.log_index > ?1 OR e.part > ?2) \
         AND {LIVE}{in_topic} ORDER BY e.log_index, e.part LIMIT ?3"
    )
}

fn bind_after(
    stmt: &mut Prepared<'_>,
    topic: Option<&str>,
    after: Option<Position>,
    limit: u64,
) -> Result<(), LimboError> {
    let (index, part) = match after {
        Some((index, part)) => (saturating_i64(index), i64::from(part)),
        None => (-1, -1),
    };
    stmt.bind_at(position(1), Value::from_i64(index))?;
    stmt.bind_at(position(2), Value::from_i64(part))?;
    stmt.bind_at(position(3), Value::from_i64(saturating_i64(limit)))?;
    if let Some(topic) = topic {
        stmt.bind_at(position(4), Value::build_text(topic.to_string()))?;
    }
    Ok(())
}

/// Add one event to the checkpoint being received.
pub fn stage(conn: &Conn, event: EventRow) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO es_checkpoint_staging ({EVENT_COLUMNS}) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    ))?)?;
    for (index, value) in row_values(event).into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

/// Discard the checkpoint being received: its events and bundles, and its projection rows
/// (`crate::storage::projection::STAGING_TABLE`).
pub fn clear_staging(conn: &Conn) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_checkpoint_staging")?)?;
    conn.execute(Sql::new("DELETE FROM es_checkpoint_staging_bundles")?)?;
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
    conn.execute(Sql::new("DELETE FROM es_link_edges")?)?;
    conn.execute(Sql::new("DELETE FROM es_events")?)?;
    conn.execute(Sql::new("DELETE FROM es_bundles")?)?;
    conn.execute(Sql::new(format!(
        "INSERT INTO es_bundles ({BUNDLE_COLUMNS}) \
         SELECT {BUNDLE_COLUMNS} FROM es_checkpoint_staging_bundles"
    ))?)?;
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
        let mut stmt = conn.prepare(Sql::new(
            "INSERT INTO es_link_edges (link_key, target_id, source_id) \
             SELECT ?, id, ? FROM es_events WHERE id = ? AND deleted_by IS NULL",
        )?)?;
        stmt.bind_at(position(1), Value::build_text(link_key.clone()))?;
        stmt.bind_at(position(2), Value::build_text(source_id.to_string()))?;
        stmt.bind_at(position(3), Value::build_text(target_id.clone()))?;
        stmt.run_ignore_rows()?;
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
    let key_filter = if link_key.is_some() {
        "AND l.link_key = ?"
    } else {
        ""
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT l.link_key, e.id, e.log_index, e.part, e.topic, e.event_kind, e.headers, \
                e.part_start, e.body_start, e.part_end, e.ingested_at, e.delete_after, \
                e.deleted_by, substr(b.bytes, e.body_start + 1, e.part_end - e.body_start) \
           FROM es_link_edges l JOIN es_events e ON e.id = l.source_id \
           LEFT JOIN es_bundles b ON b.log_index = e.log_index \
          WHERE l.target_id = ? {key_filter} \
          ORDER BY e.log_index, e.part, l.link_key"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(target_id.to_string()))?;
    if let Some(key) = link_key {
        stmt.bind_at(position(2), Value::build_text(key.to_string()))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push((row.get::<String>(0)?, event_at(row, 1)?));
        Ok(())
    })?;
    Ok(out)
}

/// Does this table exist?
///
/// Reading `sqlite_master` for a table *name* is apply-visible: every table this
/// state machine has is created either by `INIT_SQL`, which is identical on
/// every member, or by `apply()` itself. What would not be apply-visible is
/// which indexes back it or how it is physically laid out, and this asks
/// neither.
pub fn table_exists(conn: &Conn, name: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
    )?)?;
    stmt.bind_at(position(1), Value::build_text(name.to_string()))?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// One bounded, deterministically ordered eviction chunk, in two steps
/// (`docs/adr/0023-ttl-expiry-tombstones-an-event.md`).
///
/// The pick (the `id IN (…)` subselect) has the spelling that
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs` measures; the statement around it
/// is a `SELECT`, and the writes that follow go one id at a time. Two properties of the pick
/// matter. **Bounded**, because the chunk runs on the single serial
/// applier, and an unbounded `DELETE` after a TTL reduction stalls the log for
/// its whole duration. **Ordered by `(delete_after, id)`**, because members may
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
/// `cutoff` and `max_events` are interpolated rather than bound so the pick
/// is textually the one the conformance test measures.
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
/// A projection TTL chunk works the same way on a projection table, through
/// `crate::storage::projection::expire`, which picks its rows with the same predicate and order.
pub fn chunk(
    conn: &Conn,
    cutoff: i64,
    max_events: u64,
    applying: u64,
    mut tombstone_ttl: impl FnMut(&str) -> Result<Option<Duration>, LimboError>,
) -> Result<Ranges, LimboError> {
    let doomed_ids = format!(
        "SELECT id FROM {EVENTS_TABLE} \
              WHERE delete_after < {cutoff} \
              ORDER BY delete_after, id \
              LIMIT {max_events}"
    );
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT id, topic, deleted_by IS NULL, log_index, part_start, part_end \
           FROM es_events WHERE id IN ({doomed_ids})"
    ))?)?;
    let mut due = Vec::new();
    stmt.run_with_row_callback(|row| {
        due.push((
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<i64>(2)? != 0,
            row.get::<i64>(3)? as u64,
            (row.get::<i64>(4)? as usize, row.get::<i64>(5)? as usize),
        ));
        Ok(())
    })?;
    drop(stmt);

    let mut ttls: BTreeMap<String, Option<Duration>> = BTreeMap::new();
    let mut expired: BTreeMap<u64, Ranges> = BTreeMap::new();
    let mut bundles = BTreeSet::new();
    let mut tombstoned = Vec::new();
    let mut deleted = Vec::new();
    for (id, topic, live, log_index, range) in due {
        bundles.insert(log_index);
        if !live {
            deleted.push(id);
            continue;
        }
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
        let mut stmt = conn.prepare(Sql::new("DELETE FROM es_events WHERE id = ?")?)?;
        stmt.bind_at(position(1), Value::build_text(id))?;
        stmt.run_ignore_rows()?;
    }
    bundles.remove(&applying);
    delete_unreferenced_bundles(conn, bundles, cutoff)?;
    evict_unstored(conn, cutoff, max_events)?;
    Ok(own)
}

/// The stored headers of an event tombstone: an empty list.
pub(crate) fn tombstone_headers() -> Vec<u8> {
    serde_json::to_vec(&Headers::new()).expect("an empty header list is always serializable")
}

/// Step 1 of [`chunk`] for an event that its topic keeps a tombstone of: clear its headers, mark
/// it deleted by the TTL time check, expiring at `delete_after`, and delete its link edges.
fn tombstone(conn: &Conn, id: &str, delete_after: Option<i64>) -> Result<(), LimboError> {
    let headers = tombstone_headers();
    let mut stmt = conn.prepare(Sql::new(
        "UPDATE es_events SET headers = ?, delete_after = ?, deleted_by = ? WHERE id = ?",
    )?)?;
    stmt.bind_at(position(1), Value::Blob(headers))?;
    stmt.bind_at(
        position(2),
        delete_after.map_or(Value::Null, Value::from_i64),
    )?;
    stmt.bind_at(
        position(3),
        Value::build_text(bundle::ES_TTL_TIME_CHECK.to_string()),
    )?;
    stmt.bind_at(position(4), Value::build_text(id.to_string()))?;
    stmt.run_ignore_rows()?;
    drop(stmt);
    for column in ["source_id", "target_id"] {
        let mut stmt = conn.prepare(Sql::new(format!(
            "DELETE FROM es_link_edges WHERE {column} = ?"
        ))?)?;
        stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
        stmt.run_ignore_rows()?;
    }
    Ok(())
}

/// The bundle half of an events chunk; see [`chunk`].
fn evict_unstored(conn: &Conn, cutoff: i64, max_bundles: u64) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {BUNDLE_COLUMNS} FROM es_bundles \
          WHERE unstored_delete_after < ? \
          ORDER BY unstored_delete_after, log_index LIMIT ?"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(cutoff))?;
    stmt.bind_at(position(2), Value::from_i64(saturating_i64(max_bundles)))?;
    let mut due = Vec::new();
    stmt.run_with_row_callback(|row| {
        due.push(bundle_at(row)?);
        Ok(())
    })?;
    drop(stmt);
    let log_indexes: Vec<u64> = due.iter().map(|row| row.log_index).collect();
    for mut row in due {
        if let Some(unstored) = &row.unstored {
            shred_bytes(&mut row.bytes, &unstored.ranges);
        }
        let mut stmt = conn.prepare(Sql::new(
            "UPDATE es_bundles SET bytes = ?, unstored_delete_after = NULL, \
                    unstored_ranges = NULL \
              WHERE log_index = ?",
        )?)?;
        stmt.bind_at(position(1), Value::Blob(row.bytes))?;
        stmt.bind_at(position(2), Value::from_i64(row.log_index as i64))?;
        stmt.run_ignore_rows()?;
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
        conn,
        &format!(
            "SELECT 1 FROM {} WHERE delete_after < {cutoff} LIMIT 1",
            quote_identifier(table)
        ),
    )?;
    // An events chunk also deals with bundles whose unstored parts are due (see [`chunk`]), so
    // one of those is work for it too.
    if !found && table == EVENTS_TABLE {
        found = any_row(
            conn,
            &format!("SELECT 1 FROM es_bundles WHERE unstored_delete_after < {cutoff} LIMIT 1"),
        )?;
    }
    Ok(if found { Probe::Expired } else { Probe::Quiet })
}

fn any_row(conn: &Conn, sql: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new(sql)?)?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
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

const PURGE_COLUMNS: &str = "log_index, part, request_id, start_of_chain, link_key";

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
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO es_evict_purges ({PURGE_COLUMNS}) VALUES (?, ?, ?, ?, ?)"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(purge.log_index as i64))?;
    stmt.bind_at(position(2), Value::from_i64(purge.part as i64))?;
    stmt.bind_at(position(3), Value::build_text(purge.request_id.clone()))?;
    stmt.bind_at(position(4), Value::build_text(purge.start_of_chain.clone()))?;
    stmt.bind_at(position(5), Value::build_text(purge.link_key.clone()))?;
    stmt.run_ignore_rows()
}

fn select_purges(
    conn: &Conn,
    sql: Sql,
    request_id: Option<&str>,
) -> Result<Vec<OngoingPurge>, LimboError> {
    let mut stmt = conn.prepare(sql)?;
    if let Some(request_id) = request_id {
        stmt.bind_at(position(1), Value::build_text(request_id.to_string()))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(purge_at(row)?);
        Ok(())
    })?;
    Ok(out)
}

/// Every ongoing purge, in request order.
pub fn read_purges(conn: &Conn) -> Result<Vec<OngoingPurge>, LimboError> {
    select_purges(
        conn,
        Sql::new(format!(
            "SELECT {PURGE_COLUMNS} FROM es_evict_purges ORDER BY log_index, part"
        ))?,
        None,
    )
}

/// The oldest ongoing purge: the one the purge loop works on next.
pub fn first_purge(conn: &Conn) -> Result<Option<OngoingPurge>, LimboError> {
    Ok(select_purges(
        conn,
        Sql::new(format!(
            "SELECT {PURGE_COLUMNS} FROM es_evict_purges ORDER BY log_index, part LIMIT 1"
        ))?,
        None,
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
    Ok(select_purges(
        conn,
        Sql::new(format!(
            "SELECT {PURGE_COLUMNS} FROM es_evict_purges WHERE request_id = ? \
              ORDER BY log_index, part LIMIT 1"
        ))?,
        Some(request_id),
    )?
    .pop())
}

/// Remove the purge recorded at this request position.
pub fn delete_purge(conn: &Conn, log_index: u64, part: u32) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "DELETE FROM es_evict_purges WHERE log_index = ? AND part = ?",
    )?)?;
    stmt.bind_at(position(1), Value::from_i64(log_index as i64))?;
    stmt.bind_at(position(2), Value::from_i64(part as i64))?;
    stmt.run_ignore_rows()
}

/// Replace every ongoing purge with a checkpoint's.
pub fn replace_purges(conn: &Conn, purges: &[OngoingPurge]) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_evict_purges")?)?;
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

const RECALC_COLUMNS: &str = "log_index, part, request_id, topic, as_projection, mode, \
    ttl_millis, tombstone_ttl_millis, delete_after, tombstone_purge_after, \
    cursor_log_index, cursor_part, cursor_id";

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

fn nullable_text(value: Option<&str>) -> Value {
    match value {
        Some(text) => Value::build_text(text.to_string()),
        None => Value::Null,
    }
}

/// Record an ongoing TTL recalculation.
pub fn insert_recalc(conn: &Conn, recalc: &OngoingRecalc) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO es_ttl_recalcs ({RECALC_COLUMNS}) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    ))?)?;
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
    let values = [
        Value::from_i64(recalc.log_index as i64),
        Value::from_i64(recalc.part as i64),
        Value::build_text(recalc.request_id.clone()),
        Value::build_text(recalc.topic.clone()),
        Value::from_i64(as_projection as i64),
        Value::build_text(recalc.target.mode().as_str().to_string()),
        nullable_int(ttl_millis),
        nullable_int(tombstone_ttl_millis),
        nullable_int(delete_after),
        nullable_int(tombstone_purge_after),
        nullable_int(cursor_position.map(|(log_index, _)| log_index as i64)),
        nullable_int(cursor_position.map(|(_, part)| part as i64)),
        nullable_text(cursor_id),
    ];
    for (index, value) in values.into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

fn select_recalcs(
    conn: &Conn,
    filter: &str,
    key: Option<Position>,
) -> Result<Vec<OngoingRecalc>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {RECALC_COLUMNS} FROM es_ttl_recalcs {filter}"
    ))?)?;
    if let Some((log_index, part)) = key {
        stmt.bind_at(position(1), Value::from_i64(log_index as i64))?;
        stmt.bind_at(position(2), Value::from_i64(part as i64))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(recalc_at(row)?);
        Ok(())
    })?;
    Ok(out)
}

/// Every ongoing TTL recalculation, in log order.
pub fn read_recalcs(conn: &Conn) -> Result<Vec<OngoingRecalc>, LimboError> {
    select_recalcs(conn, "ORDER BY log_index, part", None)
}

/// The oldest ongoing TTL recalculation: the one the TTL loop works on next.
pub fn first_recalc(conn: &Conn) -> Result<Option<OngoingRecalc>, LimboError> {
    Ok(select_recalcs(conn, "ORDER BY log_index, part LIMIT 1", None)?.pop())
}

/// The ongoing TTL recalculation recorded at this position, if any.
pub fn recalc(conn: &Conn, key: Position) -> Result<Option<OngoingRecalc>, LimboError> {
    Ok(select_recalcs(conn, "WHERE log_index = ? AND part = ?", Some(key))?.pop())
}

/// Move the events cursor of the TTL recalculation recorded at `(log_index, part)` to `cursor`.
pub fn set_recalc_events_cursor(
    conn: &Conn,
    (log_index, part): Position,
    cursor: Position,
) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "UPDATE es_ttl_recalcs SET cursor_log_index = ?, cursor_part = ? \
          WHERE log_index = ? AND part = ? AND as_projection = 0",
    )?)?;
    stmt.bind_at(position(1), Value::from_i64(cursor.0 as i64))?;
    stmt.bind_at(position(2), Value::from_i64(cursor.1 as i64))?;
    stmt.bind_at(position(3), Value::from_i64(log_index as i64))?;
    stmt.bind_at(position(4), Value::from_i64(part as i64))?;
    stmt.run_ignore_rows()
}

/// Move the projection cursor of the TTL recalculation recorded at `(log_index, part)` to row
/// `cursor`.
pub fn set_recalc_projection_cursor(
    conn: &Conn,
    (log_index, part): Position,
    cursor: &str,
) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "UPDATE es_ttl_recalcs SET cursor_id = ? \
          WHERE log_index = ? AND part = ? AND as_projection = 1",
    )?)?;
    stmt.bind_at(position(1), Value::build_text(cursor.to_string()))?;
    stmt.bind_at(position(2), Value::from_i64(log_index as i64))?;
    stmt.bind_at(position(3), Value::from_i64(part as i64))?;
    stmt.run_ignore_rows()
}

/// Remove the TTL recalculation recorded at this position.
pub fn delete_recalc(conn: &Conn, (log_index, part): Position) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "DELETE FROM es_ttl_recalcs WHERE log_index = ? AND part = ?",
    )?)?;
    stmt.bind_at(position(1), Value::from_i64(log_index as i64))?;
    stmt.bind_at(position(2), Value::from_i64(part as i64))?;
    stmt.run_ignore_rows()
}

/// Replace every ongoing TTL recalculation with a checkpoint's.
pub fn replace_recalcs(conn: &Conn, recalcs: &[OngoingRecalc]) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_ttl_recalcs")?)?;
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
    let after_clause = if after.is_some() {
        " AND (log_index > ?5 OR (log_index = ?5 AND part > ?6))"
    } else {
        ""
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT id, log_index, part, headers, ingested_at FROM es_events \
          WHERE topic = ?1 AND deleted_by IS NULL \
            AND (log_index < ?2 OR (log_index = ?2 AND part < ?3)){after_clause} \
          ORDER BY log_index, part LIMIT ?4"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(topic.to_string()))?;
    stmt.bind_at(
        position(2),
        Value::from_i64(saturating_i64(bound_log_index)),
    )?;
    stmt.bind_at(position(3), Value::from_i64(bound_part as i64))?;
    stmt.bind_at(position(4), Value::from_i64(saturating_i64(limit)))?;
    if let Some((log_index, part)) = after {
        stmt.bind_at(position(5), Value::from_i64(saturating_i64(log_index)))?;
        stmt.bind_at(position(6), Value::from_i64(part as i64))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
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
    let mut stmt = conn.prepare(Sql::new(
        "UPDATE es_events SET delete_after = ? WHERE id = ?",
    )?)?;
    stmt.bind_at(position(1), nullable_int(delete_after))?;
    stmt.bind_at(position(2), Value::build_text(id.to_string()))?;
    stmt.run_ignore_rows()
}

/// Set one group configuration key, replacing any earlier value.
pub fn set_config(conn: &Conn, key: &str, value: &str) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "INSERT OR REPLACE INTO es_group_config (key, value) VALUES (?, ?)",
    )?)?;
    stmt.bind_at(position(1), Value::build_text(key.to_string()))?;
    stmt.bind_at(position(2), Value::build_text(value.to_string()))?;
    stmt.run_ignore_rows()
}

/// One group configuration key's value, if it has been set.
pub fn config_value(conn: &Conn, key: &str) -> Result<Option<String>, LimboError> {
    let mut stmt = conn.prepare(Sql::new("SELECT value FROM es_group_config WHERE key = ?")?)?;
    stmt.bind_at(position(1), Value::build_text(key.to_string()))?;
    let mut value = None;
    stmt.run_with_row_callback(|row| {
        value = Some(row.get::<String>(0)?);
        Ok(())
    })?;
    Ok(value)
}

/// Every group configuration key and its value.
pub fn read_config(conn: &Conn) -> Result<BTreeMap<String, String>, LimboError> {
    let mut stmt = conn.prepare(Sql::new("SELECT key, value FROM es_group_config")?)?;
    let mut config = BTreeMap::new();
    stmt.run_with_row_callback(|row| {
        config.insert(row.get::<String>(0)?, row.get::<String>(1)?);
        Ok(())
    })?;
    Ok(config)
}

/// Replace the whole group configuration with a checkpoint's.
pub fn replace_config(conn: &Conn, config: &BTreeMap<String, String>) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_group_config")?)?;
    for (key, value) in config {
        set_config(conn, key, value)?;
    }
    Ok(())
}

/// The chain under one link key: `?1` and every event that links to a member under `?2`,
/// transitively. `UNION`, not `UNION ALL`, so a self-link or a cycle ends the walk.
const CHAIN_CTE: &str = "\
    WITH RECURSIVE chain(id) AS ( \
      SELECT ?1 \
      UNION \
      SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id \
       WHERE e.link_key = ?2 \
    ) ";

/// How many members of the chain from `root` under `link_key` are still stored and live.
///
/// Counts live events rather than `chain` rows, because the seed `SELECT ?1` puts the root into
/// `chain` even once the root is gone or is a tombstone. A tombstone has no link edges, so the
/// root is the only tombstone that the walk can reach. Spelled as the companion query in
/// `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`.
pub fn chain_count(conn: &Conn, root: &str, link_key: &str) -> Result<u64, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{CHAIN_CTE}SELECT count(*) FROM es_events \
           WHERE id IN (SELECT id FROM chain) AND deleted_by IS NULL"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(root.to_string()))?;
    stmt.bind_at(position(2), Value::build_text(link_key.to_string()))?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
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
    const DOOMED: &str = "SELECT id FROM es_events \
                          WHERE id IN (SELECT id FROM chain) AND deleted_by IS NULL \
                          ORDER BY log_index DESC, part DESC LIMIT ?3";
    let bind = |stmt: &mut Prepared<'_>| -> Result<(), LimboError> {
        stmt.bind_at(position(1), Value::build_text(root.to_string()))?;
        stmt.bind_at(position(2), Value::build_text(link_key.to_string()))?;
        stmt.bind_at(position(3), Value::from_i64(max_events as i64))
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "{CHAIN_CTE}SELECT log_index, part_start, part_end FROM es_events WHERE id IN ({DOOMED})"
    ))?)?;
    bind(&mut stmt)?;
    let doomed = ranges_by_bundle(&mut stmt)?;
    drop(stmt);
    let (own, others) = shred_doomed(conn, doomed, applying)?;

    let mut stmt = conn.prepare(Sql::new(format!(
        "{CHAIN_CTE}DELETE FROM es_events WHERE id IN ({DOOMED})"
    ))?)?;
    bind(&mut stmt)?;
    stmt.run_ignore_rows()?;
    drop(stmt);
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

        let dir = tempfile::tempdir().expect("tempdir");
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().expect("platform io"));
        let storage = Storage::new(io, dir.path().join("group.db").to_str().expect("utf8"));
        let ranges = "part_start INTEGER NOT NULL, body_start INTEGER NOT NULL, \
                      part_end INTEGER NOT NULL,";
        let init = format!("{}{}", log::INIT_SQL, state_machine::init_sql());
        assert_eq!(init.matches(ranges).count(), 2);
        let old_init: String = init
            .replace(ranges, "body BLOB NOT NULL,")
            .split_inclusive(';')
            .filter(|statement| !statement.contains("_bundles"))
            .collect();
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

        let Value::Blob(bound_headers) = &values[5] else {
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
            INIT_SQL,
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
        tx.execute(Sql::new("DELETE FROM es_bundles WHERE log_index = 1").expect("sql"))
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
            (0, "1", "NULL", "NULL", "the cursor is half null"),
            (
                0,
                "NULL",
                "NULL",
                "'row'",
                "the cursor does not match the kind of topic",
            ),
            (
                1,
                "1",
                "0",
                "NULL",
                "the cursor does not match the kind of topic",
            ),
        ] {
            let db = store_with(&[]);
            let tx = db.blocking_begin().expect("begin");
            tx.execute(
                Sql::new(format!(
                    "INSERT INTO es_ttl_recalcs ({RECALC_COLUMNS}) VALUES \
                     (5, 0, 'request', 't', {as_projection}, 'relative', 1000, NULL, NULL, NULL, \
                      {cursor_log_index}, {cursor_part}, {cursor_id})"
                ))
                .expect("sql"),
            )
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
