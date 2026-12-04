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

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use turso_core::{LimboError, Value};

use crate::storage::turso_db::{Conn, Prepared, Sql};

use crate::bundle::{self, Headers};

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
/// `es_group_config` is the group-configuration projection: the latest value of each key set by
/// an applied `group.configured` event (`crate::group_config`).
///
/// `es_checkpoint_staging` holds the events of a checkpoint that this member is receiving, with
/// `es_events`'s columns, until [`replace_all_from_staging`] swaps them in
/// (`crate::storage::checkpoint`). It has no `id` index: rows arrive in position order, and are
/// read back only in that order.
pub const INIT_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS es_events ( \
        id TEXT PRIMARY KEY, \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        topic TEXT NOT NULL, \
        event_kind TEXT NOT NULL, \
        headers BLOB NOT NULL, \
        body BLOB NOT NULL, \
        ingested_at INTEGER NOT NULL, \
        delete_after INTEGER \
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
        body BLOB NOT NULL, \
        ingested_at INTEGER NOT NULL, \
        delete_after INTEGER, \
        PRIMARY KEY (log_index, part) \
    );\
";

/// The event store's table name, and `events.ttl_chunk`'s target.
pub const EVENTS_TABLE: &str = "es_events";

/// The reverse index over `es-links`; see [`INIT_SQL`].
pub const LINK_EDGES_TABLE: &str = "es_link_edges";

/// The ongoing chain purges; see [`INIT_SQL`] and [`OngoingPurge`].
pub const PURGES_TABLE: &str = "es_evict_purges";

/// The group-configuration projection; see [`INIT_SQL`].
pub const GROUP_CONFIG_TABLE: &str = "es_group_config";

/// The events of a checkpoint being received; see [`INIT_SQL`].
pub const STAGING_TABLE: &str = "es_checkpoint_staging";

/// The core tables [`INIT_SQL`] creates.
pub const TABLES: &[&str] = &[
    EVENTS_TABLE,
    LINK_EDGES_TABLE,
    PURGES_TABLE,
    GROUP_CONFIG_TABLE,
    STAGING_TABLE,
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEvent {
    /// The event's `es-id` — its permanent identity, and the dedup key.
    pub id: String,
    pub log_index: u64,
    pub part: u32,
    pub topic: String,
    pub event_kind: String,
    /// The part's headers, JSON-encoded.
    pub headers: Vec<u8>,
    pub body: Vec<u8>,
    pub ingested_at: i64,
    /// `None` means never evict.
    pub delete_after: Option<i64>,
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

/// Is an event with this id already stored?
///
/// The dedup window tracks the event's own retention rather than the log's:
/// nothing outlives an event row for dedup purposes, so an evicted event's id is
/// free to arrive again. That is only deterministic because eviction is
/// log-anchored — see `docs/adr/0005-log-driven-ttl-eviction.md`.
pub fn contains(conn: &Conn, id: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new("SELECT 1 FROM es_events WHERE id = ? LIMIT 1")?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// Insert one event, treating a duplicate id as a no-op.
///
/// `ON CONFLICT DO NOTHING` rather than a plain `INSERT`: a dedup conflict is
/// never a failure in either atomicity mode, so it must not be able to abort the
/// transaction its bundle-mates are landing in.
pub fn insert(conn: &Conn, event: StoredEvent) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "INSERT INTO es_events \
             (id, log_index, part, topic, event_kind, headers, body, ingested_at, delete_after) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT (id) DO NOTHING",
    )?)?;
    for (index, value) in row_values(event).into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

/// The values `insert` binds, in the column order of its `INSERT`. Takes the event by value so
/// its headers and body move into the bound blobs rather than being copied here. turso still
/// copies bound blobs internally (see
/// `issue-01a210ce-5a8a-...-turso-op-variable-clones-params.md` in earlye/nqaf).
fn row_values(event: StoredEvent) -> [Value; 9] {
    [
        /* 0: id */ Value::build_text(event.id),
        /* 1: log_index */ Value::from_i64(event.log_index as i64),
        /* 2: part */ Value::from_i64(event.part as i64),
        /* 3: topic */ Value::build_text(event.topic),
        /* 4: event_kind */ Value::build_text(event.event_kind),
        /* 5: headers */ Value::Blob(event.headers),
        /* 6: body */ Value::Blob(event.body),
        /* 7: ingested_at */ Value::from_i64(event.ingested_at),
        /* 8: delete_after */
        match event.delete_after {
            Some(at) => Value::from_i64(at),
            None => Value::Null,
        },
    ]
}

/// Every stored event, in position order.
///
/// `(log_index, part)` is the event's address, so ordering by it is ordering by
/// position — which is what makes two members' stores comparable element for
/// element.
pub fn read_all(conn: &Conn) -> Result<Vec<StoredEvent>, LimboError> {
    let mut out = Vec::new();
    let mut stmt = conn.prepare(Sql::new(format!(
        "{SELECT_EVENTS} ORDER BY log_index, part"
    ))?)?;
    stmt.run_with_row_callback(|row| {
        out.push(event_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// The event with this id, if it is stored in `topic`.
///
/// An id stored under a different topic is `None`, the same as an id that was never published
/// or has been evicted: the caller addressed the event through `topic`, and it is not there.
pub fn read_one(conn: &Conn, topic: &str, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{SELECT_EVENTS} WHERE id = ? AND topic = ?"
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
/// [`contains`]), so this is the stored copy that a resubmitted id was deduplicated against.
pub fn read_by_id(conn: &Conn, id: &str) -> Result<Option<StoredEvent>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!("{SELECT_EVENTS} WHERE id = ?"))?)?;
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
    let mut sql = format!("{SELECT_EVENTS} WHERE topic = ?");
    let mut binds = vec![Value::build_text(topic.to_string())];
    if let Some(since) = range.since {
        sql.push_str(" AND log_index > ?");
        binds.push(Value::from_i64(saturating_i64(since)));
    }
    if let Some(Until::Index(until)) = range.until {
        sql.push_str(" AND log_index <= ?");
        binds.push(Value::from_i64(saturating_i64(until)));
    }
    sql.push_str(" ORDER BY log_index, part");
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

/// The nine columns that [`event_at`] reads, in its order.
const SELECT_EVENTS: &str = "SELECT id, log_index, part, topic, event_kind, headers, body, \
                             ingested_at, delete_after FROM es_events";

/// The nine `es_events` columns, in `SELECT_EVENTS`'s order, starting at column `first`.
fn event_at(row: &turso_core::Row, first: usize) -> Result<StoredEvent, LimboError> {
    let log_index: i64 = row.get(first + 1)?;
    let part: i64 = row.get(first + 2)?;
    Ok(StoredEvent {
        id: row.get::<String>(first)?,
        log_index: log_index as u64,
        part: part as u32,
        topic: row.get::<String>(first + 3)?,
        event_kind: row.get::<String>(first + 4)?,
        headers: blob_at(row, first + 5)?,
        body: blob_at(row, first + 6)?,
        ingested_at: row.get(first + 7)?,
        delete_after: nullable_int_at(row, first + 8)?,
    })
}

/// How many rows `table` holds: [`EVENTS_TABLE`] or [`STAGING_TABLE`].
pub fn count(conn: &Conn, table: &str) -> Result<u64, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!("SELECT count(*) FROM {table}"))?)?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        count = row.get::<i64>(0)? as u64;
        Ok(())
    })?;
    Ok(count)
}

/// At most `limit` events from `table` ([`EVENTS_TABLE`] or [`STAGING_TABLE`]) past `after`, in
/// position order. A checkpoint is read and restored page by page so that no step holds the
/// whole store in memory. Both tables are indexed on `(log_index, part)`, so a page seeks to
/// `after` rather than sorting the table.
pub fn read_page(
    conn: &Conn,
    table: &str,
    after: Option<Position>,
    limit: u64,
) -> Result<Vec<StoredEvent>, LimboError> {
    let (index, part) = match after {
        Some((index, part)) => (saturating_i64(index), i64::from(part)),
        None => (-1, -1),
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT id, log_index, part, topic, event_kind, headers, body, ingested_at, delete_after \
           FROM {table} \
          WHERE log_index >= ?1 AND (log_index > ?1 OR part > ?2) \
          ORDER BY log_index, part LIMIT ?3"
    ))?)?;
    stmt.bind_at(position(1), Value::from_i64(index))?;
    stmt.bind_at(position(2), Value::from_i64(part))?;
    stmt.bind_at(position(3), Value::from_i64(saturating_i64(limit)))?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(event_at(row, 0)?);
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
    let inner = after_sql("SELECT 1 FROM es_events", topic);
    let mut stmt = conn.prepare(Sql::new(format!("SELECT count(*) FROM ({inner})"))?)?;
    bind_after(&mut stmt, topic, after, cap)?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        count = row.get::<i64>(0)? as u64;
        Ok(())
    })?;
    Ok(count)
}

/// `select` over `es_events`, past the position `?1, ?2`, in topic `?4` when `topic` is set, in
/// position order and limited to `?3` rows. See [`bind_after`].
fn after_sql(select: &str, topic: Option<&str>) -> String {
    let in_topic = if topic.is_some() {
        " AND topic = ?4"
    } else {
        ""
    };
    format!(
        "{select} WHERE log_index >= ?1 AND (log_index > ?1 OR part > ?2){in_topic} \
         ORDER BY log_index, part LIMIT ?3"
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
pub fn stage(conn: &Conn, event: StoredEvent) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "INSERT INTO es_checkpoint_staging \
             (id, log_index, part, topic, event_kind, headers, body, ingested_at, delete_after) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )?)?;
    for (index, value) in row_values(event).into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

/// Discard the checkpoint being received: its events, and its projection rows
/// (`crate::storage::projection::STAGING_TABLE`).
pub fn clear_staging(conn: &Conn) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_checkpoint_staging")?)?;
    crate::storage::projection::clear_staging(conn)
}

/// Replace the whole store with the staged checkpoint's events, and empty both staging tables.
/// A checkpoint install copies the staged projection rows first.
///
/// A checkpoint carries events only; `es_link_edges` is rebuilt from their stored `es-links`.
/// Events are restored in position order, each followed by its own edges, so the skip rule in
/// [`insert_links`] sees what `apply()` saw: an edge whose target sits at a later position was
/// skipped when its source was applied, and is skipped here too.
pub fn replace_all_from_staging(conn: &Conn) -> Result<(), LimboError> {
    const PAGE: u64 = 256;
    conn.execute(Sql::new("DELETE FROM es_link_edges")?)?;
    conn.execute(Sql::new("DELETE FROM es_events")?)?;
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

/// Record one edge per link from `source_id`, skipping any whose target is not stored.
///
/// The skip comes from the `SELECT ... FROM es_events WHERE id = ?`: a missing target gives no
/// row to insert, so the event is still stored, and a part is never rejected because some other
/// event was evicted.
/// The result depends only on which ids are in `es_events`, which is apply-visible state.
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
             SELECT ?, id, ? FROM es_events WHERE id = ?",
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
        "SELECT l.link_key, e.id, e.log_index, e.part, e.topic, e.event_kind, e.headers, e.body, \
                e.ingested_at, e.delete_after \
           FROM es_link_edges l JOIN es_events e ON e.id = l.source_id \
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

/// Reject anything that is not a plain SQL identifier.
///
/// A chunk's target table is interpolated rather than bound, because SQL cannot
/// bind an identifier — and `projection-entry.ttl_chunk` takes its target from
/// the event body, so the name arrives from a client. The check is deterministic
/// on every member, being a function of the entry's own bytes.
fn is_plain_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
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

/// Why a chunk could not run.
///
/// Both variants are deterministic on every member, which is what lets `apply()`
/// turn them into a rejection rather than an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkError {
    /// The target is not a plain SQL identifier.
    BadTarget(String),
    /// No such table here — and therefore on no member, since table existence is
    /// apply-visible.
    NoSuchTable(String),
}

impl std::fmt::Display for ChunkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadTarget(name) => write!(f, "{name:?} is not a valid table name"),
            Self::NoSuchTable(name) => write!(f, "no table {name:?} to evict from"),
        }
    }
}

/// One bounded, deterministically ordered eviction chunk.
///
/// The spelling is pinned by
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs`, and neither half of
/// it is cosmetic. **Bounded**, because the chunk runs on the single serial
/// applier, and an unbounded `DELETE` after a TTL reduction stalls the log for
/// its whole duration. **Ordered by `(delete_after, id)`**, because members may
/// legitimately differ in physical storage shape — so an unordered `LIMIT n`
/// removes whatever rows the plan reaches first, which is not a group-wide
/// constant. The `id` tiebreak is load-bearing on its own: a
/// `topic.changed { recalculateExisting, mode: absolute }` stamps an arbitrary
/// number of rows with one identical `delete_after`, and without it the boundary
/// *inside* that cohort is again a property of the plan.
///
/// `ORDER BY`/`LIMIT` sit in a subselect because turso's translator refuses them
/// directly on a `DELETE`. That is the design, not a fallback.
///
/// The predicate is `<`, never `<=`: a row sitting exactly at the cutoff
/// survives. [`any_expired`] must spell it the same way, or the two disagree
/// about the boundary and the driver loop either spins or over-evicts.
///
/// `cutoff` and `max_events` are interpolated rather than bound so the statement
/// is textually the one the conformance test measures.
///
/// # The target's column contract
///
/// Every eviction target must carry an `id` primary key and a nullable `delete_after`. The event
/// store does by construction, and so does a `{type}_projections` table, which
/// `crate::storage::projection::create_table` creates. A target missing either column makes this
/// statement fail, and that failure would escape `apply()` *deterministically on every member* —
/// a poison pill rather than a local fault, which is the one outcome this module cannot absorb.
pub fn chunk(
    conn: &Conn,
    table: &str,
    cutoff: i64,
    max_events: u64,
) -> Result<Result<(), ChunkError>, LimboError> {
    if !is_plain_identifier(table) {
        return Ok(Err(ChunkError::BadTarget(table.to_string())));
    }
    if !table_exists(conn, table)? {
        return Ok(Err(ChunkError::NoSuchTable(table.to_string())));
    }
    conn.execute(Sql::new(format!(
        "DELETE FROM {table} WHERE id IN ( \
             SELECT id FROM {table} \
              WHERE delete_after < {cutoff} \
              ORDER BY delete_after, id \
              LIMIT {max_events} \
         )"
    ))?)?;
    Ok(Ok(()))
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
    /// No such table, or a name that could never be one.
    NoSuchTable,
}

/// Is there any row left for a chunk to take?
///
/// An existence probe rather than `count(*)`: the driver loop only branches on
/// zero/nonzero, and `count(*)` scans the whole backlog in exactly the
/// post-TTL-reduction case the loop exists to handle. The predicate must match
/// [`chunk`]'s exactly — see its note on `<`.
///
/// Unlike [`chunk`], this runs *outside* `apply()`, which is why it can afford to distinguish a
/// missing table rather than having to fold it into a deterministic verdict.
pub fn probe(conn: &Conn, table: &str, cutoff: i64) -> Result<Probe, LimboError> {
    if !is_plain_identifier(table) || !table_exists(conn, table)? {
        return Ok(Probe::NoSuchTable);
    }
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT 1 FROM {table} WHERE delete_after < {cutoff} LIMIT 1"
    ))?)?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(if found { Probe::Expired } else { Probe::Quiet })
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

/// How many members of the chain from `root` under `link_key` are still stored.
///
/// Counts stored events rather than `chain` rows, because the seed `SELECT ?1` puts the root into
/// `chain` even once the root is gone. Spelled as the companion query in
/// `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`.
pub fn chain_count(conn: &Conn, root: &str, link_key: &str) -> Result<u64, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{CHAIN_CTE}SELECT count(*) FROM es_events WHERE id IN (SELECT id FROM chain)"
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

/// Delete the newest `max_events` stored members of the chain from `root` under `link_key`.
///
/// The statement is the one `turso-conformance/tests/claim_recursive_cte_chain_delete.rs`
/// measures. Newest first by `(log_index, part)`: an edge is recorded only when its target is
/// already stored, so every member is newer than the member it links to, and what a chunk leaves
/// behind is still connected to the root. The root goes last. `ORDER BY`/`LIMIT` sit in a
/// subselect for the same reason as in [`chunk`]. Edges of deleted events go by `ON DELETE
/// CASCADE`.
pub fn chain_chunk(
    conn: &Conn,
    root: &str,
    link_key: &str,
    max_events: u64,
) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "{CHAIN_CTE}DELETE FROM es_events WHERE id IN ( \
           SELECT id FROM es_events WHERE id IN (SELECT id FROM chain) \
           ORDER BY log_index DESC, part DESC LIMIT ?3)"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(root.to_string()))?;
    stmt.bind_at(position(2), Value::build_text(link_key.to_string()))?;
    stmt.bind_at(position(3), Value::from_i64(max_events as i64))?;
    stmt.run_ignore_rows()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_an_event_moves_its_headers_and_body_rather_than_copying_them() {
        let event = StoredEvent {
            id: "id".to_string(),
            log_index: 1,
            part: 0,
            topic: "t".to_string(),
            event_kind: "k".to_string(),
            headers: b"[]".to_vec(),
            body: b"payload".to_vec(),
            ingested_at: 0,
            delete_after: None,
        };
        let headers = event.headers.as_ptr();
        let body = event.body.as_ptr();

        let values = row_values(event);

        let Value::Blob(bound_headers) = &values[5] else {
            panic!("headers should bind as a blob, got {:?}", values[5]);
        };
        let Value::Blob(bound_body) = &values[6] else {
            panic!("body should bind as a blob, got {:?}", values[6]);
        };
        assert_eq!(bound_headers.as_ptr(), headers);
        assert_eq!(bound_body.as_ptr(), body);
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
            let event = StoredEvent {
                id: format!("{log_index}.{part}"),
                log_index,
                part,
                topic: "t".to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                body: Vec::new(),
                ingested_at,
                delete_after: None,
            };
            insert(&tx, event).expect("insert");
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
}
