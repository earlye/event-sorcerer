//! Projection tables: one `{type}_projections` table per projection type, and the helpers that
//! create it and write its rows.
//!
//! A row is one entity, stored as an unstructured MIME document: its headers (JSON-encoded, as
//! `es_events` stores them) and its body. `source_index` orders writes to one entity: a write
//! whose source index does not exceed the stored row's is a no-op ([`upsert_row`]). That is safe
//! only because every write replaces the whole entity.
//!
//! A delete leaves a **tombstone**: a row whose `deleted_by` is set, which keeps the delete's
//! source index so that the guard refuses a stale upsert that arrives after it. A newer upsert
//! replaces the tombstone, which is how an entity is undeleted. Readers never see a tombstone
//! ([`read_row`], [`read_rows`], [`count_rows`]). Checkpoints carry them, because they are state
//! ([`read_stored_rows`], [`count_stored_rows`]).
//!
//! A row that passes its type's TTL becomes a tombstone too, left by the TTL time check
//! ([`expire`], ADR 0018), and a tombstone that passes the type's tombstone TTL is deleted. A
//! type whose tombstone TTL is `0` keeps no tombstones: a delete or an expiry removes the row
//! outright ([`write_row`], [`expire`]; ADR 0023).
//!
//! A table has an `id` primary key and a nullable `delete_after`, indexed with `id` for
//! [`expire`]'s `(delete_after, id)` order. Every row also records `upserted_at`,
//! `upserted_log_index` and `upserted_part`: the ingestion stamp of the entry that last wrote it,
//! an upsert, a delete or an expiry, and the position of the part that did. A
//! `topic.changed { recalculateExisting }` recomputes a row's `delete_after` from `upserted_at`,
//! and leaves alone the rows written at or after its own position ([`recalc_page`]).
//!
//! Every function that names a projection table takes a [`ProjectionType`], whose name has been
//! checked, and interpolates its [`ProjectionType::table`], whose `Display` is the quoted
//! identifier. A namespaced type's table has a dot in its name (`"metrics.health_projections"`),
//! so an unquoted name would not parse.

use std::time::Duration;

use turso_core::{LimboError, Value};

use crate::bundle::{self, Headers};
use crate::storage::event_store::{self, table_exists};
use crate::storage::registry::keeps_tombstones;
use crate::storage::turso_db::{Conn, Prepared, Sql};
use crate::topic::{ProjectionTable, ProjectionType};

/// The rows of a checkpoint's projection tables that this member is receiving, until a checkpoint
/// install copies them into their tables. Created when the first row is staged, so a db that
/// never received one has no such table.
pub const STAGING_TABLE: &str = "es_checkpoint_projection_staging";

/// One row of a projection table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionRow {
    /// The entity's id.
    pub id: String,
    /// The position that the write came from; see the module docs.
    pub source_index: u64,
    /// The entity's headers, JSON-encoded.
    pub headers: Vec<u8>,
    pub body: Vec<u8>,
    /// `None` means never evict.
    pub delete_after: Option<i64>,
    /// Set only on a tombstone: the `es-deleted-by` of the delete that left it. A tombstone's
    /// body is empty, and its headers are an empty list, or only [`bundle::ES_CONSENSUS`] when a
    /// bypassed write left it.
    pub deleted_by: Option<String>,
    /// The ingestion stamp of the entry that wrote the row; the base time from which a relative
    /// TTL recalculation recomputes `delete_after`.
    pub upserted_at: i64,
    /// The log index of the entry that wrote the row.
    pub upserted_log_index: u64,
    /// The part of that entry that wrote the row.
    pub upserted_part: u32,
}

impl ProjectionRow {
    /// The tombstone for row `id`, left by `deleted_by`, expiring at `delete_after`, and written
    /// by `written_by`. `bypassed` says whether the delete was a bypassed write.
    pub(crate) fn tombstone(
        id: String,
        source_index: u64,
        deleted_by: &str,
        delete_after: Option<i64>,
        written_by: WrittenBy,
        bypassed: bool,
    ) -> Self {
        let mut headers = Headers::new();
        if bypassed {
            mark_bypassed(&mut headers);
        }
        Self {
            id,
            source_index,
            headers: serde_json::to_vec(&headers).expect("headers are always serializable"),
            body: Vec::new(),
            delete_after,
            deleted_by: Some(deleted_by.to_string()),
            upserted_at: written_by.at,
            upserted_log_index: written_by.log_index,
            upserted_part: written_by.part,
        }
    }
}

/// Adds the header that marks a stored row, or a `/ws/v1` document for one, as made by a
/// bypassed write.
pub fn mark_bypassed(headers: &mut Headers) {
    headers.push(bundle::ES_CONSENSUS, bundle::ES_CONSENSUS_BYPASS);
}

/// A change to the projection tables, as the state machine announces it to live subscribers once
/// the transaction that made it commits: by `apply()`, by a bypassed write, or by a checkpoint
/// install (`Replaced`). A bypassed write is announced by the leader after it stores the write,
/// and by each follower after it stores the leader's push. A write that lost the ordering guard
/// changed nothing, so it is not announced. A live row that a projection TTL chunk turns into a
/// tombstone is announced as `Deleted` ([`expire`]); a tombstone that the chunk deletes is not
/// announced, because subscribers never hold tombstones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProjectionWrite {
    /// A `projection-entry.upserted`, or a registry write by a topic control event or a topic
    /// auto-create, wrote `row`. A bypassed upsert's row carries [`bundle::ES_CONSENSUS`] in its
    /// headers.
    Upserted {
        projection_type: ProjectionType,
        row: ProjectionRow,
    },
    /// A `projection-entry.deleted` left a tombstone for row `id`, whether or not a live row was
    /// there before it, or, when its type keeps no tombstones, removed the row if there was one.
    /// Or a projection TTL chunk turned live row `id` into a tombstone, or removed it, with
    /// [`bundle::ES_TTL_TIME_CHECK`] as `deleted_by`. `bypassed` says whether the delete was a
    /// bypassed write; a TTL chunk's never is.
    Deleted {
        projection_type: ProjectionType,
        id: String,
        source_index: u64,
        deleted_by: String,
        bypassed: bool,
    },
    /// A checkpoint install replaced every projection table, so a subscriber must read the
    /// current rows again.
    Replaced,
}

impl ProjectionWrite {
    /// The write that storing `row` of `projection_type` made: `Deleted` for a tombstone,
    /// `Upserted` otherwise.
    pub(crate) fn stored(
        projection_type: ProjectionType,
        row: ProjectionRow,
        bypassed: bool,
    ) -> Self {
        match row.deleted_by {
            Some(deleted_by) => ProjectionWrite::Deleted {
                projection_type,
                id: row.id,
                source_index: row.source_index,
                deleted_by,
                bypassed,
            },
            None => ProjectionWrite::Upserted {
                projection_type,
                row,
            },
        }
    }
}

fn position(index: usize) -> std::num::NonZeroUsize {
    std::num::NonZeroUsize::new(index).expect("bind positions are 1-based")
}

/// `source_index` as SQLite stores it. An index above `i64::MAX` is an error rather than a
/// clamped value, because a clamped value would let later writes past the ordering guard.
fn source_index_value(source_index: u64) -> Result<Value, LimboError> {
    i64::try_from(source_index)
        .map(Value::from_i64)
        .map_err(|_| {
            LimboError::ConversionError(format!("source index {source_index} exceeds i64::MAX"))
        })
}

/// `delete_after` as SQLite stores it: `NULL` for never.
fn delete_after_value(delete_after: Option<i64>) -> Value {
    delete_after.map_or(Value::Null, Value::from_i64)
}

/// `deleted_by` as SQLite stores it: `NULL` for a live row.
fn deleted_by_value(deleted_by: Option<String>) -> Value {
    deleted_by.map_or(Value::Null, Value::build_text)
}

/// Refuses a guarded write to the registry's table or to `es.consumers`. Only `apply()` writes
/// them: the registry through `registry::write`, and `es.consumers` from acks.
fn refuse_reserved(projection_type: &ProjectionType) -> Result<(), LimboError> {
    if projection_type.is_reserved() {
        return Err(LimboError::ConversionError(format!(
            "{projection_type} is written only by apply()"
        )));
    }
    Ok(())
}

/// Refuses headers that a checkpoint could not carry: bytes that are not JSON-encoded headers,
/// or a header under the reserved `es-meta-` prefix, which the checkpoint stream refuses. Such a
/// row would stop every later checkpoint, so it is refused when it is written.
fn check_headers(headers: &[u8]) -> Result<(), LimboError> {
    let decoded: Headers = serde_json::from_slice(headers)
        .map_err(|e| LimboError::ConversionError(format!("row headers do not decode: {e}")))?;
    if let Some((name, _)) = decoded.iter().find(|(name, _)| {
        name.to_ascii_lowercase()
            .starts_with(bundle::ES_META_PREFIX)
    }) {
        return Err(LimboError::ConversionError(format!(
            "row header {name:?} is under the reserved {} prefix",
            bundle::ES_META_PREFIX
        )));
    }
    Ok(())
}

/// The SQL that creates `table` and its eviction index, if they do not exist.
fn create_sql(table: &ProjectionTable) -> String {
    let index = table.delete_after_index();
    format!(
        "CREATE TABLE IF NOT EXISTS {table} ( \
             id TEXT PRIMARY KEY, \
             source_index INTEGER NOT NULL, \
             headers BLOB NOT NULL, \
             body BLOB NOT NULL, \
             delete_after INTEGER, \
             deleted_by TEXT, \
             upserted_at INTEGER NOT NULL, \
             upserted_log_index INTEGER NOT NULL, \
             upserted_part INTEGER NOT NULL \
         ); \
         CREATE INDEX IF NOT EXISTS {index} ON {table} (delete_after, id);"
    )
}

/// Creates `projection_type`'s table if it does not exist.
pub fn create_table(conn: &Conn, projection_type: &ProjectionType) -> Result<(), LimboError> {
    conn.execute(Sql::new(create_sql(&projection_type.table()))?)
}

/// Drops `projection_type`'s table, and its rows, if it exists.
pub fn drop_table(conn: &Conn, projection_type: &ProjectionType) -> Result<(), LimboError> {
    conn.execute(Sql::new(format!(
        "DROP TABLE IF EXISTS {}",
        projection_type.table()
    ))?)
}

/// Does `projection_type`'s table exist?
pub fn table_exists_for(conn: &Conn, projection_type: &ProjectionType) -> Result<bool, LimboError> {
    table_exists(conn, projection_type.table().name())
}

/// Writes `row` in place of any stored row with its id, without the ordering guard.
///
/// For writes that are already in order: the registry's writes inside `apply()`, and the
/// tombstones that [`expire`] leaves, which keep the expired row's own source index.
pub(crate) fn put_row(
    conn: &Conn,
    projection_type: &ProjectionType,
    row: ProjectionRow,
) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT OR REPLACE INTO {} ({ROW_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        projection_type.table()
    ))?)?;
    bind_row(&mut stmt, row)?;
    stmt.run_ignore_rows()
}

/// Writes `body` as JSON, as the row `id` of `projection_type`, without the ordering guard, and
/// appends the write to `writes` so that subscribers to the type hear of it. The row's source
/// index is `written_by.log_index`, and it records `written_by` as the part that wrote it. For
/// the reserved types, which only `apply()` writes, in log order.
pub(crate) fn put_json_row(
    conn: &Conn,
    projection_type: ProjectionType,
    id: String,
    written_by: WrittenBy,
    body: &impl serde::Serialize,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<(), LimboError> {
    let mut headers = Headers::new();
    headers.push(bundle::CONTENT_TYPE, "application/json");
    let headers = serde_json::to_vec(&headers)
        .map_err(|e| LimboError::ConversionError(format!("{projection_type} row headers: {e}")))?;
    let body = serde_json::to_vec(body)
        .map_err(|e| LimboError::ConversionError(format!("{projection_type} row body: {e}")))?;
    let row = ProjectionRow {
        id,
        source_index: written_by.log_index,
        headers,
        body,
        delete_after: None,
        deleted_by: None,
        upserted_at: written_by.at,
        upserted_log_index: written_by.log_index,
        upserted_part: written_by.part,
    };
    put_row(conn, &projection_type, row.clone())?;
    writes.push(ProjectionWrite::Upserted {
        projection_type,
        row,
    });
    Ok(())
}

/// Binds `row` to the first placeholders of a statement that lists [`ROW_COLUMNS`] in that order.
fn bind_row(stmt: &mut Prepared<'_>, row: ProjectionRow) -> Result<(), LimboError> {
    for (index, value) in row_values(row)?.into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    Ok(())
}

/// The `SET` list of an upsert that replaces every column in [`ROW_COLUMNS`] except `id` with the
/// incoming value, so that the list cannot drift from the columns that are inserted.
fn set_every_column() -> String {
    ROW_COLUMNS
        .split(", ")
        .filter(|column| *column != "id")
        .map(|column| format!("{column} = excluded.{column}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The values of [`ROW_COLUMNS`], in order.
fn row_values(row: ProjectionRow) -> Result<[Value; 9], LimboError> {
    Ok([
        Value::build_text(row.id),
        source_index_value(row.source_index)?,
        Value::Blob(row.headers),
        Value::Blob(row.body),
        delete_after_value(row.delete_after),
        deleted_by_value(row.deleted_by),
        Value::from_i64(row.upserted_at),
        Value::from_i64(row.upserted_log_index as i64),
        Value::from_i64(row.upserted_part as i64),
    ])
}

/// Writes `row`, live or a tombstone, in place of the stored row with its id, under the ordering
/// guard: if a stored row, live or a tombstone, has a source index at or above
/// `row.source_index`, nothing is written. Returns whether the row was written. A live row that
/// replaces a tombstone is live again. A tombstone for an id with no stored row is written too,
/// so that a stale upsert that arrives later is refused.
///
/// The guard and the write are one `INSERT … ON CONFLICT(id) DO UPDATE … WHERE` statement, so no
/// other writer can change the row between the comparison and the write. Returns true when
/// `RETURNING` produces a row, which depends only on apply-visible state. The turso wrapper does
/// not expose a rows-changed count. The conformance test
/// `turso-conformance/tests/claim_conditional_upsert.rs` pins that a skipped `DO UPDATE` returns no
/// row (that test opens its connection with MVCC on; the product does not enable it yet). A caller
/// inside `apply()` reports a write that loses the guard as Applied. The registry's own type and
/// `es.consumers` are refused, and so are headers that are not JSON-encoded headers or that use a
/// reserved `es-meta-` name.
fn upsert_row(
    conn: &Conn,
    projection_type: &ProjectionType,
    row: ProjectionRow,
) -> Result<bool, LimboError> {
    refuse_reserved(projection_type)?;
    check_headers(&row.headers)?;
    let table = projection_type.table();
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO {table} ({ROW_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(id) DO UPDATE SET {set} \
         WHERE excluded.source_index > {table}.source_index \
         RETURNING id",
        set = set_every_column()
    ))?)?;
    bind_row(&mut stmt, row)?;
    let mut written = false;
    stmt.run_with_row_callback(|_| {
        written = true;
        Ok(())
    })?;
    Ok(written)
}

/// [`upsert_row`] for a type whose tombstone TTL is `tombstone_ttl`. When the type keeps
/// no tombstones (see [`keeps_tombstones`]) and `row` is a tombstone, no tombstone is written:
/// the stored row, if there is one, is deleted instead, under the same guard. Returns whether
/// the write won the guard.
///
/// The guard and the delete are one `DELETE … WHERE source_index < ?` statement, as in
/// [`upsert_row`]. A row that is still stored after it outranks the delete, so the write lost the
/// guard exactly when a row with the id remains; a delete of an id with no row wins.
pub fn write_row(
    conn: &Conn,
    projection_type: &ProjectionType,
    row: ProjectionRow,
    tombstone_ttl: Option<Duration>,
) -> Result<bool, LimboError> {
    if keeps_tombstones(tombstone_ttl) || row.deleted_by.is_none() {
        return upsert_row(conn, projection_type, row);
    }
    refuse_reserved(projection_type)?;
    let table = projection_type.table();
    let mut stmt = conn.prepare(Sql::new(format!(
        "DELETE FROM {table} WHERE id = ? AND source_index < ?"
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(row.id.clone()))?;
    stmt.bind_at(position(2), source_index_value(row.source_index)?)?;
    stmt.run_ignore_rows()?;
    drop(stmt);
    let mut stmt = conn.prepare(Sql::new(format!("SELECT 1 FROM {table} WHERE id = ?"))?)?;
    stmt.bind_at(position(1), Value::build_text(row.id))?;
    let mut kept = false;
    stmt.run_with_row_callback(|_| {
        kept = true;
        Ok(())
    })?;
    Ok(!kept)
}

/// The part that writes a row: its entry's ingestion stamp and its position, which the row
/// records as `upserted_at`, `upserted_log_index` and `upserted_part`. A bypassed write has no
/// entry of its own: it records the leader's stamp, the log index that its response reports, and
/// its part in the bypassed bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WrittenBy {
    pub at: i64,
    pub log_index: u64,
    pub part: u32,
}

/// Why a projection TTL chunk could not run: its type has no table here, and therefore on no
/// member, since table existence is apply-visible. That is what lets `apply()` turn it into a
/// rejection rather than an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoSuchTable(pub String);

impl std::fmt::Display for NoSuchTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no table {:?} for a projection TTL chunk", self.0)
    }
}

/// One projection TTL chunk over `projection_type`'s table, run by the chunk part `written_by`,
/// against a `cutoff` that is the chunk entry's leader-stamped ingestion time, `written_by.at`
/// (ADR 0005), with the type's TTL handled as ADR 0018 decides.
///
/// It takes at most `max_events` rows whose `delete_after` is below `cutoff`, in
/// `(delete_after, id)` order, live rows and tombstones together, bounded and ordered for the
/// reasons that `event_store::chunk` gives. Only the predicate and the order are shared with that
/// statement; the conformance test does not pin this one. The predicate is `<`, as in
/// `event_store::probe`, which the TTL driver uses to decide whether a chunk has work.
///
/// A live row becomes a tombstone that keeps its own source index, with
/// [`bundle::ES_TTL_TIME_CHECK`] as `deleted_by`, expiring `tombstone_ttl` after `cutoff` (never,
/// when that is `None`), and is returned as a [`ProjectionWrite::Deleted`] in that order. With a
/// `tombstone_ttl` of zero the live row is deleted instead, and still returned. A tombstone
/// is deleted and not returned. The rows are picked before any is changed, so a chunk never
/// deletes a tombstone that it made. A new tombstone records `written_by`, the chunk's own stamp
/// and position, since its `delete_after` derives from them.
///
/// A missing table is a [`NoSuchTable`]. Passing the registry's own type, or `es.consumers`, is
/// an error, not a rejection, so a caller inside `apply()` must refuse them first, as
/// `run_projection_chunk` does through `ProjectionType::new`.
pub fn expire(
    conn: &Conn,
    projection_type: &ProjectionType,
    written_by: WrittenBy,
    max_events: u64,
    tombstone_ttl: Option<Duration>,
) -> Result<Result<Vec<ProjectionWrite>, NoSuchTable>, LimboError> {
    refuse_reserved(projection_type)?;
    let cutoff = written_by.at;
    let table = projection_type.table();
    if !table_exists(conn, table.name())? {
        return Ok(Err(NoSuchTable(table.name().to_string())));
    }
    let keep_tombstones = keeps_tombstones(tombstone_ttl);
    let tombstone_delete_after = crate::storage::registry::expires_at(cutoff, tombstone_ttl);
    let limit = i64::try_from(max_events).unwrap_or(i64::MAX);
    let doomed_ids = format!(
        "SELECT id FROM {table} \
          WHERE delete_after < {cutoff} \
          ORDER BY delete_after, id \
          LIMIT {limit}"
    );
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT id, source_index FROM {table} \
          WHERE id IN ({doomed_ids}) AND {LIVE} \
          ORDER BY delete_after, id"
    ))?)?;
    let mut expired = Vec::new();
    stmt.run_with_row_callback(|row| {
        expired.push((row.get::<String>(0)?, row.get::<i64>(1)? as u64));
        Ok(())
    })?;
    drop(stmt);
    let only_tombstones = if keep_tombstones {
        format!(" AND NOT ({LIVE})")
    } else {
        String::new()
    };
    conn.execute(Sql::new(format!(
        "DELETE FROM {table} WHERE id IN ({doomed_ids}){only_tombstones}"
    ))?)?;

    let mut writes = Vec::new();
    for (id, source_index) in expired {
        if keep_tombstones {
            put_row(
                conn,
                projection_type,
                ProjectionRow::tombstone(
                    id.clone(),
                    source_index,
                    bundle::ES_TTL_TIME_CHECK,
                    tombstone_delete_after,
                    written_by,
                    false,
                ),
            )?;
        }
        writes.push(ProjectionWrite::Deleted {
            projection_type: projection_type.clone(),
            id,
            source_index,
            deleted_by: bundle::ES_TTL_TIME_CHECK.to_string(),
            bypassed: false,
        });
    }
    Ok(Ok(writes))
}

/// A row that a TTL recalculation chunk recomputes, as [`recalc_page`] returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecalcRow {
    pub id: String,
    pub upserted_at: i64,
    pub tombstone: bool,
}

/// Which rows of a projection type a TTL recalculation recomputes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowClasses {
    /// Live rows and tombstones.
    All,
    /// Live rows only.
    Live,
    /// Tombstones only.
    Tombstones,
}

/// The next rows of `projection_type` that a TTL recalculation recomputes: at most `limit` rows
/// of `classes` whose id is after `after` and whose `(upserted_log_index, upserted_part)` is below
/// `bound`, in id order. `bound` is the position of the `topic.changed`: a row written at or
/// after it already has the new TTL, so it is left out.
///
/// A plain bounded `SELECT`; the caller computes each row's new `delete_after` and writes it with
/// [`set_delete_after`]. The registry's own type and `es.consumers` are refused.
pub fn recalc_page(
    conn: &Conn,
    projection_type: &ProjectionType,
    after: Option<&str>,
    (bound_log_index, bound_part): event_store::Position,
    classes: RowClasses,
    limit: u64,
) -> Result<Vec<RecalcRow>, LimboError> {
    refuse_reserved(projection_type)?;
    let class = match classes {
        RowClasses::All => String::new(),
        RowClasses::Live => format!(" AND {LIVE}"),
        RowClasses::Tombstones => format!(" AND NOT ({LIVE})"),
    };
    let after_clause = if after.is_some() { " AND id > ?4" } else { "" };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT id, upserted_at, deleted_by FROM {} \
          WHERE (upserted_log_index < ?2 \
                 OR (upserted_log_index = ?2 AND upserted_part < ?3)){class}{after_clause} \
          ORDER BY id LIMIT ?1",
        projection_type.table()
    ))?)?;
    stmt.bind_at(
        position(1),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    )?;
    stmt.bind_at(
        position(2),
        Value::from_i64(i64::try_from(bound_log_index).unwrap_or(i64::MAX)),
    )?;
    stmt.bind_at(position(3), Value::from_i64(bound_part as i64))?;
    if let Some(after) = after {
        stmt.bind_at(position(4), Value::build_text(after.to_string()))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(RecalcRow {
            id: row.get::<String>(0)?,
            upserted_at: row.get::<i64>(1)?,
            tombstone: !matches!(row.get::<&Value>(2)?, Value::Null),
        });
        Ok(())
    })?;
    Ok(out)
}

/// Sets row `id`'s `delete_after`, leaving the rest of the row as it is. The registry's own type and
/// `es.consumers` are refused.
pub fn set_delete_after(
    conn: &Conn,
    projection_type: &ProjectionType,
    id: &str,
    delete_after: Option<i64>,
) -> Result<(), LimboError> {
    refuse_reserved(projection_type)?;
    let mut stmt = conn.prepare(Sql::new(format!(
        "UPDATE {} SET delete_after = ? WHERE id = ?",
        projection_type.table()
    ))?)?;
    stmt.bind_at(position(1), delete_after_value(delete_after))?;
    stmt.bind_at(position(2), Value::build_text(id.to_string()))?;
    stmt.run_ignore_rows()
}

const ROW_COLUMNS: &str =
    "id, source_index, headers, body, delete_after, deleted_by, upserted_at, upserted_log_index, \
     upserted_part";

/// The condition that leaves tombstones out.
const LIVE: &str = "deleted_by IS NULL";

fn row_at(row: &turso_core::Row, first: usize) -> Result<ProjectionRow, LimboError> {
    let blob = |index: usize| -> Result<Vec<u8>, LimboError> {
        match row.get::<&Value>(index)? {
            Value::Blob(bytes) => Ok(bytes.clone()),
            other => Err(LimboError::ConversionError(format!(
                "column {index} is {other:?}, expected a blob"
            ))),
        }
    };
    let delete_after = match row.get::<&Value>(first + 4)? {
        Value::Null => None,
        Value::Numeric(turso_core::Numeric::Integer(n)) => Some(*n),
        other => {
            return Err(LimboError::ConversionError(format!(
                "delete_after is {other:?}, expected an integer or null"
            )))
        }
    };
    let deleted_by = match row.get::<&Value>(first + 5)? {
        Value::Null => None,
        Value::Text(text) => Some(text.as_str().to_string()),
        other => {
            return Err(LimboError::ConversionError(format!(
                "deleted_by is {other:?}, expected text or null"
            )))
        }
    };
    Ok(ProjectionRow {
        id: row.get::<String>(first)?,
        source_index: row.get::<i64>(first + 1)? as u64,
        headers: blob(first + 2)?,
        body: blob(first + 3)?,
        delete_after,
        deleted_by,
        upserted_at: row.get::<i64>(first + 6)?,
        upserted_log_index: row.get::<i64>(first + 7)? as u64,
        upserted_part: row.get::<i64>(first + 8)? as u32,
    })
}

/// Row `id` of `projection_type`, if it is stored and is not a tombstone.
pub fn read_row(
    conn: &Conn,
    projection_type: &ProjectionType,
    id: &str,
) -> Result<Option<ProjectionRow>, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {ROW_COLUMNS} FROM {} WHERE id = ? AND {LIVE}",
        projection_type.table()
    ))?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = None;
    stmt.run_with_row_callback(|row| {
        found = Some(row_at(row, 0)?);
        Ok(())
    })?;
    Ok(found)
}

/// At most `limit` rows of `projection_type` with an id after `after`, in id order, leaving out
/// tombstones. A tombstone does not count towards `limit`, and `after` may name one.
pub fn read_rows(
    conn: &Conn,
    projection_type: &ProjectionType,
    after: Option<&str>,
    limit: u64,
) -> Result<Vec<ProjectionRow>, LimboError> {
    read_page(conn, projection_type, after, limit, true)
}

/// [`read_rows`] with tombstones included, for a checkpoint.
pub fn read_stored_rows(
    conn: &Conn,
    projection_type: &ProjectionType,
    after: Option<&str>,
    limit: u64,
) -> Result<Vec<ProjectionRow>, LimboError> {
    read_page(conn, projection_type, after, limit, false)
}

fn read_page(
    conn: &Conn,
    projection_type: &ProjectionType,
    after: Option<&str>,
    limit: u64,
    live_only: bool,
) -> Result<Vec<ProjectionRow>, LimboError> {
    let conditions: Vec<&str> = [after.map(|_| "id > ?2"), live_only.then_some(LIVE)]
        .into_iter()
        .flatten()
        .collect();
    let filter = if conditions.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", conditions.join(" AND "))
    };
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT {ROW_COLUMNS} FROM {} {filter} ORDER BY id LIMIT ?1",
        projection_type.table()
    ))?)?;
    stmt.bind_at(
        position(1),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    )?;
    if let Some(after) = after {
        stmt.bind_at(position(2), Value::build_text(after.to_string()))?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// How many rows `projection_type`'s table holds, leaving out tombstones.
pub fn count_rows(conn: &Conn, projection_type: &ProjectionType) -> Result<u64, LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT count(*) FROM {} WHERE {LIVE}",
        projection_type.table()
    ))?)?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        count = row.get::<i64>(0)? as u64;
        Ok(())
    })?;
    Ok(count)
}

/// How many rows `projection_type`'s table holds, tombstones included.
pub fn count_stored_rows(conn: &Conn, projection_type: &ProjectionType) -> Result<u64, LimboError> {
    event_store::count(conn, projection_type.table().name())
}

/// Creates the staging table if it does not exist.
pub fn create_staging(conn: &Conn) -> Result<(), LimboError> {
    conn.execute(Sql::new(format!(
        "CREATE TABLE IF NOT EXISTS {STAGING_TABLE} ( \
             projection_type TEXT NOT NULL, \
             id TEXT NOT NULL, \
             source_index INTEGER NOT NULL, \
             headers BLOB NOT NULL, \
             body BLOB NOT NULL, \
             delete_after INTEGER, \
             deleted_by TEXT, \
             upserted_at INTEGER NOT NULL, \
             upserted_log_index INTEGER NOT NULL, \
             upserted_part INTEGER NOT NULL, \
             PRIMARY KEY (projection_type, id) \
         )"
    ))?)
}

/// Adds one row of a checkpoint being received to the staging table, which
/// [`create_staging`] must have created. A row that is already staged is replaced, because a
/// resumed stream sends every projection row again.
pub fn stage(
    conn: &Conn,
    projection_type: &ProjectionType,
    row: ProjectionRow,
) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT OR REPLACE INTO {STAGING_TABLE} \
             (projection_type, {ROW_COLUMNS}) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    ))?)?;
    stmt.bind_at(
        position(1),
        Value::build_text(projection_type.name().to_string()),
    )?;
    for (index, value) in row_values(row)?.into_iter().enumerate() {
        stmt.bind_at(position(index + 2), value)?;
    }
    stmt.run_ignore_rows()
}

/// How many projection rows are staged.
pub fn count_staged(conn: &Conn) -> Result<u64, LimboError> {
    if !table_exists(conn, STAGING_TABLE)? {
        return Ok(0);
    }
    event_store::count(conn, STAGING_TABLE)
}

/// Discards every staged projection row.
pub fn clear_staging(conn: &Conn) -> Result<(), LimboError> {
    if !table_exists(conn, STAGING_TABLE)? {
        return Ok(());
    }
    conn.execute(Sql::new(format!("DELETE FROM {STAGING_TABLE}"))?)
}

/// Creates `projection_type`'s table, empty, and copies its staged rows into it.
pub fn install_from_staging(
    conn: &Conn,
    projection_type: &ProjectionType,
) -> Result<(), LimboError> {
    let table = projection_type.table();
    create_table(conn, projection_type)?;
    conn.execute(Sql::new(format!("DELETE FROM {table}"))?)?;
    if !table_exists(conn, STAGING_TABLE)? {
        return Ok(());
    }
    let mut stmt = conn.prepare(Sql::new(format!(
        "INSERT INTO {table} ({ROW_COLUMNS}) \
         SELECT {ROW_COLUMNS} FROM {STAGING_TABLE} WHERE projection_type = ?"
    ))?)?;
    stmt.bind_at(
        position(1),
        Value::build_text(projection_type.name().to_string()),
    )?;
    stmt.run_ignore_rows()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::state_machine;
    use crate::storage::turso_db::{self, scratch_storage, Handle};

    fn store() -> Handle {
        let (db, _) = turso_db::open(
            &scratch_storage(),
            state_machine::TABLES,
            &state_machine::init_sql(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        db.handle("test")
    }

    fn row(id: &str, source_index: u64, body: &str) -> ProjectionRow {
        ProjectionRow {
            id: id.to_string(),
            source_index,
            headers: b"[]".to_vec(),
            body: body.as_bytes().to_vec(),
            delete_after: None,
            deleted_by: None,
            upserted_at: 0,
            upserted_log_index: 0,
            upserted_part: 0,
        }
    }

    const DELETED_BY: &str = "01890a5d-ac96-774b-bcce-b302099a8057";

    const BY: WrittenBy = WrittenBy {
        at: 0,
        log_index: 0,
        part: 0,
    };

    /// A guarded delete through [`upsert_row`], as `apply()` makes one.
    fn delete_row(
        conn: &Conn,
        projection_type: &ProjectionType,
        id: &str,
        source_index: u64,
        deleted_by: &str,
        delete_after: Option<i64>,
        written_by: WrittenBy,
    ) -> Result<bool, LimboError> {
        let tombstone = ProjectionRow::tombstone(
            id.to_string(),
            source_index,
            deleted_by,
            delete_after,
            written_by,
            false,
        );
        upsert_row(conn, projection_type, tombstone)
    }

    #[test]
    fn the_guard_refuses_writes_that_do_not_outrank_the_stored_row() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        assert!(table_exists_for(&tx, &ty).expect("exists"));

        let five = row("a", 5, "five");
        assert!(upsert_row(&tx, &ty, five.clone()).expect("first write"));
        assert!(!upsert_row(&tx, &ty, row("a", 5, "same index")).expect("equal"));
        assert!(!upsert_row(&tx, &ty, row("a", 4, "older")).expect("older"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), Some(five));

        // Every non-key column except `deleted_by` differs from the stored one, so a column that
        // the update leaves out would show up as a mismatch. The tombstone test below covers
        // `deleted_by`.
        let six = ProjectionRow {
            headers: br#"[["x-color","blue"]]"#.to_vec(),
            delete_after: Some(42),
            upserted_at: 1,
            upserted_log_index: 2,
            upserted_part: 3,
            ..row("a", 6, "six")
        };
        assert!(upsert_row(&tx, &ty, six.clone()).expect("newer"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), Some(six.clone()));

        assert!(!delete_row(&tx, &ty, "a", 6, DELETED_BY, None, BY).expect("equal delete"));
        assert!(!delete_row(&tx, &ty, "a", 5, DELETED_BY, None, BY).expect("older delete"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), Some(six));
        assert!(delete_row(&tx, &ty, "a", 7, DELETED_BY, None, BY).expect("newer delete"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), None);
        tx.commit().expect("commit");
    }

    /// A delete leaves a tombstone with its source index, so the guard refuses a stale upsert
    /// after it and lets a newer one bring the row back. A delete of an id with no row leaves one
    /// too.
    #[test]
    fn a_tombstone_keeps_the_deletes_source_index() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");

        assert!(upsert_row(&tx, &ty, row("a", 5, "five")).expect("write"));
        assert!(delete_row(&tx, &ty, "a", 7, DELETED_BY, Some(99), BY).expect("delete"));
        let tombstone = read_stored_rows(&tx, &ty, None, 10).expect("stored")[0].clone();
        assert_eq!(tombstone.source_index, 7);
        assert_eq!(tombstone.deleted_by.as_deref(), Some(DELETED_BY));
        assert_eq!(tombstone.delete_after, Some(99));
        assert!(tombstone.body.is_empty());

        assert!(!upsert_row(&tx, &ty, row("a", 6, "stale")).expect("stale"));
        assert!(!upsert_row(&tx, &ty, row("a", 7, "equal")).expect("equal"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), None);
        assert_eq!(
            read_stored_rows(&tx, &ty, None, 10).expect("stored"),
            vec![tombstone]
        );

        // The revived row must not keep the tombstone's `delete_after`, or the TTL sweep would
        // evict a live row.
        let eight = ProjectionRow {
            headers: br#"[["x-color","blue"]]"#.to_vec(),
            ..row("a", 8, "eight")
        };
        assert!(upsert_row(&tx, &ty, eight.clone()).expect("newer"));
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), Some(eight));

        assert!(delete_row(&tx, &ty, "missing", 9, DELETED_BY, None, BY).expect("missing delete"));
        assert!(!upsert_row(&tx, &ty, row("missing", 3, "stale")).expect("stale"));
        assert_eq!(read_row(&tx, &ty, "missing").expect("read"), None);
        tx.commit().expect("commit");
    }

    /// With a tombstone TTL of `0`, a delete that outranks the stored row removes it, one that
    /// does not leaves the row whole, and a delete of an id with no row wins and stores nothing.
    #[test]
    fn a_type_without_tombstones_deletes_under_the_guard() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        let tombstone = |id: &str, source_index| {
            ProjectionRow::tombstone(id.to_string(), source_index, DELETED_BY, None, BY, false)
        };

        let five = row("a", 5, "five");
        assert!(write_row(&tx, &ty, five.clone(), Some(Duration::ZERO)).expect("write"));
        assert!(
            !write_row(&tx, &ty, tombstone("a", 5), Some(Duration::ZERO)).expect("equal delete")
        );
        assert!(
            !write_row(&tx, &ty, tombstone("a", 4), Some(Duration::ZERO)).expect("older delete")
        );
        assert_eq!(read_row(&tx, &ty, "a").expect("read"), Some(five));
        assert!(write_row(&tx, &ty, tombstone("a", 6), Some(Duration::ZERO)).expect("newer delete"));
        assert!(
            write_row(&tx, &ty, tombstone("missing", 1), Some(Duration::ZERO))
                .expect("missing delete")
        );
        assert_eq!(
            read_stored_rows(&tx, &ty, None, 10).expect("stored"),
            vec![]
        );
        tx.commit().expect("commit");
    }

    /// A bypassed delete's tombstone stores `es-consensus: bypass` in its headers, and is
    /// announced as a bypassed `Deleted`; any other tombstone's headers are an empty list.
    #[test]
    fn a_bypassed_tombstone_carries_the_consensus_header() {
        let decoded = |row: &ProjectionRow| -> Headers<'static> {
            serde_json::from_slice(&row.headers).expect("headers")
        };
        let bypassed = ProjectionRow::tombstone("a".to_string(), 3, DELETED_BY, None, BY, true);
        assert_eq!(
            decoded(&bypassed).get(bundle::ES_CONSENSUS),
            Some(bundle::ES_CONSENSUS_BYPASS)
        );
        let logged = ProjectionRow::tombstone("a".to_string(), 3, DELETED_BY, None, BY, false);
        assert_eq!(logged.headers, b"[]");

        let ty = ProjectionType::new("widgets").expect("name");
        assert_eq!(
            ProjectionWrite::stored(ty.clone(), bypassed, true),
            ProjectionWrite::Deleted {
                projection_type: ty.clone(),
                id: "a".to_string(),
                source_index: 3,
                deleted_by: DELETED_BY.to_string(),
                bypassed: true,
            }
        );
        let live = row("b", 1, "one");
        assert_eq!(
            ProjectionWrite::stored(ty.clone(), live.clone(), true),
            ProjectionWrite::Upserted {
                projection_type: ty,
                row: live,
            }
        );
    }

    /// Reads and counts leave tombstones out, and paging past them still returns full pages.
    #[test]
    fn reads_leave_tombstones_out() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        for id in ["a", "b", "c", "d", "e"] {
            put_row(&tx, &ty, row(id, 1, id)).expect("put");
        }
        for id in ["b", "c"] {
            assert!(delete_row(&tx, &ty, id, 2, DELETED_BY, None, BY).expect("delete"));
        }
        let ids = |rows: Vec<ProjectionRow>| rows.into_iter().map(|r| r.id).collect::<Vec<_>>();
        assert_eq!(ids(read_rows(&tx, &ty, None, 2).expect("page")), ["a", "d"]);
        assert_eq!(
            ids(read_rows(&tx, &ty, Some("b"), 2).expect("page")),
            ["d", "e"]
        );
        assert_eq!(ids(read_rows(&tx, &ty, Some("d"), 2).expect("page")), ["e"]);
        assert_eq!(count_rows(&tx, &ty).expect("count"), 3);
        assert_eq!(
            ids(read_stored_rows(&tx, &ty, Some("a"), 2).expect("page")),
            ["b", "c"]
        );
        assert_eq!(count_stored_rows(&tx, &ty).expect("count"), 5);
        tx.commit().expect("commit");
    }

    #[test]
    fn rows_page_in_id_order() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        for id in ["c", "a", "b"] {
            put_row(&tx, &ty, row(id, 1, id)).expect("put");
        }
        let ids = |rows: Vec<ProjectionRow>| rows.into_iter().map(|r| r.id).collect::<Vec<_>>();
        assert_eq!(ids(read_rows(&tx, &ty, None, 2).expect("page")), ["a", "b"]);
        assert_eq!(ids(read_rows(&tx, &ty, Some("b"), 2).expect("page")), ["c"]);
        assert_eq!(count_rows(&tx, &ty).expect("count"), 3);
        tx.commit().expect("commit");
    }

    /// A clamped source index would let later writes past the guard, so it is an error.
    #[test]
    fn a_source_index_above_i64_max_is_an_error() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        put_row(&tx, &ty, row("a", 5, "five")).expect("put");
        let too_big = i64::MAX as u64 + 1;
        assert!(put_row(&tx, &ty, row("a", too_big, "big")).is_err());
        assert!(upsert_row(&tx, &ty, row("a", too_big, "big")).is_err());
        assert_eq!(
            read_row(&tx, &ty, "a").expect("read").map(|r| r.body),
            Some(b"five".to_vec())
        );
        tx.commit().expect("commit");
    }

    /// A row whose headers a checkpoint could not carry is refused when it is written.
    #[test]
    fn upsert_refuses_headers_a_checkpoint_cannot_carry() {
        let db = store();
        let ty = ProjectionType::new("widgets").expect("name");
        let tx = db.blocking_begin().expect("begin");
        create_table(&tx, &ty).expect("create");
        let mut reserved = Headers::new();
        reserved.push("es-meta-log-index", "1");
        for headers in [
            b"not json".to_vec(),
            serde_json::to_vec(&reserved).expect("encode"),
        ] {
            let bad = ProjectionRow {
                headers,
                ..row("a", 1, "{}")
            };
            assert!(upsert_row(&tx, &ty, bad).is_err());
        }
        assert_eq!(count_rows(&tx, &ty).expect("count"), 0);
        tx.commit().expect("commit");
    }

    /// Only `apply()` writes the registry and `es.consumers`, so the guarded writers
    /// refuse their types.
    #[test]
    fn guarded_writes_refuse_the_registry_and_the_consumer_positions() {
        let db = store();
        let tx = db.blocking_begin().expect("begin");
        for reserved in [ProjectionType::registry(), ProjectionType::consumers()] {
            create_table(&tx, &reserved).expect("create");
            assert!(upsert_row(&tx, &reserved, row("orders", 1, "{}")).is_err());
            assert!(delete_row(&tx, &reserved, "orders", 1, DELETED_BY, None, BY).is_err());
            assert_eq!(count_rows(&tx, &reserved).expect("count"), 0);
        }
        tx.commit().expect("commit");
    }
}
