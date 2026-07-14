//! `RaftLogStorage`/`RaftLogReader`, backed by a turso_core-opened file at
//! `{storage_root}/raft_log.db`. Whole entries/votes are stored as JSON blobs (matching the
//! issue's JSON wire-format decision) rather than decomposed into columns — simplest schema
//! that still gives indexed range queries on `log_index`.
//!
//! Durability: turso_core defaults `sync_mode` to `SyncMode::Full` (verified against the
//! `earlye-forks/turso` source), so a committed write (whether `save_vote`'s single
//! autocommitted statement, or `append`'s explicit BEGIN/COMMIT transaction) is fsync'd before
//! the call returns — no explicit flush call is needed here.

use std::fmt::Debug;
use std::ops::Bound;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

use openraft::storage::LogFlushed;
use openraft::storage::RaftLogReader;
use openraft::storage::RaftLogStorage;
use openraft::ErrorSubject;
use openraft::ErrorVerb;
use openraft::LogId;
use openraft::LogState;
use openraft::RaftLogId;
use openraft::RaftTypeConfig;
use openraft::StorageError;
use openraft::StorageIOError;
use openraft::Vote;
use tokio::sync::Mutex;

use super::turso_db;
use crate::types::NodeId;
use crate::types::TypeConfig;

const INIT_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS log (log_index INTEGER PRIMARY KEY, entry_json BLOB NOT NULL); \
    CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value_json BLOB NOT NULL);\
";

/// Meta-table keys as constants rather than bare string literals scattered across call sites —
/// a typo here is a compile error instead of `read_meta` silently returning `Ok(None)`.
const META_VOTE: &str = "vote";
const META_LAST_PURGED: &str = "last_purged";

#[derive(Clone)]
pub struct LogStore {
    conn: Arc<Mutex<Arc<turso_core::Connection>>>,
}

impl LogStore {
    pub fn open(storage_root: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(storage_root)?;
        let conn = turso_db::open(&storage_root.join("raft_log.db"), INIT_SQL)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }
}

fn to_io<E: std::error::Error + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::new(ErrorSubject::Store, ErrorVerb::Write, &e),
    }
}

fn corrupt(context: &str, e: serde_json::Error) -> turso_core::LimboError {
    turso_core::LimboError::ConversionError(format!("corrupt {context}: {e}"))
}

/// Normalizes an arbitrary `RangeBounds<u64>` into `(lower_inclusive, upper_exclusive)`, so the
/// range can be pushed into a SQL `WHERE` clause instead of scanning and deserializing the
/// entire log table on every read.
fn normalize_range<RB: RangeBounds<u64>>(range: &RB) -> (Option<i64>, Option<i64>) {
    let lower = match range.start_bound() {
        Bound::Included(&x) => Some(x as i64),
        Bound::Excluded(&x) => Some(x as i64 + 1),
        Bound::Unbounded => None,
    };
    let upper = match range.end_bound() {
        Bound::Included(&x) => Some(x as i64 + 1),
        Bound::Excluded(&x) => Some(x as i64),
        Bound::Unbounded => None,
    };
    (lower, upper)
}

fn query_entries(
    conn: &Arc<turso_core::Connection>,
    lower: Option<i64>,
    upper: Option<i64>,
    order: &str,
    limit: Option<u64>,
) -> Result<Vec<<TypeConfig as RaftTypeConfig>::Entry>, StorageError<NodeId>> {
    let mut sql = "SELECT entry_json FROM log".to_string();
    let mut clauses = Vec::new();
    if lower.is_some() {
        clauses.push("log_index >= ?");
    }
    if upper.is_some() {
        clauses.push("log_index < ?");
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY log_index ");
    sql.push_str(order);
    if let Some(n) = limit {
        sql.push_str(&format!(" LIMIT {n}"));
    }

    let mut stmt = conn.prepare(&sql).map_err(to_io)?;
    let mut idx = 1usize;
    if let Some(l) = lower {
        stmt.bind_at(idx.try_into().unwrap(), turso_core::Value::from_i64(l))
            .map_err(to_io)?;
        idx += 1;
    }
    if let Some(u) = upper {
        stmt.bind_at(idx.try_into().unwrap(), turso_core::Value::from_i64(u))
            .map_err(to_io)?;
    }

    let mut entries = Vec::new();
    stmt.run_with_row_callback(|row| {
        let value: &turso_core::Value = row.get(0)?;
        let turso_core::Value::Blob(bytes) = value else {
            return Err(turso_core::LimboError::ConversionError(
                "expected blob".into(),
            ));
        };
        let entry: <TypeConfig as RaftTypeConfig>::Entry =
            serde_json::from_slice(bytes).map_err(|e| corrupt("log entry", e))?;
        entries.push(entry);
        Ok(())
    })
    .map_err(to_io)?;
    Ok(entries)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<<TypeConfig as RaftTypeConfig>::Entry>, StorageError<NodeId>> {
        let (lower, upper) = normalize_range(&range);
        let conn = self.conn.lock().await;
        query_entries(&conn, lower, upper, "ASC", None)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let conn = self.conn.lock().await;

        let last_purged = read_meta::<LogId<NodeId>>(&conn, META_LAST_PURGED)?;

        let last = query_entries(&conn, None, None, "DESC", Some(1))?;
        let last_log_id = match last.first() {
            Some(entry) => Some(*entry.get_log_id()),
            None => last_purged,
        };

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        write_meta(&conn, META_VOTE, vote)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        read_meta(&conn, META_VOTE)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry> + Send,
    {
        let conn = self.conn.lock().await;
        conn.execute("BEGIN").map_err(to_io)?;

        match append_entries(&conn, entries) {
            Ok(()) => {
                conn.execute("COMMIT").map_err(to_io)?;
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                // The original error `e` is what we return regardless of whether ROLLBACK
                // itself succeeds — but a rollback failure is still worth logging loudly: it's
                // exactly the case where this connection may be left in an open transaction,
                // and every subsequent BEGIN on it will fail in a way that looks unrelated to
                // this original error without this log line to connect the two.
                if let Err(rollback_err) = conn.execute("ROLLBACK") {
                    tracing::error!(
                        original_error = %e,
                        %rollback_err,
                        "rollback failed after append error — connection may be left in an inconsistent transaction state"
                    );
                }
                Err(e)
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare("DELETE FROM log WHERE log_index >= ?")
            .map_err(to_io)?;
        stmt.bind_at(
            1.try_into().unwrap(),
            turso_core::Value::from_i64(log_id.index as i64),
        )
        .map_err(to_io)?;
        stmt.run_ignore_rows().map_err(to_io)
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        write_meta(&conn, META_LAST_PURGED, &log_id)?;
        let mut stmt = conn
            .prepare("DELETE FROM log WHERE log_index <= ?")
            .map_err(to_io)?;
        stmt.bind_at(
            1.try_into().unwrap(),
            turso_core::Value::from_i64(log_id.index as i64),
        )
        .map_err(to_io)?;
        stmt.run_ignore_rows().map_err(to_io)
    }
}

/// Appends every entry within a single transaction (`append`'s caller wraps this in
/// BEGIN/COMMIT) so a failure partway through a multi-entry batch can be rolled back cleanly
/// instead of leaving a partial write the caller believes fully failed.
fn append_entries<I>(
    conn: &Arc<turso_core::Connection>,
    entries: I,
) -> Result<(), StorageError<NodeId>>
where
    I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry>,
{
    for entry in entries {
        let index = entry.get_log_id().index as i64;
        let json = serde_json::to_vec(&entry).map_err(to_io)?;
        let mut stmt = conn
            .prepare("INSERT OR REPLACE INTO log (log_index, entry_json) VALUES (?, ?)")
            .map_err(to_io)?;
        stmt.bind_at(1.try_into().unwrap(), turso_core::Value::from_i64(index))
            .map_err(to_io)?;
        stmt.bind_at(2.try_into().unwrap(), turso_core::Value::Blob(json))
            .map_err(to_io)?;
        stmt.run_ignore_rows().map_err(to_io)?;
    }
    Ok(())
}

fn write_meta<T: serde::Serialize>(
    conn: &Arc<turso_core::Connection>,
    key: &str,
    value: &T,
) -> Result<(), StorageError<NodeId>> {
    let json = serde_json::to_vec(value).map_err(to_io)?;
    let mut stmt = conn
        .prepare("INSERT OR REPLACE INTO meta (key, value_json) VALUES (?, ?)")
        .map_err(to_io)?;
    stmt.bind_at(
        1.try_into().unwrap(),
        turso_core::Value::build_text(key.to_string()),
    )
    .map_err(to_io)?;
    stmt.bind_at(2.try_into().unwrap(), turso_core::Value::Blob(json))
        .map_err(to_io)?;
    stmt.run_ignore_rows().map_err(to_io)
}

fn read_meta<T: serde::de::DeserializeOwned>(
    conn: &Arc<turso_core::Connection>,
    key: &str,
) -> Result<Option<T>, StorageError<NodeId>> {
    let mut result = None;
    let mut stmt = conn
        .prepare("SELECT value_json FROM meta WHERE key = ?")
        .map_err(to_io)?;
    stmt.bind_at(
        1.try_into().unwrap(),
        turso_core::Value::build_text(key.to_string()),
    )
    .map_err(to_io)?;
    stmt.run_with_row_callback(|row| {
        let value: &turso_core::Value = row.get(0)?;
        let turso_core::Value::Blob(bytes) = value else {
            return Err(turso_core::LimboError::ConversionError(
                "expected blob".into(),
            ));
        };
        result = Some(serde_json::from_slice(bytes).map_err(|e| corrupt("meta value", e))?);
        Ok(())
    })
    .map_err(to_io)?;
    Ok(result)
}
