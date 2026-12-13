//! `RaftLogStorage`/`RaftLogReader`, backed by the `es_raft_log` and `es_raft_log_meta` tables of
//! the group db (`turso_db`). An entry is stored as two columns: its metadata, an
//! [`EntryDigest`] as JSON, and its payload, the bundle's raw bytes (NULL for an entry without a
//! `Normal` payload). The payload never passes through serde, on disk or on the wire; see
//! `docs/adr/0015-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`. Votes and other meta
//! values are small and stay whole JSON blobs.
//!
//! Durability: turso_core defaults `sync_mode` to `SyncMode::Full` (verified against the
//! `earlye-forks/turso` source), so a committed write (whether `save_vote`'s one statement, or
//! `append`'s many) is fsync'd before the call returns — no explicit flush call is needed here.
//!
//! Every write goes through the transaction guard, even a single statement, and every read holds
//! the same mutex — see `turso_db` for why.

use std::fmt::Debug;
use std::ops::Bound;
use std::ops::RangeBounds;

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

use bytes::Bytes;
use eaux_sql_builder::state::{NoRows, Rows};
use eaux_sql_builder::turso;
use eaux_sql_builder::{
    all_of, col, int_literal, val, Column, ColumnType, Detached, Direction, Expr, Ident,
};

use super::turso_db::Conn;
use super::turso_db::Handle;
use super::turso_db::SqlExt as _;
use super::turso_db::TursoStatement;
use super::unbox;
use super::HelperResult;
use crate::network::frame::EntryDigest;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// The tables this store writes, and nothing else does.
pub const TABLES: &[&str] = &[RAFT_LOG_TABLE, RAFT_LOG_META_TABLE];

const RAFT_LOG_TABLE: &str = "es_raft_log";
const RAFT_LOG_META_TABLE: &str = "es_raft_log_meta";
const ES_RAFT_LOG: Ident = Ident::from_static(RAFT_LOG_TABLE);
const ES_RAFT_LOG_META: Ident = Ident::from_static(RAFT_LOG_META_TABLE);
const LOG_INDEX: Ident = Ident::from_static("log_index");
const META_JSON: Ident = Ident::from_static("meta_json");
const PAYLOAD: Ident = Ident::from_static("payload");
const KEY: Ident = Ident::from_static("key");
const VALUE_JSON: Ident = Ident::from_static("value_json");

/// Fails to prepare on a log in the older layout, which stored each whole entry in one
/// `entry_json` column. See `turso_db::open`.
pub fn layout_probes() -> Vec<TursoStatement<Rows>> {
    vec![turso::select(Detached, [LOG_INDEX, META_JSON, PAYLOAD])
        .from(ES_RAFT_LOG)
        .limit(int_literal(0))
        .build()]
}

/// The statements that create the log's tables, in the order that `turso_db::open` runs them.
pub fn init_statements() -> Vec<TursoStatement<NoRows>> {
    vec![
        turso::create_table(Detached, ES_RAFT_LOG)
            .if_not_exists()
            .column(Column::new(LOG_INDEX, ColumnType::Integer).primary_key())
            .column(Column::new(META_JSON, ColumnType::Blob).not_null())
            .column(Column::new(PAYLOAD, ColumnType::Blob))
            .build(),
        turso::create_table(Detached, ES_RAFT_LOG_META)
            .if_not_exists()
            .column(Column::new(KEY, ColumnType::Text).primary_key())
            .column(Column::new(VALUE_JSON, ColumnType::Blob).not_null())
            .build(),
    ]
}

/// Meta-table keys as constants rather than bare string literals scattered across call sites —
/// a typo here is a compile error instead of `read_meta` silently returning `Ok(None)`.
const META_VOTE: &str = "vote";
const META_LAST_PURGED: &str = "last_purged";
/// Which member of the group this storage belongs to. The vote, every log id and the membership
/// name members by id; this row says which of them is this one.
const META_INSTANCE_ID: &str = "instance_id";

#[derive(Clone)]
pub struct LogStore {
    db: Handle,
}

impl LogStore {
    pub fn new(db: Handle) -> Self {
        Self { db }
    }
}

fn to_io<E: std::error::Error + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::new(ErrorSubject::Store, ErrorVerb::Write, &e),
    }
}

fn corrupt(context: &str, e: impl std::fmt::Display) -> turso_core::LimboError {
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
    conn: &Conn,
    lower: Option<i64>,
    upper: Option<i64>,
    direction: Direction,
    limit: Option<u64>,
) -> HelperResult<Vec<<TypeConfig as RaftTypeConfig>::Entry>> {
    let mut entries = Vec::new();
    conn.select([LOG_INDEX, META_JSON, PAYLOAD])
        .from(ES_RAFT_LOG)
        .where_opt(all_of(
            [
                lower.map(|lower| col(LOG_INDEX).ge(val(lower))),
                upper.map(|upper| col(LOG_INDEX).lt(val(upper))),
            ]
            .into_iter()
            .flatten(),
        ))
        .order_by([col(LOG_INDEX).order(direction)])
        .limit_opt(limit.map(|n| int_literal(i64::try_from(n).unwrap_or(i64::MAX))))
        .query(|row| {
            let index: i64 = row.get(0)?;
            let turso_core::Value::Blob(meta) = row.get::<&turso_core::Value>(1)? else {
                return Err(turso_core::LimboError::ConversionError(format!(
                    "log entry {index}: expected blob metadata"
                )));
            };
            let meta: EntryDigest = serde_json::from_slice(meta)
                .map_err(|e| corrupt(&format!("log entry {index} metadata"), e))?;
            let payload = match row.get::<&turso_core::Value>(2)? {
                turso_core::Value::Null => None,
                turso_core::Value::Blob(bytes) => Some(Bytes::copy_from_slice(bytes)),
                _ => {
                    return Err(turso_core::LimboError::ConversionError(format!(
                        "log entry {index}: expected blob or null payload"
                    )))
                }
            };
            entries.push(
                meta.join(payload)
                    .map_err(|e| corrupt(&format!("log entry {index}"), e))?,
            );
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
        let conn = self.db.read().await.map_err(to_io)?;
        query_entries(&conn, lower, upper, Direction::Asc, None).map_err(unbox)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let conn = self.db.read().await.map_err(to_io)?;

        let last_purged = read_meta::<LogId<NodeId>>(&conn, META_LAST_PURGED).map_err(unbox)?;

        let last = query_entries(&conn, None, None, Direction::Desc, Some(1)).map_err(unbox)?;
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
        let tx = self.db.begin().await.map_err(to_io)?;
        write_meta(&tx, META_VOTE, vote).map_err(unbox)?;
        tx.commit().map_err(to_io)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let conn = self.db.read().await.map_err(to_io)?;
        read_meta(&conn, META_VOTE).map_err(unbox)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry> + Send,
    {
        let tx = self.db.begin().await.map_err(to_io)?;
        append_entries(&tx, entries).map_err(unbox)?;
        tx.commit().map_err(to_io)?;
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let tx = self.db.begin().await.map_err(to_io)?;
        delete_entries(&tx, col(LOG_INDEX).ge(val(log_id.index as i64))).map_err(unbox)?;
        tx.commit().map_err(to_io)
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let tx = self.db.begin().await.map_err(to_io)?;
        write_meta(&tx, META_LAST_PURGED, &log_id).map_err(unbox)?;
        delete_entries(&tx, col(LOG_INDEX).le(val(log_id.index as i64))).map_err(unbox)?;
        tx.commit().map_err(to_io)
    }
}

pub(super) fn record_instance_id(conn: &Conn, id: NodeId) -> anyhow::Result<()> {
    Ok(write_meta(conn, META_INSTANCE_ID, &id).map_err(unbox)?)
}

/// The identity row alone: `None` when the row is missing. Callers decide whether a missing row
/// is an error; [`super::recorded_instance_id`] treats it as one.
pub(super) fn instance_id_row(conn: &Conn) -> anyhow::Result<Option<NodeId>> {
    Ok(read_meta(conn, META_INSTANCE_ID).map_err(unbox)?)
}

/// Appends every entry within a single transaction (`append` holds the guard) so a failure
/// partway through a multi-entry batch can be rolled back cleanly instead of leaving a partial
/// write the caller believes fully failed.
fn append_entries<I>(conn: &Conn, entries: I) -> HelperResult<()>
where
    I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry>,
{
    for entry in entries {
        let index = entry.get_log_id().index as i64;
        let (meta, payload) = EntryDigest::split(entry);
        let meta = serde_json::to_vec(&meta).map_err(to_io)?;
        conn.insert_into(ES_RAFT_LOG)
            .or_replace()
            .columns([LOG_INDEX, META_JSON, PAYLOAD])
            .values([
                val(index),
                val(meta),
                val(payload.map(|bytes| bytes.to_vec())),
            ])
            .execute()
            .map_err(to_io)?;
    }
    Ok(())
}

/// Runs a `DELETE` of the log rows that satisfy `condition`.
fn delete_entries(conn: &Conn, condition: Expr) -> HelperResult<()> {
    conn.delete()
        .from(ES_RAFT_LOG)
        .where_(condition)
        .execute()
        .map_err(to_io)?;
    Ok(())
}

fn write_meta<T: serde::Serialize>(conn: &Conn, key: &str, value: &T) -> HelperResult<()> {
    let json = serde_json::to_vec(value).map_err(to_io)?;
    conn.insert_into(ES_RAFT_LOG_META)
        .or_replace()
        .columns([KEY, VALUE_JSON])
        .values([val(key), val(json)])
        .execute()
        .map_err(to_io)?;
    Ok(())
}

fn read_meta<T: serde::de::DeserializeOwned>(conn: &Conn, key: &str) -> HelperResult<Option<T>> {
    let mut result = None;
    conn.select([VALUE_JSON])
        .from(ES_RAFT_LOG_META)
        .where_(col(KEY).eq(val(key)))
        .query(|row| {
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use openraft::CommittedLeaderId;
    use openraft::Entry;
    use openraft::EntryPayload;

    use super::*;
    use crate::storage;
    use crate::storage::turso_db::Sql;
    use crate::storage::Storage;

    fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(1, NodeId::nil()), index)
    }

    fn open(storage: &Storage) -> LogStore {
        let (log, _state_machine, _) =
            storage::open(storage, crate::types::GroupId::nil(), NodeId::nil()).expect("open");
        log
    }

    /// `save_vote` and `purge` each write in one transaction on the shared group db. A vote or a
    /// `last_purged` that did not survive a reopen would let a restarted member vote twice in a
    /// term, or report entries that it had already purged.
    #[tokio::test]
    async fn a_vote_and_a_purge_survive_a_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().expect("platform io"));
        let storage = Storage::new(io, dir.path().join("group.db").to_str().expect("utf8"));
        let vote = Vote::new(7, NodeId::nil());
        {
            let mut log = open(&storage);
            log.save_vote(&vote).await.expect("save vote");
            // `append` takes a `LogFlushed` that only openraft can build, so this test calls
            // `append_entries` directly, which is what `append` runs.
            let tx = log.db.begin().await.expect("begin");
            append_entries(
                &tx,
                (1..=3).map(|index| Entry {
                    log_id: log_id(index),
                    payload: EntryPayload::Blank,
                }),
            )
            .expect("append");
            tx.commit().expect("commit");
            log.purge(log_id(2)).await.expect("purge");
        }

        let mut log = open(&storage);
        assert_eq!(log.read_vote().await.expect("read vote"), Some(vote));
        let state = log.get_log_state().await.expect("log state");
        assert_eq!(state.last_purged_log_id, Some(log_id(2)));
        assert_eq!(state.last_log_id, Some(log_id(3)));
        let left: Vec<u64> = log
            .try_get_log_entries(..)
            .await
            .expect("entries")
            .iter()
            .map(|entry| entry.log_id.index)
            .collect();
        assert_eq!(left, vec![3], "the purge deleted entries 1 and 2");
    }

    /// Metadata and payload are stored in separate columns, so every payload kind must come back
    /// as it went in: a `Normal` payload byte for byte (including an empty one, which must not
    /// read back as a missing payload), and `Blank` and `Membership` with no payload at all.
    #[tokio::test]
    async fn every_payload_kind_round_trips_through_the_log() {
        let storage = crate::storage::turso_db::scratch_storage();
        let mut log = open(&storage);
        let member = NodeId::now_v7();
        let node = crate::types::Node::new(url::Url::parse("http://127.0.0.1:9001/raft").unwrap())
            .unwrap();
        let normal = |index, message: &[u8]| Entry::<TypeConfig> {
            log_id: log_id(index),
            payload: EntryPayload::Normal(crate::types::AppRequest {
                message: Bytes::copy_from_slice(message),
            }),
        };
        let written = vec![
            normal(1, b"\x00\xffbundle bytes"),
            Entry {
                log_id: log_id(2),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: log_id(3),
                payload: EntryPayload::Membership(openraft::Membership::new(
                    vec![std::collections::BTreeSet::from([member])],
                    std::collections::BTreeMap::from([(member, node)]),
                )),
            },
            normal(4, b""),
        ];
        let tx = log.db.begin().await.expect("begin");
        append_entries(&tx, written.clone()).expect("append");
        tx.commit().expect("commit");

        let read = log.try_get_log_entries(..).await.expect("entries");
        assert_eq!(format!("{read:?}"), format!("{written:?}"));
    }

    /// A log written before the payload got its own column has the same table names, so only the
    /// layout probe tells it apart. It must be refused when it is opened, with a message that
    /// says what to do, not on the first read with a missing-column error.
    #[test]
    fn a_log_in_the_old_layout_is_refused_when_it_is_opened() {
        let dir = tempfile::tempdir().expect("tempdir");
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().expect("platform io"));
        let storage = Storage::new(io, dir.path().join("group.db").to_str().expect("utf8"));
        let tables: Vec<&str> = TABLES
            .iter()
            .chain(crate::storage::state_machine::TABLES)
            .copied()
            .collect();
        // The older layout of `es_raft_log`: the whole entry in one `entry_json` column.
        let old_log_table = turso::create_table(Detached, ES_RAFT_LOG)
            .if_not_exists()
            .column(Column::new(LOG_INDEX, ColumnType::Integer).primary_key())
            .column(Column::new(Ident::from_static("entry_json"), ColumnType::Blob).not_null())
            .build();
        let current_log_table = init_statements().remove(0);
        let mut replaced = 0;
        let old_init: Vec<_> = init_statements()
            .into_iter()
            .chain(crate::storage::state_machine::init_statements())
            .map(|statement| {
                if statement.sql() == current_log_table.sql() {
                    replaced += 1;
                    old_log_table.clone()
                } else {
                    statement
                }
            })
            .collect();
        assert_eq!(replaced, 1, "the log table's statement was replaced once");
        crate::storage::turso_db::open(&storage, &tables, &old_init, &[], |_, _| Ok(()))
            .expect("old layout");

        let err = storage::open(
            &storage,
            crate::types::GroupId::nil(),
            crate::types::NodeId::now_v7(),
        )
        .err()
        .expect("the old layout must be refused");

        assert!(err.to_string().contains("older layout"), "{err:#}");
    }

    /// A row whose payload disagrees with its metadata is reported as corrupt, naming the entry,
    /// rather than read back as some other entry.
    #[tokio::test]
    async fn a_row_whose_payload_disagrees_with_its_metadata_is_an_error() {
        use crate::network::frame::PayloadDigest;

        let meta = |payload| {
            let json = serde_json::to_string(&EntryDigest {
                log_id: log_id(1),
                payload,
            })
            .expect("json");
            format!("'{}'", json.replace('\'', "''"))
        };
        let rows = [
            // A normal entry with no payload.
            (meta(PayloadDigest::Normal { len: 3 }), "NULL"),
            // A normal entry whose payload is not the length that its metadata gives.
            (meta(PayloadDigest::Normal { len: 3 }), "X'0102'"),
            // A blank entry that has a payload.
            (meta(PayloadDigest::Blank), "X'01'"),
        ];
        for (meta, payload) in rows {
            let storage = crate::storage::turso_db::scratch_storage();
            let mut log = open(&storage);
            let tx = log.db.begin().await.expect("begin");
            // Raw SQL, because the builder has no `CAST` and this row needs its metadata cast
            // from a text literal. Its metadata and payload also disagree, which the builder's
            // writers cannot produce.
            tx.execute(
                Sql::new(format!(
                    "INSERT INTO es_raft_log (log_index, meta_json, payload) \
                     VALUES (1, CAST({meta} AS BLOB), {payload})"
                ))
                .expect("sql"),
            )
            .expect("insert");
            tx.commit().expect("commit");

            let err = log
                .try_get_log_entries(..)
                .await
                .expect_err("an inconsistent row must not read back");
            // The metadata itself is well formed, so only the disagreement can fail the read.
            let err = err.to_string();
            assert!(
                err.contains("corrupt log entry 1:"),
                "{meta} {payload}: {err}"
            );
        }
    }

    /// `truncate` and `purge` delete through the same `delete_entries`, and only the comparison in
    /// their SQL decides which side of the given index goes. `truncate` must delete the given
    /// entry and every later one, and keep the earlier ones.
    #[tokio::test]
    async fn truncate_deletes_the_given_entry_and_every_later_one() {
        let storage = crate::storage::turso_db::scratch_storage();
        let mut log = open(&storage);
        let tx = log.db.begin().await.expect("begin");
        append_entries(
            &tx,
            (1..=3).map(|index| Entry {
                log_id: log_id(index),
                payload: EntryPayload::Blank,
            }),
        )
        .expect("append");
        tx.commit().expect("commit");

        log.truncate(log_id(2)).await.expect("truncate");

        let left: Vec<u64> = log
            .try_get_log_entries(..)
            .await
            .expect("entries")
            .iter()
            .map(|entry| entry.log_id.index)
            .collect();
        assert_eq!(left, vec![1], "the truncate deleted entries 2 and 3");
        let state = log.get_log_state().await.expect("log state");
        assert_eq!(state.last_log_id, Some(log_id(1)));
    }
}
