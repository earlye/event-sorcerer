//! `RaftStateMachine`/`RaftSnapshotBuilder`, backed by a turso_core-opened file at
//! `{storage_root}/state_machine.db`. This milestone's state machine is trivial (opaque
//! payloads, no event schema/TTL/causal-tracing) — it just records each applied entry's
//! payload keyed by log index, which is exactly what the integration test polls to confirm
//! convergence across all 3 nodes.

use std::path::Path;
use std::sync::Arc;

use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft::storage::Snapshot;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::RaftLogId;
use openraft::RaftTypeConfig;
use openraft::SnapshotMeta;
use openraft::StorageError;
use openraft::StorageIOError;
use openraft::StoredMembership;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Mutex;

use crate::bundle;
use crate::storage::turso_db;
use crate::types::AppResponse;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::Outcome;
use crate::types::PartOutcome;
use crate::types::TypeConfig;

const INIT_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS applied (log_index INTEGER PRIMARY KEY, payload BLOB NOT NULL); \
    CREATE TABLE IF NOT EXISTS sm_meta (key TEXT PRIMARY KEY, value_json BLOB NOT NULL);\
";

/// Meta-table keys as constants rather than bare string literals scattered across call sites —
/// a typo here is a compile error instead of `read_sm_meta` silently returning `Ok(None)`.
const META_LAST_APPLIED_LOG: &str = "last_applied_log";
const META_LAST_MEMBERSHIP: &str = "last_membership";
const META_CURRENT_SNAPSHOT: &str = "current_snapshot";

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
struct StoredSnapshot {
    meta: Option<SnapshotMeta<NodeId, Node>>,
    /// JSON-encoded `Vec<(u64, Vec<u8>)>` of the full `applied` table at snapshot time.
    data: Vec<u8>,
}

/// Same ownership shape as `LogStore` (`Arc<Mutex<Arc<Connection>>>`, `Clone`, traits
/// implemented directly on the type) rather than requiring callers to wrap this in an external
/// `Arc` — the two stores are meant to be parallel abstractions over a turso_core connection,
/// so they now share one calling convention instead of two.
#[derive(Clone)]
pub struct StateMachineStore {
    conn: Arc<Mutex<Arc<turso_core::Connection>>>,
}

impl StateMachineStore {
    pub fn open(storage_root: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(storage_root)?;
        let conn = turso_db::open(&storage_root.join("state_machine.db"), INIT_SQL)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// All currently-applied `(log_index, payload)` pairs, in order — what the client harness
    /// polls to confirm convergence.
    pub async fn read_applied(&self) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
        let conn = self.conn.lock().await;
        read_applied_rows(&conn).map_err(anyhow::Error::from)
    }
}

fn to_io<E: std::error::Error + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::write_state_machine(&e),
    }
}

fn corrupt(context: &str, e: serde_json::Error) -> turso_core::LimboError {
    turso_core::LimboError::ConversionError(format!("corrupt {context}: {e}"))
}

fn read_applied_rows(
    conn: &Arc<turso_core::Connection>,
) -> Result<Vec<(u64, Vec<u8>)>, turso_core::LimboError> {
    let mut out = Vec::new();
    let mut stmt = conn.prepare("SELECT log_index, payload FROM applied ORDER BY log_index")?;
    stmt.run_with_row_callback(|row| {
        let index: i64 = row.get(0)?;
        let value: &turso_core::Value = row.get(1)?;
        let turso_core::Value::Blob(bytes) = value else {
            return Err(turso_core::LimboError::ConversionError(
                "expected blob".into(),
            ));
        };
        out.push((index as u64, bytes.clone()));
        Ok(())
    })?;
    Ok(out)
}

fn write_sm_meta<T: Serialize>(
    conn: &Arc<turso_core::Connection>,
    key: &str,
    value: &T,
) -> Result<(), StorageError<NodeId>> {
    let json = serde_json::to_vec(value).map_err(to_io)?;
    let mut stmt = conn
        .prepare("INSERT OR REPLACE INTO sm_meta (key, value_json) VALUES (?, ?)")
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

fn read_sm_meta<T: serde::de::DeserializeOwned>(
    conn: &Arc<turso_core::Connection>,
    key: &str,
) -> Result<Option<T>, StorageError<NodeId>> {
    let mut result = None;
    let mut stmt = conn
        .prepare("SELECT value_json FROM sm_meta WHERE key = ?")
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
        result = Some(serde_json::from_slice(bytes).map_err(|e| corrupt("sm_meta value", e))?);
        Ok(())
    })
    .map_err(to_io)?;
    Ok(result)
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let conn = self.conn.lock().await;

        let last_applied_log = read_sm_meta::<LogId<NodeId>>(&conn, META_LAST_APPLIED_LOG)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&conn, META_LAST_MEMBERSHIP)?
                .unwrap_or_default();

        let applied = read_applied_rows(&conn).map_err(to_io)?;
        let data = serde_json::to_vec(&applied).map_err(to_io)?;

        let snapshot_id = match &last_applied_log {
            Some(id) => format!("{}-{}", id.leader_id, id.index),
            None => "--0".to_string(),
        };
        let meta = SnapshotMeta {
            last_log_id: last_applied_log,
            last_membership,
            snapshot_id,
        };

        write_sm_meta(
            &conn,
            META_CURRENT_SNAPSHOT,
            &StoredSnapshot {
                meta: Some(meta.clone()),
                data: data.clone(),
            },
        )?;

        Ok(Snapshot {
            meta,
            snapshot: Box::new(std::io::Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        let last_applied_log = read_sm_meta::<LogId<NodeId>>(&conn, META_LAST_APPLIED_LOG)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&conn, META_LAST_MEMBERSHIP)?
                .unwrap_or_default();
        Ok((last_applied_log, last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<AppResponse>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry> + Send,
    {
        let conn = self.conn.lock().await;
        conn.execute("BEGIN").map_err(to_io)?;

        match apply_entries(&conn, entries) {
            Ok(responses) => {
                conn.execute("COMMIT").map_err(to_io)?;
                Ok(responses)
            }
            Err(e) => {
                if let Err(rollback_err) = conn.execute("ROLLBACK") {
                    tracing::error!(
                        original_error = %e,
                        %rollback_err,
                        "rollback failed after apply error — connection may be left in an inconsistent transaction state"
                    );
                }
                Err(e)
            }
        }
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<<TypeConfig as RaftTypeConfig>::SnapshotData>, StorageError<NodeId>> {
        Ok(Box::new(std::io::Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Node>,
        snapshot: Box<<TypeConfig as RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let applied: Vec<(u64, Vec<u8>)> = serde_json::from_slice(&data).map_err(to_io)?;

        let conn = self.conn.lock().await;
        conn.execute("BEGIN").map_err(to_io)?;

        let result: Result<(), StorageError<NodeId>> = (|| {
            conn.execute("DELETE FROM applied").map_err(to_io)?;
            for (index, payload) in &applied {
                let mut stmt = conn
                    .prepare("INSERT OR REPLACE INTO applied (log_index, payload) VALUES (?, ?)")
                    .map_err(to_io)?;
                stmt.bind_at(
                    1.try_into().unwrap(),
                    turso_core::Value::from_i64(*index as i64),
                )
                .map_err(to_io)?;
                stmt.bind_at(
                    2.try_into().unwrap(),
                    turso_core::Value::Blob(payload.clone()),
                )
                .map_err(to_io)?;
                stmt.run_ignore_rows().map_err(to_io)?;
            }

            if let Some(log_id) = &meta.last_log_id {
                write_sm_meta(&conn, META_LAST_APPLIED_LOG, log_id)?;
            }
            write_sm_meta(&conn, META_LAST_MEMBERSHIP, &meta.last_membership)?;
            write_sm_meta(
                &conn,
                META_CURRENT_SNAPSHOT,
                &StoredSnapshot {
                    meta: Some(meta.clone()),
                    data,
                },
            )?;
            Ok(())
        })();

        match result {
            Ok(()) => {
                conn.execute("COMMIT").map_err(to_io)?;
                Ok(())
            }
            Err(e) => {
                if let Err(rollback_err) = conn.execute("ROLLBACK") {
                    tracing::error!(
                        original_error = %e,
                        %rollback_err,
                        "rollback failed after install_snapshot error — connection may be left in an inconsistent transaction state"
                    );
                }
                Err(e)
            }
        }
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let conn = self.conn.lock().await;
        let stored = read_sm_meta::<StoredSnapshot>(&conn, META_CURRENT_SNAPSHOT)?;
        Ok(stored.and_then(|s| {
            s.meta.map(|meta| Snapshot {
                meta,
                snapshot: Box::new(std::io::Cursor::new(s.data)),
            })
        }))
    }
}

/// Applies every entry — `apply`'s caller wraps this whole call in a single BEGIN/COMMIT
/// transaction, which is what actually guarantees crash safety here: a crash before COMMIT
/// rolls back the whole batch, and everything is durable once COMMIT returns. Payload is still
/// written before `last_applied_log` is recorded for the same entry, purely for read-order
/// clarity within the (already-atomic) transaction — not because the ordering itself is
/// load-bearing for correctness.
fn apply_entries<I>(
    conn: &Arc<turso_core::Connection>,
    entries: I,
) -> Result<Vec<AppResponse>, StorageError<NodeId>>
where
    I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry>,
{
    let mut responses = Vec::new();

    for entry in entries {
        let log_id = *entry.get_log_id();
        let mut outcomes: Vec<PartOutcome> = Vec::new();

        match entry.payload {
            EntryPayload::Blank => {}
            EntryPayload::Normal(req) => {
                // Gate 2 — demuxing the bundle's parts into the global event store, with dedup,
                // topic and authz verdicts — is not implemented yet: it needs that store's
                // schema, which `global-per-group-event-store` still has open questions on. Until
                // then the entry is recorded whole, exactly as replicated, and every part is
                // reported applied. The bytes are the bundle, so nothing is lost by waiting.
                let parts = bundle::count_parts(&req.message)
                    // Counted rather than decoded: materializing the bundle here would copy
                    // every payload twice for a number a delimiter walk already gives, on every
                    // member, inside the transaction, and again on every replay.
                    //
                    // Unreachable via `submit`, which decodes at Gate 1 before proposing. Falls
                    // back to a single part rather than failing, because `apply()` must be
                    // total: an entry that errors here would be re-applied and re-fail on every
                    // replica forever, the one outcome the two-gate split exists to prevent.
                    .unwrap_or(1);

                let mut stmt = conn
                    .prepare("INSERT OR REPLACE INTO applied (log_index, payload) VALUES (?, ?)")
                    .map_err(to_io)?;
                stmt.bind_at(
                    1.try_into().unwrap(),
                    turso_core::Value::from_i64(log_id.index as i64),
                )
                .map_err(to_io)?;
                stmt.bind_at(2.try_into().unwrap(), turso_core::Value::Blob(req.message))
                    .map_err(to_io)?;
                stmt.run_ignore_rows().map_err(to_io)?;

                outcomes = (0..parts)
                    .map(|part| PartOutcome {
                        part: part as u32,
                        outcome: Outcome::Applied,
                    })
                    .collect();
            }
            EntryPayload::Membership(membership) => {
                let stored = StoredMembership::new(Some(log_id), membership);
                write_sm_meta(conn, META_LAST_MEMBERSHIP, &stored)?;
            }
        }

        // Written last, after the payload/membership write above, so a crash mid-entry never
        // leaves `last_applied_log` pointing past data that was never durably written.
        write_sm_meta(conn, META_LAST_APPLIED_LOG, &log_id)?;
        responses.push(AppResponse {
            index: log_id.index,
            parts: outcomes,
        });
    }
    Ok(responses)
}
