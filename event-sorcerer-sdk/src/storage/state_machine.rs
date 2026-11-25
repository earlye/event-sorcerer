//! `RaftStateMachine`/`RaftSnapshotBuilder`, backed by a turso_core-opened file at
//! `{storage_root}/state_machine.db`.
//!
//! The state machine's state *is* the event store (`event_store`): `apply()` demuxes each
//! entry's bundle into it through Gate 2 (`demux`), and nothing retains the raw multipart
//! message past that point — the RAFT log already holds the stamped bundle, under
//! compaction's lifetime rather than the store's.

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

use crate::storage::demux;
use crate::storage::event_store;
use crate::storage::event_store::Probe;
use crate::storage::event_store::StoredEvent;
use crate::storage::turso_db;
use crate::types::AppResponse;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::PartOutcome;
use crate::types::TypeConfig;

const SM_META_SQL: &str = "\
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
    /// JSON-encoded `Vec<StoredEvent>` — the whole event store at snapshot time.
    ///
    /// The event store, not the entries it was demuxed from. A checkpoint carrying raw bundles
    /// would make an installing member re-run `apply()` over all of them, which is precisely
    /// the work a checkpoint exists to avoid.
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
        let init_sql = format!("{SM_META_SQL}{}", event_store::INIT_SQL);
        let conn = turso_db::open(&storage_root.join("state_machine.db"), &init_sql)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Every stored event, in position order — what the client harness polls to confirm
    /// convergence, and the state a checkpoint carries.
    pub async fn read_events(&self) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.conn.lock().await;
        event_store::read_all(&conn).map_err(anyhow::Error::from)
    }

    /// Is there any row in `table` that a chunk with this cutoff would remove?
    ///
    /// The `ttl-manager` loop's probe. A read from outside `apply()`, and advisory: it decides
    /// only whether to propose a chunk, never what a chunk removes.
    pub async fn probe(&self, table: &str, cutoff: i64) -> anyhow::Result<Probe> {
        let conn = self.conn.lock().await;
        event_store::probe(&conn, table, cutoff).map_err(anyhow::Error::from)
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

        let events = event_store::read_all(&conn).map_err(to_io)?;
        let data = serde_json::to_vec(&events).map_err(to_io)?;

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
        let events: Vec<StoredEvent> = serde_json::from_slice(&data).map_err(to_io)?;

        let conn = self.conn.lock().await;
        conn.execute("BEGIN").map_err(to_io)?;

        let result: Result<(), StorageError<NodeId>> = (|| {
            event_store::replace_all(&conn, events).map_err(to_io)?;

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
                // Gate 2. The bundle's parts are demuxed into the event store here and the raw
                // message is not retained: the RAFT log already holds the stamped bundle — every
                // event the client sent — and a second copy here would put those bytes
                // under `delete_after`'s reach as well as compaction's.
                //
                // The only errors that escape are member-local storage faults. Everything
                // derived from the entry's own bytes becomes a per-part rejection instead,
                // because an `apply()` that errors would re-fail on every member forever — the
                // one outcome the two-gate split exists to prevent.
                outcomes = demux::apply_bundle(conn, log_id.index, &req.message).map_err(to_io)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle;
    use crate::bundle::{Bundle, Headers, Part};
    use crate::types::AppRequest;
    use crate::types::Outcome;
    use openraft::CommittedLeaderId;
    use openraft::Entry;

    fn leader_stamped(parts: Vec<Part>) -> Vec<u8> {
        let mut bundle = Bundle::new(Headers::new(), parts);
        bundle.headers.set(bundle::ES_INGESTED_AT, "1000000");
        bundle::encode(&bundle)
    }

    fn event(n: u8, body: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        headers.push(bundle::ES_TOPIC, "snapshot-test");
        Part::new(headers, body.as_bytes().to_vec())
    }

    fn entry(index: u64, message: Vec<u8>) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, NodeId::nil()), index),
            payload: EntryPayload::Normal(AppRequest { message }),
        }
    }

    /// A checkpoint must carry the **event store**, not the entries it was demuxed from.
    ///
    /// Nothing else reaches this code: openraft only builds a snapshot once its threshold of log
    /// entries has accumulated, which no cluster test comes near, so a broken `StoredEvent`
    /// round-trip or a broken `replace_all` would leave every other test green and surface only
    /// when a real member installed a checkpoint. The property is worth stating directly rather
    /// than waiting for that.
    #[tokio::test]
    async fn a_checkpoint_round_trips_the_event_store() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = StateMachineStore::open(source_dir.path()).expect("open source");

        // A two-part bundle and a one-part bundle: three events across two log indexes, so the
        // round-trip has to preserve `part` as well as `log_index`.
        let responses = source
            .apply([
                entry(
                    1,
                    leader_stamped(vec![event(1, "first"), event(2, "second")]),
                ),
                entry(2, leader_stamped(vec![event(3, "third")])),
            ])
            .await
            .expect("apply");
        assert_eq!(
            responses
                .iter()
                .flat_map(|r| r.parts.iter().map(|p| p.outcome.clone()))
                .collect::<Vec<_>>(),
            vec![Outcome::Applied, Outcome::Applied, Outcome::Applied],
        );
        let expected = source.read_events().await.expect("read source");
        assert_eq!(expected.len(), 3);

        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();

        // The checkpoint is the store, not the bundles. A member installing raw bundles would
        // have to re-run `apply()` over all of them at install time — the work a checkpoint
        // exists to avoid — so this is the property, not an implementation detail.
        let carried: Vec<StoredEvent> =
            serde_json::from_slice(&bytes).expect("a checkpoint deserializes as the event store");
        assert_eq!(carried, expected);

        let target_dir = tempfile::tempdir().expect("tempdir");
        let mut target = StateMachineStore::open(target_dir.path()).expect("open target");
        target
            .install_snapshot(&snapshot.meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .expect("install snapshot");

        assert_eq!(target.read_events().await.expect("read target"), expected);
        let (last_applied, _) = target.applied_state().await.expect("applied state");
        assert_eq!(
            last_applied.map(|id| id.index),
            Some(2),
            "an installed checkpoint must carry its own last-applied position, or the member \
             replays entries the snapshot already contains"
        );
    }

    /// Installing a checkpoint replaces the store rather than merging into it.
    ///
    /// A member that installs a snapshot is being told "this is the state at that index",
    /// including which rows are *gone* — a TTL chunk that ran before the checkpoint was taken
    /// removed rows, and merging would resurrect them.
    #[tokio::test]
    async fn installing_a_checkpoint_replaces_what_was_there() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = StateMachineStore::open(source_dir.path()).expect("open source");
        source
            .apply([entry(
                1,
                leader_stamped(vec![event(1, "from the checkpoint")]),
            )])
            .await
            .expect("apply source");
        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();

        let target_dir = tempfile::tempdir().expect("tempdir");
        let mut target = StateMachineStore::open(target_dir.path()).expect("open target");
        target
            .apply([entry(1, leader_stamped(vec![event(9, "stale local row")]))])
            .await
            .expect("apply target");

        target
            .install_snapshot(&snapshot.meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .expect("install snapshot");

        let rows = target.read_events().await.expect("read target");
        assert_eq!(rows.len(), 1, "the pre-existing row must not survive");
        assert_eq!(rows[0].body, b"from the checkpoint");
    }

    fn linking(n: u8, body: &str, key: &str, target: u8) -> Part<'static> {
        let mut part = event(n, body);
        let target = uuid::Uuid::from_bytes([target; 16]).to_string();
        part.headers
            .push(bundle::ES_LINKS, format!(r#"{{"{key}":"{target}"}}"#));
        part
    }

    async fn edges(store: &StateMachineStore) -> Vec<(String, String, String)> {
        let conn = store.conn.lock().await;
        let mut out = Vec::new();
        let mut stmt = conn
            .prepare(
                "SELECT link_key, target_id, source_id FROM link_edges \
                 ORDER BY target_id, link_key, source_id",
            )
            .expect("query edges");
        stmt.run_with_row_callback(|row| {
            out.push((
                row.get::<String>(0)?,
                row.get::<String>(1)?,
                row.get::<String>(2)?,
            ));
            Ok(())
        })
        .expect("step edges");
        out
    }

    /// A checkpoint carries no edges, so installing one must rebuild `link_edges` to exactly what
    /// `apply()` produced — including leaving out a link whose target arrived later.
    #[tokio::test]
    async fn installing_a_checkpoint_rebuilds_the_same_link_edges() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = StateMachineStore::open(source_dir.path()).expect("open source");
        source
            .apply([
                // Event 1 links to event 3 before event 3 exists: skipped at apply time.
                entry(1, leader_stamped(vec![linking(1, "early", "next", 3)])),
                entry(
                    2,
                    leader_stamped(vec![event(2, "target"), linking(3, "late", "physical", 2)]),
                ),
                entry(3, leader_stamped(vec![linking(4, "later", "actor", 2)])),
            ])
            .await
            .expect("apply");
        let expected = edges(&source).await;
        assert_eq!(expected.len(), 2);

        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();

        let target_dir = tempfile::tempdir().expect("tempdir");
        let mut target = StateMachineStore::open(target_dir.path()).expect("open target");
        // A stale edge that the checkpoint does not contain.
        target
            .apply([entry(
                1,
                leader_stamped(vec![event(9, "stale"), linking(8, "stale source", "x", 9)]),
            )])
            .await
            .expect("apply target");
        target
            .install_snapshot(&snapshot.meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .expect("install snapshot");

        assert_eq!(edges(&target).await, expected);
    }

    /// Reopening an existing store finds its schema and its rows.
    #[tokio::test]
    async fn reopening_a_store_keeps_its_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let mut store = StateMachineStore::open(dir.path()).expect("open");
            store
                .apply([entry(1, leader_stamped(vec![event(1, "durable")]))])
                .await
                .expect("apply");
        }

        // `CREATE TABLE IF NOT EXISTS` on the second open must neither fail nor clear the table.
        let reopened = StateMachineStore::open(dir.path()).expect("reopen");
        let rows = reopened.read_events().await.expect("read");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"durable");
    }

    /// `PRAGMA foreign_keys` is per connection, so the cascade must hold on the connection a
    /// reopened store makes, not only on the one that created the schema.
    #[tokio::test]
    async fn evicting_a_target_cascades_its_edges_after_a_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let mut store = StateMachineStore::open(dir.path()).expect("open");
            let mut target = event(2, "target");
            target.headers.push(bundle::ES_TTL, "1000");
            store
                .apply([entry(
                    1,
                    leader_stamped(vec![target, linking(3, "source", "physical", 2)]),
                )])
                .await
                .expect("apply");
            assert_eq!(edges(&store).await.len(), 1);
        }

        let mut reopened = StateMachineStore::open(dir.path()).expect("reopen");
        let mut chunk = crate::ttl::chunk_bundle(
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk.headers.set(bundle::ES_INGESTED_AT, "1001500");
        reopened
            .apply([entry(2, bundle::encode(&chunk))])
            .await
            .expect("apply eviction");

        let rows = reopened.read_events().await.expect("read");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"source");
        assert_eq!(edges(&reopened).await, vec![]);
    }
}
