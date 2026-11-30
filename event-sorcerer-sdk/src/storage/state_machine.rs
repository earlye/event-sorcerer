//! `RaftStateMachine`/`RaftSnapshotBuilder`, backed by the `es_raft_state_machine_meta`,
//! `es_events`, `es_link_edges`, `es_evict_purges` and `es_group_config` tables of the group db
//! (`turso_db`).
//!
//! The state machine's state *is* the event store (`event_store`): `apply()` demuxes each
//! entry's bundle into it through Gate 2 (`demux`), and nothing retains the raw multipart
//! message past that point — the RAFT log already holds the stamped bundle, under
//! compaction's lifetime rather than the store's.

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
use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use crate::storage::demux;
use crate::storage::event_store;
use crate::storage::event_store::EventRange;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::Probe;
use crate::storage::event_store::StoredEvent;
use crate::storage::turso_db::Conn;
use crate::storage::turso_db::Handle;
use crate::storage::turso_db::Sql;
use crate::storage::turso_db::Tx;
use crate::storage::unbox;
use crate::storage::HelperResult;
use crate::types::AppResponse;
use crate::types::GroupId;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::PartOutcome;
use crate::types::TypeConfig;

/// The tables this store writes, and nothing else does.
pub const TABLES: &[&str] = &[
    "es_raft_state_machine_meta",
    event_store::EVENTS_TABLE,
    event_store::LINK_EDGES_TABLE,
    event_store::PURGES_TABLE,
    event_store::GROUP_CONFIG_TABLE,
];

const SM_META_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS es_raft_state_machine_meta (key TEXT PRIMARY KEY, value_json BLOB NOT NULL);\
";

/// This store's schema, the event store's included.
pub fn init_sql() -> String {
    format!("{SM_META_SQL}{}", event_store::INIT_SQL)
}

/// Meta-table keys as constants rather than bare string literals scattered across call sites —
/// a typo here is a compile error instead of `read_sm_meta` silently returning `Ok(None)`.
const META_LAST_APPLIED_LOG: &str = "last_applied_log";
const META_LAST_MEMBERSHIP: &str = "last_membership";
const META_CURRENT_SNAPSHOT: &str = "current_snapshot";

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
struct StoredSnapshot {
    meta: Option<SnapshotMeta<NodeId, Node>>,
    /// A JSON-encoded [`Checkpoint`].
    data: Vec<u8>,
}

/// What a checkpoint carries: the whole replicated state at snapshot time.
///
/// The event store, not the entries it was demuxed from. A checkpoint carrying raw bundles
/// would make an installing member re-run `apply()` over all of them, which is precisely
/// the work a checkpoint exists to avoid. `es_link_edges` is not carried, since `replace_all`
/// rebuilds it from the events. The ongoing purges are carried, because nothing else records
/// them: a member that installed a checkpoint taken mid-purge and lost the row would hold a
/// different `es_evict_purges` from the others, and would never finish that purge as leader.
/// The group configuration is carried for the same reason: it is projected from
/// `group.configured` events, which may since have been evicted.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
struct Checkpoint {
    events: Vec<StoredEvent>,
    purges: Vec<OngoingPurge>,
    config: BTreeMap<String, String>,
}

/// Same ownership shape as `LogStore` (a `Handle`, `Clone`, traits implemented directly on the
/// type) rather than requiring callers to wrap this in an external `Arc` — the two stores are
/// meant to be parallel abstractions over the group db, so they share one calling convention
/// instead of two.
#[derive(Clone)]
pub struct StateMachineStore {
    db: Handle,
    /// The group this store belongs to. Gate 2 accepts a `group.configured` event only on this
    /// group's topic.
    group: GroupId,
}

impl StateMachineStore {
    pub fn new(db: Handle, group: GroupId) -> Self {
        Self { db, group }
    }

    /// Every stored event, in position order — what the client harness polls to confirm
    /// convergence, and the state a checkpoint carries.
    pub async fn read_events(&self) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_all(&conn).map_err(anyhow::Error::from)
    }

    /// The event with this id in `topic`, if this member has it stored.
    pub async fn read_event(&self, topic: &str, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_one(&conn, topic, id).map_err(anyhow::Error::from)
    }

    /// The events this member has stored in `topic` within `range`, in position order.
    pub async fn read_range(
        &self,
        topic: &str,
        range: &EventRange,
    ) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_range(&conn, topic, range).map_err(anyhow::Error::from)
    }

    /// Is there any row in `table` that a chunk with this cutoff would remove?
    ///
    /// The `ttl-manager` loop's probe. A read from outside `apply()`, and advisory: it decides
    /// only whether to propose a chunk, never what a chunk removes.
    pub async fn probe(&self, table: &str, cutoff: i64) -> anyhow::Result<Probe> {
        let conn = self.db.read().await?;
        event_store::probe(&conn, table, cutoff).map_err(anyhow::Error::from)
    }

    /// Every ongoing chain purge, in request order.
    pub async fn read_purges(&self) -> anyhow::Result<Vec<OngoingPurge>> {
        let conn = self.db.read().await?;
        event_store::read_purges(&conn).map_err(anyhow::Error::from)
    }

    /// The oldest ongoing chain purge: the purge loop's read, advisory like [`Self::probe`].
    pub async fn first_purge(&self) -> anyhow::Result<Option<OngoingPurge>> {
        let conn = self.db.read().await?;
        event_store::first_purge(&conn).map_err(anyhow::Error::from)
    }

    /// The whole group configuration, as applied so far on this member.
    pub async fn read_config(&self) -> anyhow::Result<BTreeMap<String, String>> {
        let conn = self.db.read().await?;
        event_store::read_config(&conn).map_err(anyhow::Error::from)
    }

    /// One group configuration key's value, as applied so far on this member.
    pub async fn config_value(&self, key: &str) -> anyhow::Result<Option<String>> {
        let conn = self.db.read().await?;
        event_store::config_value(&conn, key).map_err(anyhow::Error::from)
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

fn write_sm_meta<T: Serialize>(conn: &Conn, key: &str, value: &T) -> HelperResult<()> {
    let json = serde_json::to_vec(value).map_err(to_io)?;
    let mut stmt = conn
        .prepare(
            Sql::new(
                "INSERT OR REPLACE INTO es_raft_state_machine_meta (key, value_json) VALUES (?, ?)",
            )
            .map_err(to_io)?,
        )
        .map_err(to_io)?;
    stmt.bind_at(
        1.try_into().unwrap(),
        turso_core::Value::build_text(key.to_string()),
    )
    .map_err(to_io)?;
    stmt.bind_at(2.try_into().unwrap(), turso_core::Value::Blob(json))
        .map_err(to_io)?;
    stmt.run_ignore_rows().map_err(to_io)?;
    Ok(())
}

fn read_sm_meta<T: serde::de::DeserializeOwned>(conn: &Conn, key: &str) -> HelperResult<Option<T>> {
    let mut result = None;
    let mut stmt = conn
        .prepare(
            Sql::new("SELECT value_json FROM es_raft_state_machine_meta WHERE key = ?")
                .map_err(to_io)?,
        )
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
        result = Some(
            serde_json::from_slice(bytes)
                .map_err(|e| corrupt("es_raft_state_machine_meta value", e))?,
        );
        Ok(())
    })
    .map_err(to_io)?;
    Ok(result)
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let tx = self.db.begin().await.map_err(to_io)?;

        let last_applied_log =
            read_sm_meta::<LogId<NodeId>>(&tx, META_LAST_APPLIED_LOG).map_err(unbox)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&tx, META_LAST_MEMBERSHIP)
                .map_err(unbox)?
                .unwrap_or_default();

        let checkpoint = Checkpoint {
            events: event_store::read_all(&tx).map_err(to_io)?,
            purges: event_store::read_purges(&tx).map_err(to_io)?,
            config: event_store::read_config(&tx).map_err(to_io)?,
        };
        let data = serde_json::to_vec(&checkpoint).map_err(to_io)?;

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
            &tx,
            META_CURRENT_SNAPSHOT,
            &StoredSnapshot {
                meta: Some(meta.clone()),
                data: data.clone(),
            },
        )
        .map_err(unbox)?;
        tx.commit().map_err(to_io)?;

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
        let conn = self.db.read().await.map_err(to_io)?;
        let last_applied_log =
            read_sm_meta::<LogId<NodeId>>(&conn, META_LAST_APPLIED_LOG).map_err(unbox)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&conn, META_LAST_MEMBERSHIP)
                .map_err(unbox)?
                .unwrap_or_default();
        Ok((last_applied_log, last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<AppResponse>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry> + Send,
    {
        let mut tx = self.db.begin().await.map_err(to_io)?;
        let responses = apply_entries(&mut tx, self.group, entries).map_err(unbox)?;
        tx.commit().map_err(to_io)?;
        Ok(responses)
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
        let checkpoint: Checkpoint = serde_json::from_slice(&data).map_err(to_io)?;

        let tx = self.db.begin().await.map_err(to_io)?;
        event_store::replace_all(&tx, checkpoint.events).map_err(to_io)?;
        event_store::replace_purges(&tx, &checkpoint.purges).map_err(to_io)?;
        event_store::replace_config(&tx, &checkpoint.config).map_err(to_io)?;
        if let Some(log_id) = &meta.last_log_id {
            write_sm_meta(&tx, META_LAST_APPLIED_LOG, log_id).map_err(unbox)?;
        }
        write_sm_meta(&tx, META_LAST_MEMBERSHIP, &meta.last_membership).map_err(unbox)?;
        write_sm_meta(
            &tx,
            META_CURRENT_SNAPSHOT,
            &StoredSnapshot {
                meta: Some(meta.clone()),
                data,
            },
        )
        .map_err(unbox)?;
        tx.commit().map_err(to_io)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let conn = self.db.read().await.map_err(to_io)?;
        let stored = read_sm_meta::<StoredSnapshot>(&conn, META_CURRENT_SNAPSHOT).map_err(unbox)?;
        Ok(stored.and_then(|s| {
            s.meta.map(|meta| Snapshot {
                meta,
                snapshot: Box::new(std::io::Cursor::new(s.data)),
            })
        }))
    }
}

/// Applies every entry — `apply` holds this whole call inside one transaction guard, which is
/// what actually guarantees crash safety here: a crash before COMMIT rolls back the whole batch,
/// and everything is durable once COMMIT returns. Payload is still
/// written before `last_applied_log` is recorded for the same entry, purely for read-order
/// clarity within the (already-atomic) transaction — not because the ordering itself is
/// load-bearing for correctness.
fn apply_entries<I>(tx: &mut Tx, group: GroupId, entries: I) -> HelperResult<Vec<AppResponse>>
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
                outcomes =
                    demux::apply_bundle(tx, group, log_id.index, &req.message).map_err(to_io)?;
            }
            EntryPayload::Membership(membership) => {
                let stored = StoredMembership::new(Some(log_id), membership);
                write_sm_meta(tx, META_LAST_MEMBERSHIP, &stored)?;
            }
        }

        // The order within the transaction does not matter: the entry and `last_applied_log`
        // commit together.
        write_sm_meta(tx, META_LAST_APPLIED_LOG, &log_id)?;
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
    use crate::storage;
    use crate::storage::turso_db::scratch_storage;
    use crate::storage::Storage;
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

    fn open(storage: &Storage) -> StateMachineStore {
        let (_log, state_machine, _) =
            storage::open(storage, GroupId::nil(), NodeId::nil()).expect("open");
        state_machine
    }

    fn entry(index: u64, message: Vec<u8>) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, NodeId::nil()), index),
            payload: EntryPayload::Normal(AppRequest {
                message: message.into(),
            }),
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
        let mut source = open(&scratch_storage());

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
        let carried: Checkpoint =
            serde_json::from_slice(&bytes).expect("a checkpoint deserializes as the event store");
        assert_eq!(carried.events, expected);
        assert_eq!(carried.purges, vec![]);
        assert_eq!(carried.config, BTreeMap::new());

        let mut target = open(&scratch_storage());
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
        let mut source = open(&scratch_storage());
        source
            .apply([entry(
                1,
                leader_stamped(vec![event(1, "from the checkpoint")]),
            )])
            .await
            .expect("apply source");
        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();

        let mut target = open(&scratch_storage());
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
        let conn = store.db.read().await.expect("read guard");
        let mut out = Vec::new();
        let mut stmt = conn
            .prepare(
                Sql::new(
                    "SELECT link_key, target_id, source_id FROM es_link_edges \
                     ORDER BY target_id, link_key, source_id",
                )
                .expect("checked"),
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

    /// A checkpoint carries no edges, so installing one must rebuild `es_link_edges` to exactly what
    /// `apply()` produced — including leaving out a link whose target arrived later.
    #[tokio::test]
    async fn installing_a_checkpoint_rebuilds_the_same_link_edges() {
        let mut source = open(&scratch_storage());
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

        let mut target = open(&scratch_storage());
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

    fn evict_request(n: u8, root: u8) -> Part<'static> {
        crate::evict::request_bundle(
            uuid::Uuid::from_bytes([n; 16]).to_string(),
            &crate::evict::EvictRequestBody::new(
                uuid::Uuid::from_bytes([root; 16]).to_string(),
                "physical",
            ),
        )
        .parts
        .remove(0)
    }

    /// A checkpoint taken mid-purge must carry the ongoing-purges row, or the member that installs
    /// it holds the request without the row: it would never finish that purge as leader, and its
    /// `es_evict_purges` would differ from every other member's.
    #[tokio::test]
    async fn an_ongoing_purge_survives_a_checkpoint_install() {
        let mut source = open(&scratch_storage());
        let responses = source
            .apply([
                entry(1, leader_stamped(vec![event(1, "root")])),
                entry(2, leader_stamped(vec![evict_request(2, 1)])),
            ])
            .await
            .expect("apply");
        assert_eq!(responses[1].parts[0].outcome, Outcome::Applied);
        let expected = source.read_purges().await.expect("read purges");
        assert_eq!(expected.len(), 1);
        assert_eq!((expected[0].log_index, expected[0].part), (2, 0));

        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();

        // The target starts with a stale purge of its own, which the install must replace.
        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, leader_stamped(vec![evict_request(9, 8)]))])
            .await
            .expect("apply target");
        target
            .install_snapshot(&snapshot.meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .expect("install snapshot");

        assert_eq!(target.read_purges().await.expect("read purges"), expected);
        assert_eq!(
            target.read_events().await.expect("read target"),
            source.read_events().await.expect("read source")
        );
    }

    /// The group configuration must survive a checkpoint install even when the
    /// `group.configured` event that set it has not: the projection is replicated state of its
    /// own, not something rebuilt from the events the checkpoint carries.
    #[tokio::test]
    async fn the_group_configuration_survives_a_checkpoint_install() {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, crate::group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([1; 16]).to_string());
        headers.push(bundle::ES_TOPIC, GroupId::nil().to_string());
        let configured = Part::new(
            headers,
            crate::group_config::GroupConfiguredBody::new("name", "orders").encode(),
        );
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![configured]))])
            .await
            .expect("apply");

        let snapshot = source.build_snapshot().await.expect("build snapshot");
        let bytes = snapshot.snapshot.into_inner();
        let mut carried: Checkpoint = serde_json::from_slice(&bytes).expect("checkpoint");
        carried.events.clear();
        let bytes = serde_json::to_vec(&carried).expect("encode checkpoint");

        let mut target = open(&scratch_storage());
        target
            .install_snapshot(&snapshot.meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .expect("install snapshot");

        assert_eq!(
            target.read_config().await.expect("read config"),
            BTreeMap::from([("name".to_string(), "orders".to_string())])
        );
        assert_eq!(target.read_events().await.expect("read events"), vec![]);
    }

    /// Reopening an existing store finds its schema, its rows and the last applied log id.
    #[tokio::test]
    async fn reopening_a_store_keeps_its_events() {
        let storage = scratch_storage();
        {
            let mut store = open(&storage);
            store
                .apply([entry(1, leader_stamped(vec![event(1, "durable")]))])
                .await
                .expect("apply");
        }

        // The second open must find the schema rather than recreate it.
        let mut reopened = open(&storage);
        let rows = reopened.read_events().await.expect("read");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"durable");
        let (last_applied, _membership) = reopened.applied_state().await.expect("applied state");
        assert_eq!(last_applied.map(|log_id| log_id.index), Some(1));
    }

    /// `PRAGMA foreign_keys` is per connection, so the cascade must hold on the connection a
    /// reopened store makes, not only on the one that created the schema.
    #[tokio::test]
    async fn evicting_a_target_cascades_its_edges_after_a_reopen() {
        let storage = scratch_storage();
        {
            let mut store = open(&storage);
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

        let mut reopened = open(&storage);
        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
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
