pub mod archive;
pub mod bundle_files;
pub mod bundle_fs;
pub mod checkpoint;
mod demux;
pub mod event_store;
mod log;
pub mod pack;
pub mod projection;
pub mod registry;
mod state_machine;
mod turso_db;

pub use archive::{ArchiveReport, ArchiveSettings, SweepReport};
pub use bundle_fs::{BundleFs, MemoryFs, PosixFs};
pub use event_store::ExpiredEvent;
pub use event_store::StoredEvent;
pub use log::LogStore;
pub use pack::{CompactError, CompactRefusal, CompactReport};
pub use state_machine::Link;
pub use state_machine::StateMachineStore;
pub use state_machine::EXPIRY_FEED_CAPACITY;
pub use state_machine::PROJECTION_FEED_CAPACITY;
pub use turso_db::Freshness;
pub use turso_db::Storage;

#[cfg(test)]
pub(crate) use state_machine::tests as state_machine_tests;
#[cfg(test)]
pub(crate) use turso_db::scratch_storage;

use openraft::StorageError;

use crate::types::GroupId;
use crate::types::NodeId;
use eaux_sql_builder::state::{NoRows, Rows};
use turso_db::Conn;
use turso_db::TursoStatement;

/// What the RAFT stores' private helpers return. openraft's storage traits fix `StorageError` as
/// the error type, and it is large, so the helpers box it and the trait methods unbox it with
/// [`unbox`].
type HelperResult<T> = Result<T, Box<StorageError<NodeId>>>;

fn unbox(e: Box<StorageError<NodeId>>) -> StorageError<NodeId> {
    *e
}

fn core_tables() -> Vec<&'static str> {
    log::TABLES
        .iter()
        .chain(state_machine::TABLES)
        .copied()
        .collect()
}

/// Every layout probe of the group db: the log's and the event store's.
fn layout_probes() -> Vec<TursoStatement<Rows>> {
    log::layout_probes()
        .into_iter()
        .chain(event_store::layout_probes())
        .collect()
}

/// The init script of the group db: the log's statements, then the state machine's.
fn init_statements() -> Vec<TursoStatement<NoRows>> {
    log::init_statements()
        .into_iter()
        .chain(state_machine::init_statements())
        .collect()
}

/// Opens `group`'s one db and hands each RAFT store its own handle onto it.
///
/// `instance_id` is checked against the identity the db records. A fresh db records it, in the
/// transaction that creates the schema; an existing db must already record exactly it.
pub fn open(
    storage: &Storage,
    group: GroupId,
    instance_id: NodeId,
) -> anyhow::Result<(LogStore, StateMachineStore, Freshness)> {
    let (db, freshness) = turso_db::open(
        storage,
        &core_tables(),
        &init_statements(),
        &layout_probes(),
        |conn, freshness| {
            check_instance_id(conn, freshness, storage, instance_id)?;
            // What a crash left: purges not yet written to files, and files nothing needs.
            state_machine::sweep_bundle_files(conn)?;
            Ok(())
        },
    )?;
    Ok((
        LogStore::new(db.handle("log")),
        StateMachineStore::new(db.handle("state machine"), group),
        freshness,
    ))
}

/// Records `instance_id` in a db that was just created, or refuses an existing db that records
/// any other id.
fn check_instance_id(
    conn: &Conn,
    freshness: Freshness,
    storage: &Storage,
    instance_id: NodeId,
) -> anyhow::Result<()> {
    if freshness == Freshness::Created {
        return log::record_instance_id(conn, instance_id);
    }
    let recorded = required_instance_id(conn, storage)?;
    anyhow::ensure!(
        recorded == instance_id,
        "{:?} records member id {recorded}, but this node was given {instance_id}; refusing to \
         start as a member the storage does not belong to",
        storage.name
    );
    Ok(())
}

/// The member id an existing group db records, or an error if it records none.
fn required_instance_id(conn: &Conn, storage: &Storage) -> anyhow::Result<NodeId> {
    log::instance_id_row(conn)?.ok_or_else(|| {
        anyhow::anyhow!(
            "{:?} holds this group's tables but records no member id; wipe the storage (the db \
             and its sidecars) and start again",
            storage.name
        )
    })
}

/// The member id the group db at `storage` records, or `None` if it holds no schema yet.
/// Creates no schema, so a host can decide what id to hand [`open`] before opening.
///
/// Errors if the db holds the group's tables but no id, or holds a schema that [`open`] would
/// refuse.
pub fn recorded_instance_id(storage: &Storage) -> anyhow::Result<Option<NodeId>> {
    turso_db::peek(storage, &core_tables(), |conn| {
        required_instance_id(conn, storage)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::storage::turso_db::scratch_storage;

    fn freshness(storage: &Storage, id: NodeId) -> anyhow::Result<Freshness> {
        open(storage, GroupId::nil(), id).map(|(_, _, freshness)| freshness)
    }

    /// Runs `sql` on `storage` through plain turso, bypassing the group db's checks.
    fn raw_execute(storage: &Storage, sql: &str) {
        let db = turso_core::Database::open(
            storage.io.clone(),
            &storage.name,
            turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
        )
        .expect("open raw");
        db.connect()
            .expect("connect")
            .execute(sql)
            .expect("raw execute");
    }

    /// Deletes the identity row, leaving the rest of the schema intact.
    fn delete_instance_id(storage: &Storage) {
        raw_execute(
            storage,
            "DELETE FROM es_raft_log_meta WHERE key = 'instance_id'",
        );
    }

    #[test]
    fn a_fresh_db_records_the_id_it_was_given() {
        let storage = scratch_storage();
        let id = NodeId::now_v7();

        assert_eq!(freshness(&storage, id).expect("create"), Freshness::Created);
        assert_eq!(recorded_instance_id(&storage).expect("peek"), Some(id));
    }

    #[test]
    fn a_reopen_with_the_recorded_id_starts() {
        let storage = scratch_storage();
        let id = NodeId::now_v7();
        freshness(&storage, id).expect("create");

        assert_eq!(freshness(&storage, id).expect("reopen"), Freshness::Opened);
    }

    #[test]
    fn a_reopen_with_a_different_id_is_refused_naming_both() {
        let storage = scratch_storage();
        let (recorded, given) = (NodeId::now_v7(), NodeId::now_v7());
        freshness(&storage, recorded).expect("create");

        let err = freshness(&storage, given).expect_err("a different id must not open");
        let err = err.to_string();
        assert!(err.contains(&recorded.to_string()), "{err}");
        assert!(err.contains(&given.to_string()), "{err}");
        assert_eq!(
            recorded_instance_id(&storage).expect("peek"),
            Some(recorded)
        );
    }

    #[test]
    fn an_opened_db_with_no_id_is_refused() {
        let storage = scratch_storage();
        let id = NodeId::now_v7();
        freshness(&storage, id).expect("create");
        delete_instance_id(&storage);

        let err = freshness(&storage, id).expect_err("a db with no identity must not open");
        assert!(err.to_string().contains("wipe"), "{err}");
    }

    /// The peek must leave an empty db empty, or the next open would find it `Opened` with no
    /// identity row and refuse it.
    #[test]
    fn peeking_an_empty_db_finds_nothing_and_creates_nothing() {
        let storage = scratch_storage();

        assert_eq!(recorded_instance_id(&storage).expect("peek"), None);
        assert_eq!(
            freshness(&storage, NodeId::now_v7()).expect("open"),
            Freshness::Created
        );
    }

    #[test]
    fn peeking_a_db_with_no_id_is_an_error() {
        let storage = scratch_storage();
        freshness(&storage, NodeId::now_v7()).expect("create");
        delete_instance_id(&storage);

        let err = recorded_instance_id(&storage).expect_err("no identity to report");
        assert!(err.to_string().contains("wipe"), "{err}");
    }

    #[test]
    fn peeking_a_db_the_freshness_rule_refuses_is_an_error() {
        let storage = scratch_storage();
        raw_execute(&storage, "CREATE TABLE invoices (id INTEGER PRIMARY KEY)");

        let err = recorded_instance_id(&storage).expect_err("a foreign schema");
        assert!(err.to_string().contains("invoices"), "{err}");
    }
}
