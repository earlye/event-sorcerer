mod demux;
pub mod event_store;
mod log;
mod state_machine;
mod turso_db;

pub use event_store::StoredEvent;
pub use log::LogStore;
pub use state_machine::StateMachineStore;
pub use turso_db::Freshness;
pub use turso_db::Storage;

use openraft::StorageError;

use crate::types::NodeId;

/// What the RAFT stores' private helpers return. openraft's storage traits fix `StorageError` as
/// the error type, and it is large, so the helpers box it and the trait methods unbox it with
/// [`unbox`].
type HelperResult<T> = Result<T, Box<StorageError<NodeId>>>;

fn unbox(e: Box<StorageError<NodeId>>) -> StorageError<NodeId> {
    *e
}

/// Opens a group's one db and hands each RAFT store its own handle onto it.
pub fn open(storage: &Storage) -> anyhow::Result<(LogStore, StateMachineStore, Freshness)> {
    let tables: Vec<&str> = log::TABLES
        .iter()
        .chain(state_machine::TABLES)
        .copied()
        .collect();
    let init_sql = format!("{}{}", log::INIT_SQL, state_machine::init_sql());
    let (db, freshness) = turso_db::open(storage, &tables, &init_sql, log::LAYOUT_PROBES)?;
    Ok((
        LogStore::new(db.handle("log")),
        StateMachineStore::new(db.handle("state machine")),
        freshness,
    ))
}
