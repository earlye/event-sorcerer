use std::path::Path;
use std::sync::Arc;

/// Opens a turso_core-backed SQLite-shape file at `path`, running `init_sql` (typically
/// `CREATE TABLE IF NOT EXISTS ...`) against it. Shared by the log store and the state
/// machine store, which each get their own file per `vision.md`'s "one file per group"
/// framing (here: one file per store, per node).
pub fn open(path: &Path, init_sql: &str) -> anyhow::Result<Arc<turso_core::Connection>> {
    let path_str = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF8 storage path"))?;
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new()?);
    let db = turso_core::Database::open(
        io,
        path_str,
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
    )?;
    let conn = db.connect()?;
    conn.execute(init_sql)?;
    Ok(conn)
}
