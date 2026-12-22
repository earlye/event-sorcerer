//! Claims that `event-sorcerer-client-durable`'s `TursoJournal` depends on.
//!
//! `TursoJournal::append` returns `Ok` once `COMMIT` returns, and the apprentice then sends
//! the events that the record holds. That is only safe if a committed transaction survives
//! a process that stops without closing the database, and if the journal then opens again.
//! The journal opens with turso's default options, which these tests use too.
//!
//! The stop is simulated by copying the db file and its `-wal` file while the database is
//! still open, then opening the copy. The copy holds what a crash at that moment leaves on
//! disk, so nothing is closed for it. The control is a copy that is taken before the commit:
//! it must not hold the row, or the copy would prove nothing about when the data became
//! durable.
//!
//! Every test first creates the table and checkpoints it into the db file, so that the db
//! file is not 0 bytes when the copy is taken. A WAL that sits beside a 0-byte db file is an
//! orphan, which the pinned fork discards on open (`claim_orphan_wal_policy.rs`); this file
//! tests commits to a db that already has a schema, which is how `TursoJournal` meets them
//! after it has created its tables. The orphan case is not its subject. The engine's
//! `Discard` setting is not tested here, because `TursoJournal` does not use it.

use std::path::Path;
use std::sync::Arc;

use turso_conformance::Scratch;
use turso_core::CheckpointMode;

fn open(path: &Path) -> turso_core::Result<Arc<turso_core::Connection>> {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new()?);
    let options = turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect));
    let db = turso_core::Database::open(io, path.to_str().expect("utf8 path"), options)?;
    db.connect()
}

/// Opens `live`, creates the journal table, and checkpoints it into the db file.
fn open_with_table(live: &Path) -> Arc<turso_core::Connection> {
    let conn = open(live).expect("open");
    conn.execute("CREATE TABLE journal (counter INTEGER PRIMARY KEY, body BLOB NOT NULL)")
        .expect("create");
    conn.checkpoint(CheckpointMode::Passive {
        upper_bound_inclusive: None,
    })
    .expect("checkpoint");
    conn
}

/// Copies the db file, if there is one, and its WAL, as a crash would leave them.
fn crash_image(from: &Path, to: &Path) {
    if from.exists() {
        std::fs::copy(from, to).expect("copy the db file");
    }
    let wal = |p: &Path| format!("{}-wal", p.display());
    if Path::new(&wal(from)).exists() {
        std::fs::copy(wal(from), wal(to)).expect("copy the wal");
    }
}

fn count(conn: &Arc<turso_core::Connection>) -> i64 {
    let mut stmt = conn
        .query("SELECT count(*) FROM journal")
        .expect("query")
        .expect("statement");
    let mut n = 0;
    stmt.run_with_row_callback(|row| {
        n = row.get::<i64>(0)?;
        Ok(())
    })
    .expect("step");
    n
}

/// The claim: with turso's default options, a transaction whose `COMMIT` returned is in the
/// database after a stop that closed nothing. The row is the first commit after the table
/// was checkpointed, so it lives only in the WAL when the copy is taken.
#[test]
fn a_committed_transaction_survives_a_stop_without_a_close() {
    let scratch = Scratch::new("committed-default");
    let live = scratch.db_path();
    let copy = live.with_file_name("crashed.db");
    let conn = open_with_table(&live);
    conn.execute("BEGIN").expect("begin");
    conn.execute("INSERT INTO journal VALUES (1, randomblob(100))")
        .expect("insert");
    conn.execute("COMMIT").expect("commit");
    crash_image(&live, &copy);
    let reopened = open(&copy).expect("the crashed database opens");
    assert_eq!(count(&reopened), 1);
    drop(conn);
}

/// The control: a copy taken before `COMMIT` must not hold the row. If it does, the copy
/// does not show when data became durable, and the test above proves nothing.
#[test]
fn control_a_copy_taken_before_the_commit_lacks_the_row() {
    let scratch = Scratch::new("committed-control");
    let live = scratch.db_path();
    let copy = live.with_file_name("early.db");
    let conn = open_with_table(&live);
    conn.execute("BEGIN").expect("begin");
    conn.execute("INSERT INTO journal VALUES (1, randomblob(100))")
        .expect("insert");
    crash_image(&live, &copy);
    conn.execute("COMMIT").expect("commit");
    let reopened = open(&copy).expect("the early copy opens");
    assert_eq!(count(&reopened), 0);
}

/// The claim: with turso's default options, a database that was stopped in the middle of a
/// large transaction opens again, holds the earlier committed row, and holds none of the
/// rows of the interrupted transaction.
#[test]
fn the_default_options_reopen_a_database_stopped_during_a_write() {
    let scratch = Scratch::new("interrupted-default");
    let live = scratch.db_path();
    let copy = live.with_file_name("interrupted.db");
    let conn = open_with_table(&live);
    conn.execute("INSERT INTO journal VALUES (0, randomblob(100))")
        .expect("insert the committed row");
    conn.execute("BEGIN").expect("begin");
    // Enough pages that some of them can reach the WAL before the commit.
    for counter in 1..=2000 {
        conn.execute(format!(
            "INSERT INTO journal VALUES ({counter}, randomblob(2000))"
        ))
        .expect("insert");
    }
    crash_image(&live, &copy);
    let reopened = open(&copy).expect("the interrupted database opens");
    assert_eq!(count(&reopened), 1);
    conn.execute("ROLLBACK").expect("rollback");
}
