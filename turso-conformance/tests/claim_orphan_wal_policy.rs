//! Claim: under `OrphanWalPolicy::Discard { empty: ZeroBytes, read_only: Ignore }`,
//! a read-write open discards an orphan WAL — a self-consistent `{name}-wal` left
//! beside an absent or 0-byte db — instead of replaying it.
//!
//! Blocking. event-sorcerer decides whether a group's storage is fresh by schema
//! presence. A replayed orphan WAL makes a wiped db look empty, so the open reports
//! it fresh. A committed init keeps the old tables hidden, but one that allocates
//! page 1 and then rolls back brings the old db back, every row intact (a crash
//! after page 1 is written is inferred to do the same, not reproduced). A wiped member returns
//! with its old identity and vote, which is exactly what ADR 0007 forbids. SQLite
//! defends against this by deleting the WAL when the db has zero pages; turso's
//! default (`Replay`) does not, which is what the control below pins.
//!
//! `BEGIN; CREATE TABLE ...; ROLLBACK;` is the trigger because it is the shortest
//! sequence that allocates page 1 without committing. Only this one setting is
//! asserted here; the fork tests the full policy matrix itself.

use std::sync::Arc;

use turso_conformance::Scratch;
use turso_core::{DatabaseOpts, EmptyDb, OrphanWalPolicy, ReadOnlyOrphanWal};

const EVENT_SORCERER: OrphanWalPolicy = OrphanWalPolicy::Discard {
    empty: EmptyDb::ZeroBytes,
    read_only: ReadOnlyOrphanWal::Ignore,
};

/// What the wipe left where the db file was.
#[derive(Clone, Copy)]
enum WipedDb {
    Absent,
    ZeroBytes,
}

fn open(path: &str, policy: OrphanWalPolicy) -> Arc<turso_core::Connection> {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().expect("io"));
    let db = turso_core::Database::open(
        io,
        path,
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect))
            .db_opts(DatabaseOpts::new().with_orphan_wal_policy(policy)),
    )
    .expect("open");
    db.connect().expect("connect")
}

fn tables(conn: &Arc<turso_core::Connection>) -> Vec<String> {
    let mut stmt = conn
        .query("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .expect("query")
        .expect("statement");
    let mut names = Vec::new();
    stmt.run_with_row_callback(|row| {
        names.push(row.get::<String>(0)?);
        Ok(())
    })
    .expect("step");
    names
}

/// Builds a db whose committed contents live in its WAL, then wipes the db file and
/// puts that WAL back beside it: the state a host leaves when it deletes `group.db`
/// but not `group.db-wal`, or a crash leaves mid-wipe.
fn orphan_a_wal(scratch: &Scratch, wiped: WipedDb) -> String {
    let path = scratch.db_path().to_str().expect("utf8").to_string();
    let wal = format!("{path}-wal");
    let saved = scratch.db_path().with_extension("saved-wal");
    {
        let conn = open(&path, OrphanWalPolicy::Replay);
        conn.execute("CREATE TABLE old_t (x, b); CREATE TABLE old_v (w);")
            .expect("create old tables");
        for i in 0..300 {
            conn.execute(format!(
                "INSERT INTO old_t VALUES ({i}, randomblob(200)); \
                 INSERT INTO old_v VALUES (randomblob(300));"
            ))
            .expect("insert");
        }
        // Copied while open: closing checkpoints the WAL into the db and empties it.
        std::fs::copy(&wal, &saved).expect("save the wal");
        conn.close().expect("close");
    }
    std::fs::remove_file(&path).expect("wipe the db");
    let _ = std::fs::remove_file(&wal);
    if let WipedDb::ZeroBytes = wiped {
        std::fs::File::create(&path).expect("0-byte db");
    }
    std::fs::copy(&saved, &wal).expect("restore the orphan wal");
    assert!(
        std::fs::metadata(&wal).expect("wal").len() > 0,
        "the orphan wal is empty, so nothing below is exercised"
    );
    path
}

/// Opens the wiped db read-write, allocates page 1 and rolls back, then reopens and
/// reports which tables are there.
fn tables_after_a_rolled_back_create(path: &str, policy: OrphanWalPolicy) -> Vec<String> {
    {
        let conn = open(path, policy);
        assert_eq!(
            tables(&conn),
            Vec::<String>::new(),
            "the wiped db must look empty on open under either policy"
        );
        conn.execute("BEGIN; CREATE TABLE z (q); ROLLBACK;")
            .expect("rolled-back create");
        conn.close().expect("close");
    }
    tables(&open(path, policy))
}

fn assert_discarded(wiped: WipedDb, tag: &str) {
    let scratch = Scratch::new(tag);
    let path = orphan_a_wal(&scratch, wiped);

    let found = tables_after_a_rolled_back_create(&path, EVENT_SORCERER);

    assert!(
        found.is_empty(),
        "the orphan wal was replayed under Discard: the wiped db came back with \
         {found:?}. A wiped member would rejoin with its old identity and vote."
    );
}

#[test]
fn discard_drops_an_orphan_wal_beside_an_absent_db() {
    assert_discarded(WipedDb::Absent, "orphan-wal-absent");
}

#[test]
fn discard_drops_an_orphan_wal_beside_a_zero_byte_db() {
    assert_discarded(WipedDb::ZeroBytes, "orphan-wal-zero");
}

/// Control: turso's default replays the same orphan WAL, and the rolled-back create
/// brings the old db back. Without this the Discard claims could pass merely
/// because the orphan WAL never held anything replayable.
#[test]
fn control_replay_resurrects_the_wiped_db() {
    let scratch = Scratch::new("orphan-wal-replay");
    let path = orphan_a_wal(&scratch, WipedDb::Absent);

    let found = tables_after_a_rolled_back_create(&path, OrphanWalPolicy::Replay);

    assert_eq!(
        found,
        ["old_t", "old_v"],
        "Replay no longer resurrects the wiped db, so the orphan this probe builds is \
         not the hazard the Discard claims guard against"
    );
}
