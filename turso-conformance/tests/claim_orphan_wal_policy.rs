//! Claims about an orphan WAL: a self-consistent `{name}-wal` left beside an absent or
//! 0-byte db. A read-write open must discard it instead of replaying it, both under
//! turso's default `OrphanWalPolicy::Replay` and under the
//! `Discard { empty: ZeroBytes, read_only: Ignore }` setting that event-sorcerer's open
//! path uses.
//!
//! Why it matters. event-sorcerer decides whether a group's storage is fresh by schema
//! presence. A replayed orphan WAL makes a wiped db look empty, so the open reports it
//! fresh. A committed init keeps the old tables hidden, but an init that allocates page 1
//! and then rolls back would bring the old db back, every row intact. A wiped member would
//! return with its old identity and vote, which is exactly what ADR 0007 forbids. SQLite
//! defends against this in `pagerOpenWalIfPresent()` by deleting the WAL when the db has
//! zero pages.
//!
//! Upstream turso now does the same. Commit 3b59d4cc ("core: make committed WAL data
//! survive a crash before the first checkpoint", tursodatabase#7995), which the pinned
//! fork commit `ff6103c3` contains, discards a WAL with frames beside an absent or 0-byte
//! db on every read-write open, whatever the `OrphanWalPolicy`. So at `ff6103c3` the
//! `discard_*` tests below no longer distinguish `Discard` from `Replay` for absent or
//! 0-byte dbs: both policies pass them. They are kept because event-sorcerer keeps setting
//! `Discard` as a second layer of defence, and these tests pin that the setting still
//! works. The `replay_*` tests pin the upstream behaviour itself.
//!
//! `BEGIN; CREATE TABLE ...; ROLLBACK;` is the trigger because it is the shortest
//! sequence that allocates page 1 without committing. Only this one `Discard` setting is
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

/// Asserts that a read-write open under `policy` discards the orphan WAL: after a
/// rolled-back create and a reopen, none of the old tables are there.
fn assert_discarded(wiped: WipedDb, policy: OrphanWalPolicy, tag: &str) {
    let scratch = Scratch::new(tag);
    let path = orphan_a_wal(&scratch, wiped);

    let found = tables_after_a_rolled_back_create(&path, policy);

    assert!(
        found.is_empty(),
        "the orphan wal was replayed ({tag}): the wiped db came back with {found:?}. \
         A wiped member would rejoin with its old identity and vote."
    );
}

#[test]
fn discard_drops_an_orphan_wal_beside_an_absent_db() {
    assert_discarded(WipedDb::Absent, EVENT_SORCERER, "orphan-wal-absent");
}

#[test]
fn discard_drops_an_orphan_wal_beside_a_zero_byte_db() {
    assert_discarded(WipedDb::ZeroBytes, EVENT_SORCERER, "orphan-wal-zero");
}

/// Pins upstream behaviour: under turso's default `Replay`, a read-write open discards
/// an orphan WAL beside an absent db, and the old tables do not come back. Upstream
/// commit 3b59d4cc (tursodatabase#7995) added this, matching SQLite's
/// `pagerOpenWalIfPresent()`. Before it, `Replay` brought the old db back here. Like
/// `claim_checkpoint_failed_is_durable.rs`, this test exists to catch an upstream
/// regression at the next pin bump. `orphan_a_wal` still checks that the WAL it puts
/// back is non-empty, so a pass means that the open discarded real frames.
#[test]
fn replay_discards_an_orphan_wal_beside_an_absent_db() {
    assert_discarded(
        WipedDb::Absent,
        OrphanWalPolicy::Replay,
        "orphan-wal-replay-absent",
    );
}

/// The same upstream behaviour as the test above, for a 0-byte db.
#[test]
fn replay_discards_an_orphan_wal_beside_a_zero_byte_db() {
    assert_discarded(
        WipedDb::ZeroBytes,
        OrphanWalPolicy::Replay,
        "orphan-wal-replay-zero",
    );
}
