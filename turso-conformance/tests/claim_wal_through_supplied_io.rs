//! Claim: turso opens a db's WAL through `open_file` on the IO it was given, not
//! through `std::fs`.
//!
//! event-sorcerer opens each group's db from a host-supplied `{ io, name }`, where
//! `name` is whatever that IO makes of it — a path for `PlatformIO`, a map key for
//! `MemoryIO`, a lookup key for an embedded store. That only holds if every file
//! behind the db, sidecars included, goes through the IO. Read in the fork at
//! `core/storage/wal.rs` (the WAL is `io.open_file(&format!("{path}-wal"), ..)`);
//! pinned here so a re-mirror cannot quietly move it onto `std::fs`.
//!
//! Not asserted: the MVCC logical log. It is also opened through the IO, but its
//! name is `{stem}.db-log` and its existence is checked with `std::fs` on every
//! open; the fork option that names it `{name}-log` and checks it through the IO
//! does not exist yet, so there is nothing to pin. Also known and not asserted:
//! turso canonicalises the path and keys a process-wide registry by
//! `std::fs::metadata`, both of which reach the filesystem regardless of the IO.

use std::path::Path;
use std::sync::Arc;

use turso_conformance::Scratch;
use turso_core::OpenFlags;

/// Opens `name` on `io`, then writes enough that the WAL must exist.
fn write_through(io: Arc<dyn turso_core::IO>, name: &str) -> Arc<turso_core::Connection> {
    let db = turso_core::Database::open(
        io,
        name,
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
    )
    .expect("open");
    let conn = db.connect().expect("connect");
    conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v BLOB)")
        .expect("create table");
    conn.execute("INSERT INTO t (k, v) VALUES (1, randomblob(100))")
        .expect("insert");
    conn
}

fn wal_name(name: &str) -> String {
    format!("{name}-wal")
}

fn on_disk(path: &str) -> bool {
    Path::new(path).exists()
}

/// A `MemoryIO` db whose name is a real, writable filesystem path: if turso reached
/// for `std::fs`, the files would land there.
#[test]
fn a_memory_io_db_keeps_its_wal_in_the_io() {
    let scratch = Scratch::new("wal-through-io");
    let name = scratch.db_path().to_str().expect("utf8").to_string();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::MemoryIO::new());

    let _conn = write_through(io.clone(), &name);

    assert!(
        !on_disk(&name) && !on_disk(&wal_name(&name)),
        "a MemoryIO-backed db wrote to the filesystem at {name:?}; turso is reaching \
         past the supplied IO, so a non-filesystem IO cannot hold a group db"
    );
    let wal = io
        .open_file(&wal_name(&name), OpenFlags::None, false)
        .unwrap_or_else(|e| {
            panic!("{name}-wal is not in the supplied IO ({e}); the WAL was opened elsewhere")
        });
    assert!(
        wal.size().expect("wal size") > 0,
        "{name}-wal is in the IO but empty, so the write never reached it"
    );
}

/// Control: the same writes through `PlatformIO` do put a WAL on disk, so the
/// filesystem probe above can see one when it is there.
#[test]
fn control_a_platform_io_db_puts_its_wal_on_disk() {
    let scratch = Scratch::new("wal-through-io-control");
    let name = scratch.db_path().to_str().expect("utf8").to_string();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().expect("io"));

    let _conn = write_through(io, &name);

    assert!(
        on_disk(&wal_name(&name)),
        "PlatformIO left no {name}-wal on disk, so the MemoryIO claim's \
         nothing-on-disk check proves nothing"
    );
}
