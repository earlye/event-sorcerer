//! Claim: a connection's `query_only` refuses writes when they are compiled, still runs reads,
//! and gives writes back when it is turned off.
//!
//! The storage `Read` guard depends on it. `Read`, `Tx` and `Savepoint` share one connection
//! behind `Handle`'s mutex (`event-sorcerer-sdk/src/storage/turso_db.rs`), and the write helpers
//! take that connection. `Read::new` turns `query_only` on so that a write through a `Read` fails
//! instead of running in autocommit, outside any transaction, and `Tx::begin` turns it off again.
//! See `issues/issue-01a214ea-...-read-guard-rejects-writes.md`.
//!
//! The behaviour was found by reading the source: `Connection::set_query_only`
//! (`turso@ff6103c:core/connection.rs:3929-3932`) and the compile-time check in
//! `turso@ff6103c:core/translate/mod.rs:191-196`. No VDBE-level check backs it up, so a statement
//! that compiles is not refused later. That is why this file checks `prepare` as well as
//! `execute`, and a statement prepared before `query_only` was turned on.
//!
//! Green as of turso `ff6103c3`. If this goes red, the `Read` guard no longer refuses writes,
//! and the fallback is a read-only `Connection` on the same `Database`.

use std::sync::Arc;
use turso_conformance::{open_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

fn setup(tag: &str) -> (Scratch, Conn) {
    let scratch = Scratch::new(tag);
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY)")
        .expect("create table");
    conn.execute("INSERT INTO t (k) VALUES (1)")
        .expect("seed row");
    (scratch, conn)
}

fn keys(conn: &Conn) -> Vec<i64> {
    let mut stmt = conn.prepare("SELECT k FROM t ORDER BY k").expect("prepare");
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get::<i64>(0)?);
        Ok(())
    })
    .expect("step rows");
    out
}

fn is_query_only_refusal(err: &turso_core::LimboError) -> bool {
    err.to_string().contains("query_only")
}

/// Control. With `query_only` off, the same insert succeeds.
///
/// Without this, a refused insert could mean that the insert was broken, not that `query_only`
/// refused it.
#[test]
fn control_without_query_only_the_write_lands() {
    let (_scratch, conn) = setup("query-only-control");

    conn.execute("INSERT INTO t (k) VALUES (2)")
        .expect("insert without query_only");
    conn.prepare("INSERT INTO t (k) VALUES (3)")
        .expect("prepare without query_only")
        .run_ignore_rows()
        .expect("run a prepared insert without query_only");

    assert_eq!(keys(&conn), vec![1, 2, 3]);
}

/// A write is refused at `execute` and at `prepare`, with the query_only error, and leaves no row.
#[test]
fn claim_query_only_refuses_writes_when_compiled() {
    let (_scratch, conn) = setup("query-only-refuses");
    conn.set_query_only(true);

    for write in [
        "INSERT INTO t (k) VALUES (2)",
        "UPDATE t SET k = 3 WHERE k = 1",
        "DELETE FROM t",
        "CREATE TABLE u (x)",
    ] {
        let err = conn
            .execute(write)
            .expect_err("query_only must refuse a write at execute");
        assert!(
            is_query_only_refusal(&err),
            "{write:?} failed, but not with the query_only refusal: {err}"
        );
        let err = conn
            .prepare(write)
            .err()
            .expect("query_only must refuse a write at prepare");
        assert!(
            is_query_only_refusal(&err),
            "{write:?} failed to prepare, but not with the query_only refusal: {err}"
        );
    }

    conn.set_query_only(false);
    assert_eq!(
        keys(&conn),
        vec![1],
        "a write under query_only changed the table. Consequence: a write through the storage \
         `Read` guard runs in autocommit, outside any transaction."
    );
}

/// A statement prepared before `query_only` was turned on must not run a write afterwards.
/// turso checks only at compile time, so this holds only if the statement is compiled again.
#[test]
fn claim_query_only_refuses_a_write_prepared_before_it() {
    let (_scratch, conn) = setup("query-only-prepared-before");
    let mut stmt = conn
        .prepare("INSERT INTO t (k) VALUES (2)")
        .expect("prepare with query_only off");
    conn.set_query_only(true);

    let err = stmt
        .run_ignore_rows()
        .expect_err("a write prepared before query_only was turned on ran after it");
    drop(stmt);
    assert!(is_query_only_refusal(&err), "{err}");

    conn.set_query_only(false);
    assert_eq!(keys(&conn), vec![1]);
}

/// Reads still run under `query_only`.
#[test]
fn claim_query_only_allows_reads() {
    let (_scratch, conn) = setup("query-only-reads");
    conn.set_query_only(true);

    assert_eq!(keys(&conn), vec![1]);
}

/// Turning `query_only` off gives writes back, including in a transaction, which is what
/// `Tx::begin` relies on after a `Read` has held the connection.
#[test]
fn claim_turning_query_only_off_restores_writes() {
    let (_scratch, conn) = setup("query-only-off");
    conn.set_query_only(true);
    conn.execute("INSERT INTO t (k) VALUES (2)")
        .expect_err("refused while query_only is on");
    conn.set_query_only(false);

    conn.execute("BEGIN").expect("begin");
    conn.execute("INSERT INTO t (k) VALUES (2)")
        .expect("insert after query_only is turned off");
    conn.execute("COMMIT").expect("commit");

    assert_eq!(keys(&conn), vec![1, 2]);
}
