//! Claim: `INSERT ... ON CONFLICT(id) DO UPDATE SET ... WHERE excluded.x > t.x`
//! updates the stored row only when the condition holds, and leaves it alone
//! otherwise, without an error.
//!
//! This is the conditional upsert that orders projection writes
//! (`vision.md#conditional-ordering-guard`): a write replaces the stored entity
//! only when its `es-source-index` outranks the stored one's, so a stale or
//! out-of-order write is a silent no-op. `upsert_row`
//! (`event-sorcerer-sdk/src/storage/projection.rs`) runs the guard as this one
//! statement with `RETURNING`, and reports the row as written exactly when a
//! `RETURNING` row comes back, so it also depends on a skipped `DO UPDATE`
//! returning no row. One statement leaves no gap between the comparison and
//! the write, so concurrent writers cannot break the guard.
//!
//! Turso's `COMPAT.md` confirms general upsert support but does not call out
//! the `DO UPDATE ... WHERE` form, which is why this is pinned rather than
//! assumed. See `issues/resolved/resolved-019f6761-...-projections-api.md`, Grill Log
//! 2026-07-16.

use std::sync::Arc;
use turso_conformance::{open_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

fn setup(tag: &str) -> (Scratch, Conn) {
    let scratch = Scratch::new(tag);
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    conn.execute(
        "CREATE TABLE widgets_projections (
             id TEXT PRIMARY KEY,
             source_index INTEGER NOT NULL,
             body TEXT NOT NULL
         )",
    )
    .expect("create table");
    (scratch, conn)
}

/// One guarded write of entity `id`.
fn upsert(conn: &Conn, id: &str, source_index: i64, body: &str) {
    conn.execute(format!(
        "INSERT INTO widgets_projections (id, source_index, body) \
         VALUES ('{id}', {source_index}, '{body}') \
         ON CONFLICT(id) DO UPDATE SET \
             source_index = excluded.source_index, \
             body = excluded.body \
         WHERE excluded.source_index > widgets_projections.source_index"
    ))
    .unwrap_or_else(|e| panic!("upsert {id} at {source_index}: {e:?}"));
}

/// Every row as `(id, source_index, body)`, in id order.
fn rows(conn: &Conn) -> Vec<(String, i64, String)> {
    let mut stmt = conn
        .query("SELECT id, source_index, body FROM widgets_projections ORDER BY id")
        .expect("query")
        .expect("statement");
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push((
            row.get::<String>(0)?,
            row.get::<i64>(1)?,
            row.get::<String>(2)?,
        ));
        Ok(())
    })
    .expect("step rows");
    out
}

fn row(id: &str, source_index: i64, body: &str) -> (String, i64, String) {
    (id.to_string(), source_index, body.to_string())
}

/// Control. A write with no stored row inserts, and a write that outranks the
/// stored row replaces it. Without this, a green claim could mean that the
/// statement never writes at all.
#[test]
fn control_a_newer_write_inserts_and_then_replaces() {
    let (_scratch, conn) = setup("conditional-upsert-control");

    upsert(&conn, "a", 5, "five");
    assert_eq!(rows(&conn), vec![row("a", 5, "five")]);

    upsert(&conn, "a", 6, "six");
    assert_eq!(rows(&conn), vec![row("a", 6, "six")]);
}

/// The claim. A write whose source index is equal to or below the stored one's
/// changes nothing, and does not error.
#[test]
fn a_write_that_does_not_outrank_the_stored_row_is_a_no_op() {
    let (_scratch, conn) = setup("conditional-upsert-stale");

    upsert(&conn, "a", 5, "five");
    upsert(&conn, "a", 5, "same index");
    upsert(&conn, "a", 4, "older");

    assert_eq!(
        rows(&conn),
        vec![row("a", 5, "five")],
        "a write that did not outrank the stored row changed it: the WHERE on \
         ON CONFLICT DO UPDATE is not honoured"
    );
}

/// The guard is per row: a stale write to one entity leaves the others alone,
/// and a newer write to another still lands.
#[test]
fn the_guard_applies_per_row() {
    let (_scratch, conn) = setup("conditional-upsert-per-row");

    upsert(&conn, "a", 5, "a5");
    upsert(&conn, "b", 1, "b1");
    upsert(&conn, "a", 3, "a3");
    upsert(&conn, "b", 2, "b2");

    assert_eq!(rows(&conn), vec![row("a", 5, "a5"), row("b", 2, "b2")]);
}

/// Inside an open transaction, as a batch of writes would run it: a stale write
/// in the middle of a batch neither errors nor aborts the transaction, and the
/// batch's other writes commit.
#[test]
fn a_stale_write_does_not_abort_its_transaction() {
    let (_scratch, conn) = setup("conditional-upsert-transaction");
    upsert(&conn, "a", 5, "five");

    conn.execute("BEGIN").expect("begin");
    upsert(&conn, "b", 1, "b1");
    upsert(&conn, "a", 2, "stale");
    upsert(&conn, "c", 1, "c1");
    conn.execute("COMMIT").expect("commit");

    assert_eq!(
        rows(&conn),
        vec![row("a", 5, "five"), row("b", 1, "b1"), row("c", 1, "c1")]
    );
}

/// One guarded write of entity `id`, in the same `ON CONFLICT … DO UPDATE …
/// WHERE … RETURNING id` shape as `upsert_row`. Returns the ids that
/// `RETURNING` produced.
fn upsert_returning(conn: &Conn, id: &str, source_index: i64, body: &str) -> Vec<String> {
    let mut stmt = conn
        .query(format!(
            "INSERT INTO widgets_projections (id, source_index, body) \
             VALUES ('{id}', {source_index}, '{body}') \
             ON CONFLICT(id) DO UPDATE SET \
                 source_index = excluded.source_index, \
                 body = excluded.body \
             WHERE excluded.source_index > widgets_projections.source_index \
             RETURNING id"
        ))
        .unwrap_or_else(|e| panic!("upsert {id} at {source_index}: {e:?}"))
        .expect("statement");
    let mut returned = Vec::new();
    stmt.run_with_row_callback(|row| {
        returned.push(row.get::<String>(0)?);
        Ok(())
    })
    .unwrap_or_else(|e| panic!("step upsert {id} at {source_index}: {e:?}"));
    returned
}

/// `RETURNING` reports exactly the writes that landed: a fresh insert and a
/// `DO UPDATE` whose `WHERE` holds each return the row, and a `DO UPDATE` whose
/// `WHERE` is false returns nothing and leaves the stored row unchanged.
/// `upsert_row` relies on this to report whether it wrote the row.
#[test]
fn returning_reports_only_the_writes_that_landed() {
    let (_scratch, conn) = setup("conditional-upsert-returning");

    assert_eq!(
        upsert_returning(&conn, "a", 5, "five"),
        vec!["a".to_string()],
        "a fresh insert returned no RETURNING row"
    );
    assert_eq!(
        upsert_returning(&conn, "a", 6, "six"),
        vec!["a".to_string()],
        "a DO UPDATE whose WHERE holds returned no RETURNING row"
    );
    assert_eq!(rows(&conn), vec![row("a", 6, "six")]);

    assert_eq!(
        upsert_returning(&conn, "a", 6, "same index"),
        Vec::<String>::new(),
        "a DO UPDATE whose WHERE is false (equal index) returned a RETURNING row"
    );
    assert_eq!(
        upsert_returning(&conn, "a", 4, "older"),
        Vec::<String>::new(),
        "a DO UPDATE whose WHERE is false (older index) returned a RETURNING row"
    );
    assert_eq!(rows(&conn), vec![row("a", 6, "six")]);
}

/// `RETURNING` inside an open transaction, as `upsert_row` runs it inside
/// `apply()`: a fresh insert and a newer write each return their row, a stale
/// write returns nothing, and the batch commits with only the writes that
/// landed.
#[test]
fn returning_reports_only_the_writes_that_landed_inside_a_transaction() {
    let (_scratch, conn) = setup("conditional-upsert-returning-transaction");
    upsert(&conn, "a", 5, "five");

    conn.execute("BEGIN").expect("begin");
    assert_eq!(
        upsert_returning(&conn, "b", 1, "b1"),
        vec!["b".to_string()],
        "a fresh insert inside a transaction returned no RETURNING row"
    );
    assert_eq!(
        upsert_returning(&conn, "a", 4, "stale"),
        Vec::<String>::new(),
        "a stale DO UPDATE inside a transaction returned a RETURNING row"
    );
    assert_eq!(
        upsert_returning(&conn, "a", 6, "six"),
        vec!["a".to_string()],
        "a newer DO UPDATE inside a transaction returned no RETURNING row"
    );
    conn.execute("COMMIT").expect("commit");

    assert_eq!(rows(&conn), vec![row("a", 6, "six"), row("b", 1, "b1")]);
}
