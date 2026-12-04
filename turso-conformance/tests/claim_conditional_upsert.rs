//! Claim: `INSERT ... ON CONFLICT(id) DO UPDATE SET ... WHERE excluded.x > t.x`
//! updates the stored row only when the condition holds, and leaves it alone
//! otherwise, without an error.
//!
//! This is the conditional upsert that orders projection writes
//! (`vision.md#conditional-ordering-guard`): a write replaces the stored entity
//! only when its `es-source-index` outranks the stored one's, so a stale or
//! out-of-order write is a silent no-op. `apply()` decides the guard by
//! reading the stored row first and then writing
//! (`event-sorcerer-sdk/src/storage/projection.rs`), which needs nothing beyond
//! plain `INSERT OR REPLACE`. A write that skips consensus
//! (`issue-01a23f8a-...-per-type-consensus-bypass.md`) has no single applier
//! to serialize that read and write, and so needs the guard inside one
//! statement, which is this form.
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
