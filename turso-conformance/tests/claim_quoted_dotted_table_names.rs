//! Claim: a table and an index whose quoted names contain a dot, such as
//! `"metrics.health_projections"`, are ordinary objects of the main schema.
//! They can be created, written, read, counted and dropped through the quoted
//! name; `sqlite_master` lists them under the unquoted name; and the schema
//! still loads when the db is opened again.
//!
//! A topic's namespace is part of its name (`metrics.health`), and its
//! projection table is `{name}_projections`, so every namespaced projection
//! type's table has a dot in its name
//! (`docs/adr/0020-topics-are-namespaced-by-a-dotted-prefix.md`). SQLite
//! treats `"a.b"` as one identifier and `a.b` as table `b` of schema `a`.
//! Turso's parser is its own, so this is pinned rather than assumed.

use std::sync::Arc;
use turso_conformance::{open_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

const CREATE: &str = r#"CREATE TABLE "metrics.health_projections" (
         id TEXT PRIMARY KEY,
         delete_after INTEGER,
         body TEXT NOT NULL
     );
     CREATE INDEX "metrics.health_projections_delete_after_id"
         ON "metrics.health_projections" (delete_after, id)"#;

fn single_i64(conn: &Conn, sql: &str) -> i64 {
    let mut stmt = conn.query(sql).expect("query").expect("statement");
    let mut out = None;
    stmt.run_with_row_callback(|row| {
        out = Some(row.get::<i64>(0)?);
        Ok(())
    })
    .expect("step rows");
    out.expect("one row")
}

fn bodies(conn: &Conn) -> Vec<String> {
    let mut stmt = conn
        .query(r#"SELECT body FROM "metrics.health_projections" WHERE delete_after < 100 ORDER BY delete_after, id"#)
        .expect("query")
        .expect("statement");
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get::<String>(0)?);
        Ok(())
    })
    .expect("step rows");
    out
}

#[test]
fn a_dotted_quoted_table_is_created_written_read_and_dropped() {
    let scratch = Scratch::new("quoted-dotted-table");
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    conn.execute(CREATE)
        .expect("create the table and its index");
    conn.execute(
        r#"INSERT OR REPLACE INTO "metrics.health_projections" (id, delete_after, body)
           VALUES ('a', 10, 'first'), ('b', 500, 'second')"#,
    )
    .expect("insert");

    assert_eq!(bodies(&conn), vec!["first".to_string()]);
    assert_eq!(
        single_i64(
            &conn,
            r#"SELECT count(*) FROM "metrics.health_projections""#
        ),
        2
    );
    assert_eq!(
        single_i64(
            &conn,
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' \
             AND name = 'metrics.health_projections'"
        ),
        1,
        "sqlite_master does not list the table under its unquoted name"
    );
    assert_eq!(
        single_i64(
            &conn,
            "SELECT count(*) FROM sqlite_master WHERE type = 'index' \
             AND name = 'metrics.health_projections_delete_after_id'"
        ),
        1,
        "sqlite_master does not list the index under its unquoted name"
    );

    conn.execute(r#"DELETE FROM "metrics.health_projections" WHERE id = 'a'"#)
        .expect("delete");
    conn.execute(r#"DROP TABLE "metrics.health_projections""#)
        .expect("drop");
    assert_eq!(
        single_i64(
            &conn,
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 'metrics.%'"
        ),
        0
    );
}

/// The product creates a projection table with `IF NOT EXISTS`, in one
/// multi-statement string, and runs it again on a table that may already
/// exist when a checkpoint's rows are installed
/// (`projection::install_from_staging`). The second run must find the dotted
/// table and index and do nothing.
#[test]
fn if_not_exists_finds_a_dotted_quoted_table() {
    let scratch = Scratch::new("quoted-dotted-table-if-not-exists");
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    let create = r#"CREATE TABLE IF NOT EXISTS "metrics.health_projections" (
             id TEXT PRIMARY KEY,
             delete_after INTEGER,
             body TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS "metrics.health_projections_delete_after_id"
             ON "metrics.health_projections" (delete_after, id)"#;
    conn.execute(create).expect("first create");
    conn.execute(create)
        .expect("second create must be a no-op, not 'already exists'");
    assert_eq!(
        single_i64(
            &conn,
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 'metrics.%'"
        ),
        2,
        "one table and one index"
    );
}

/// The schema is parsed again from `sqlite_master` when the db is reopened,
/// so the stored `CREATE` statements must parse too.
#[test]
fn a_dotted_quoted_table_survives_a_reopen() {
    let scratch = Scratch::new("quoted-dotted-table-reopen");
    {
        let conn = open_mvcc(&scratch.db_path()).expect("open");
        conn.execute(CREATE)
            .expect("create the table and its index");
        conn.execute(
            r#"INSERT INTO "metrics.health_projections" (id, delete_after, body)
               VALUES ('a', 10, 'first')"#,
        )
        .expect("insert");
    }
    let conn = open_mvcc(&scratch.db_path()).expect("reopen");
    assert_eq!(bodies(&conn), vec!["first".to_string()]);
}
