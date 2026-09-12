//! Claim 2: `FOREIGN KEY ... ON DELETE CASCADE` actually cascades.
//!
//! Blocking. `link_edges (link_key, target_id, source_id)` declares two FK
//! columns, each `ON DELETE CASCADE` against the global per-group event store, so
//! reverse-link rows clean up natively whether the source or the target event is
//! evicted first. That is what let per-event `delete-after` retire the custom
//! `AFTER DELETE` trigger entirely — there is no graceful degradation here, only a
//! return to the trigger.
//!
//! Turso's `COMPAT.md` confirms general `FOREIGN KEY` / `PRAGMA foreign_keys`
//! support but not the cascade *action*, which is why this is pinned rather than
//! assumed. See `issues/issue-019f6bef-...-global-per-group-event-store.md`.

use std::sync::Arc;
use turso_conformance::{open_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

fn setup(tag: &str) -> (Scratch, Conn) {
    let scratch = Scratch::new(tag);
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    conn.execute("PRAGMA foreign_keys = ON")
        .expect("enable foreign keys");
    conn.execute("CREATE TABLE events (id TEXT PRIMARY KEY, payload TEXT)")
        .expect("create events");
    conn.execute(
        "CREATE TABLE link_edges (
             link_key  TEXT NOT NULL,
             target_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
             source_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
             PRIMARY KEY (link_key, target_id, source_id)
         )",
    )
    .expect("create link_edges");
    (scratch, conn)
}

fn seed_edge(conn: &Conn) {
    conn.execute("INSERT INTO events (id, payload) VALUES ('A', 'caused')")
        .expect("insert A");
    conn.execute("INSERT INTO events (id, payload) VALUES ('C', 'causing')")
        .expect("insert C");
    // "C points at A via physical."
    conn.execute(
        "INSERT INTO link_edges (link_key, target_id, source_id) \
         VALUES ('physical', 'A', 'C')",
    )
    .expect("insert edge");
    assert_eq!(count_edges(conn), 1, "edge should exist before deletion");
}

fn count_edges(conn: &Conn) -> i64 {
    let mut stmt = conn
        .query("SELECT COUNT(*) FROM link_edges")
        .expect("query")
        .expect("statement");
    let mut out = None;
    stmt.run_with_row_callback(|row| {
        let value: &turso_core::Value = row.get(0)?;
        if let turso_core::Value::Numeric(turso_core::Numeric::Integer(n)) = value {
            out = Some(*n);
        }
        Ok(())
    })
    .expect("step count");
    out.expect("COUNT(*) returned no row")
}

/// Evicting the *target* event cascades the edge away.
#[test]
fn claim_2_cascade_fires_on_target_delete() {
    let (_scratch, conn) = setup("cascade-target");
    seed_edge(&conn);

    conn.execute("DELETE FROM events WHERE id = 'A'")
        .expect("delete target event");

    assert_eq!(
        count_edges(&conn),
        0,
        "ON DELETE CASCADE did not fire when the target event was deleted. \
         link_edges cleanup has no fallback but the retired custom AFTER DELETE \
         trigger — see issue-019f76f4 claim 2."
    );
}

/// Evicting the *source* event cascades the edge away too. Both directions
/// matter: TTL eviction has no ordering guarantee about which of a linked pair
/// expires first.
#[test]
fn claim_2_cascade_fires_on_source_delete() {
    let (_scratch, conn) = setup("cascade-source");
    seed_edge(&conn);

    conn.execute("DELETE FROM events WHERE id = 'C'")
        .expect("delete source event");

    assert_eq!(
        count_edges(&conn),
        0,
        "ON DELETE CASCADE did not fire when the source event was deleted. \
         Both FK columns must cascade, since eviction order between a linked pair \
         is not guaranteed — see issue-019f76f4 claim 2."
    );
}
