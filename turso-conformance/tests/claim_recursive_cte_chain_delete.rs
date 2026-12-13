//! Claim: a `WITH RECURSIVE` chain walk can drive a bounded, ordered `DELETE`.
//!
//! A chain purge (`docs/adr/0008-chain-purge.md`) evicts a whole causal chain: the root
//! event plus every event that links to it, transitively, under one link key.
//! It does so in chunks, so that one `apply()` on the serial applier never
//! deletes an unbounded number of rows. Each chunk is this one statement:
//!
//! ```sql
//! WITH RECURSIVE chain(id) AS (
//!   SELECT ?1
//!   UNION
//!   SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id
//!    WHERE e.link_key = ?2
//! )
//! DELETE FROM es_events WHERE id IN (
//!   SELECT id FROM es_events WHERE id IN (SELECT id FROM chain)
//!   ORDER BY log_index DESC, part DESC LIMIT ?3)
//! ```
//!
//! Turso's own `COMPAT.md` (the `WITH clause` row) still says that `WITH
//! RECURSIVE` is not supported, while its `CHANGELOG.md` lists `WITH RECURSIVE`
//! under 0.8.0 and the pinned revision carries `core/translate/recursive_cte.rs`.
//! The two documents disagree, so this file measures the pinned revision instead
//! of trusting either.
//!
//! What the statement must do, and what each test pins:
//!
//! - **Walk the whole chain**, not just the root's direct sources. The fixture is
//!   four levels deep.
//! - **Follow only `?2`**, in the source direction only. Events that reach the
//!   chain through `'logical'`, and an event that a chain member links *to*,
//!   must survive.
//! - **Terminate on cycles.** `UNION` (not `UNION ALL`) is what makes a self-link
//!   or a cycle harmless. The fixture has both.
//! - **Delete newest first, by `(log_index, part)`**, so that each chunk leaves the
//!   remaining chain connected and the root goes last. `A` and `B` share a
//!   `log_index`, and the chunk boundary falls between them, so `part` decides
//!   that chunk.
//! - **Cascade the edges** of every deleted event, and only those edges.
//!
//! ADR 0003 (`docs/adr/0003-turso-conformance-crate.md#every-claim-needs-a-control`)
//! requires a control that must fail. There is one per property that a broken
//! engine could fake:
//!
//! - `control_one_level_walk_takes_a_different_chunk`: a walk that stops after
//!   one level takes a different first chunk, so the claim's green means that
//!   turso really recursed.
//! - `control_ignoring_link_key_takes_the_logical_distractors`: a walk that
//!   ignores `link_key` takes the `'logical'` distractors first.
//! - `control_union_all_revisits_the_cycle`: without dedup the walk revisits the
//!   self-link and the cycle, so the fixture really does contain a loop that
//!   `UNION` has to cut.
//!
//! Every statement runs under a deadline, because a recursive CTE that ignores
//! `UNION` dedup on this fixture never terminates. On a hang the test process
//! exits with a message that names the statement.
//!
//! Every test runs twice: once on a WAL database, which is what
//! `event-sorcerer-sdk/src/storage/turso_db.rs open()` opens, and once with MVCC
//! on, which is what the other claims in this crate use.

use std::num::NonZero;
use std::path::Path;
use std::sync::{mpsc, Arc};
use std::time::Duration;
use turso_conformance::{open_mvcc, Scratch};
use turso_core::{Numeric, Value};

type Conn = Arc<turso_core::Connection>;

const PHYSICAL: &str = "physical";
const LOGICAL: &str = "logical";
const ROOT: &str = "R";
/// One chunk's bound, `?3`.
const CHUNK: i64 = 2;

/// The statement under test, verbatim: the text that `eaux-sql-builder` renders for
/// `event_store::chain_chunk`. The eaux repository's acceptance test
/// (`rust/sql/sql-builder/tests/inventory.rs`) covers this statement in its chain-delete case
/// (E56) and the count in its chain-count case (E54). This crate copies the text because it
/// cannot import it, so the copy is not pinned by that test. The builder quotes every
/// name, numbers the placeholders, and writes `AS` before an alias. When the revision
/// that `event-sorcerer-sdk/Cargo.toml` pins changes, compare this text with what the
/// builder renders.
const CHUNK_SQL: &str = r#"WITH RECURSIVE "chain"("id") AS (SELECT ?1 UNION SELECT "e"."source_id" FROM "es_link_edges" AS "e" JOIN "chain" AS "c" ON "e"."target_id" = "c"."id" WHERE "e"."link_key" = ?2) DELETE FROM "es_events" WHERE "id" IN (SELECT "id" FROM "es_events" WHERE "id" IN (SELECT "id" FROM "chain") AND "deleted_by" IS NULL ORDER BY "log_index" DESC, "part" DESC LIMIT ?3)"#;

/// The companion query: how many chain members are still stored and live. It counts
/// stored events rather than `chain` rows, because the seed `SELECT ?1` puts the
/// root into `chain` even after the root is deleted. The text that the builder renders for
/// `event_store::chain_count`, which the acceptance test's chain-count case (E54) also covers;
/// copied here because this crate cannot import it.
const COUNT_SQL: &str = r#"WITH RECURSIVE "chain"("id") AS (SELECT ?1 UNION SELECT "e"."source_id" FROM "es_link_edges" AS "e" JOIN "chain" AS "c" ON "e"."target_id" = "c"."id" WHERE "e"."link_key" = ?2) SELECT count(*) FROM "es_events" WHERE "id" IN (SELECT "id" FROM "chain") AND "deleted_by" IS NULL"#;

/// Control only: the chunk with the recursion replaced by a single level.
const ONE_LEVEL_CHUNK_SQL: &str = "\
    WITH chain(id) AS ( \
      SELECT ?1 \
      UNION \
      SELECT e.source_id FROM es_link_edges e WHERE e.target_id = ?1 AND e.link_key = ?2 \
    ) \
    DELETE FROM es_events WHERE id IN ( \
      SELECT id FROM es_events WHERE id IN (SELECT id FROM chain) \
      ORDER BY log_index DESC, part DESC LIMIT ?3)";

/// Control only: the chunk without the `link_key` filter. `?2` is still bound,
/// so it appears in a predicate that is always true.
const ANY_KEY_CHUNK_SQL: &str = "\
    WITH RECURSIVE chain(id) AS ( \
      SELECT ?1 \
      UNION \
      SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id \
       WHERE ?2 IS NOT NULL \
    ) \
    DELETE FROM es_events WHERE id IN ( \
      SELECT id FROM es_events WHERE id IN (SELECT id FROM chain) \
      ORDER BY log_index DESC, part DESC LIMIT ?3)";

/// Control only: the walk with `UNION ALL` and a depth bound, so that it
/// terminates even though it does not deduplicate. `?3` is the depth bound.
const UNION_ALL_COUNT_SQL: &str = "\
    WITH RECURSIVE chain(id, depth) AS ( \
      SELECT ?1, 0 \
      UNION ALL \
      SELECT e.source_id, c.depth + 1 FROM es_link_edges e JOIN chain c ON e.target_id = c.id \
       WHERE e.link_key = ?2 AND c.depth < ?3 \
    ) \
    SELECT count(*) FROM chain";

/// Every event, as `(id, log_index, part)`.
///
/// The chain under `'physical'` from `R` is `R, A, B, C, D, E, F, G`. The rest
/// are distractors that must survive every chunk:
///
/// - `X` and `Y` are the newest events in the store. Both reach the chain only
///   through `'logical'` edges, so a walk that ignores `link_key` deletes them
///   first.
/// - `Z` is the oldest event. A chain member links *to* it, so a walk that runs
///   in the target direction picks it up.
/// - `U` and `U1` form an unrelated `'physical'` chain. Chain member `D`
///   links to `U` through `'logical'`.
const EVENTS: [(&str, i64, i64); 13] = [
    ("Z", 0, 5),
    ("R", 1, 0),
    ("A", 2, 0),
    ("B", 2, 1),
    ("C", 3, 0),
    ("D", 4, 0),
    ("E", 5, 0),
    ("F", 6, 0),
    ("G", 7, 0),
    ("X", 8, 0),
    ("Y", 9, 0),
    ("U", 10, 0),
    ("U1", 11, 0),
];

/// Every edge, as `(link_key, target_id, source_id)`: "source links to target".
const EDGES: [(&str, &str, &str); 14] = [
    // The chain: a four-level tree under R.
    (PHYSICAL, "R", "A"),
    (PHYSICAL, "R", "B"),
    (PHYSICAL, "A", "C"),
    (PHYSICAL, "A", "D"),
    (PHYSICAL, "B", "E"),
    (PHYSICAL, "D", "F"),
    (PHYSICAL, "E", "G"),
    // A self-link on a chain member.
    (PHYSICAL, "F", "F"),
    // A cycle back to the root: R links to G, which is already in the chain.
    (PHYSICAL, "G", "R"),
    // A chain member links to an event outside the chain.
    (PHYSICAL, "Z", "C"),
    // Logical-only links into the chain, and out of it.
    (LOGICAL, "C", "X"),
    (LOGICAL, "A", "Y"),
    (LOGICAL, "U", "D"),
    // The unrelated chain.
    (PHYSICAL, "U", "U1"),
];

/// The chain's members, newest first by `(log_index, part)`.
const CHAIN_NEWEST_FIRST: [&str; 8] = ["G", "F", "E", "D", "C", "B", "A", "R"];

/// What each successive chunk of `CHUNK` must remove, sorted by id.
const EXPECTED_CHUNKS: [[&str; 2]; 4] = [["F", "G"], ["D", "E"], ["B", "C"], ["A", "R"]];

/// What the one-level walk removes first: the root's direct sources `A` and `B`
/// are the newest of `{R, A, B}`.
const ONE_LEVEL_FIRST_CHUNK: [&str; 2] = ["A", "B"];

/// What a walk that ignores `link_key` removes first: `X` and `Y` are the newest
/// events that it reaches.
const ANY_KEY_FIRST_CHUNK: [&str; 2] = ["X", "Y"];

/// The depth bound for the `UNION ALL` control.
const UNION_ALL_DEPTH: i64 = 12;
/// The number of chain members the deduplicated walk visits.
const CHAIN_LEN: i64 = CHAIN_NEWEST_FIRST.len() as i64;

/// How long one statement may run before the test treats it as a hang.
const DEADLINE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug)]
enum Mode {
    Wal,
    Mvcc,
}

/// Opens the file the way `event-sorcerer-sdk/src/storage/turso_db.rs open()`
/// does, minus its orphan-WAL policy: a plain WAL database.
fn open_wal(path: &Path) -> turso_core::Result<Conn> {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new()?);
    let db = turso_core::Database::open(
        io,
        path.to_str().expect("utf8 path"),
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
    )?;
    db.connect()
}

/// A faithful subset of `init_statements` in
/// `event-sorcerer-sdk/src/storage/event_store.rs`: the columns that the chunk
/// reads, both `es_events` indexes, and `es_link_edges` exactly as production
/// declares it.
fn setup(tag: &str, mode: Mode) -> (Scratch, Conn) {
    let scratch = Scratch::new(&format!("{tag}-{mode:?}"));
    let conn = match mode {
        Mode::Wal => open_wal(&scratch.db_path()),
        Mode::Mvcc => open_mvcc(&scratch.db_path()),
    }
    .expect("open");
    conn.execute("PRAGMA foreign_keys = ON")
        .expect("enable foreign keys");
    for sql in [
        "CREATE TABLE es_events ( \
             id TEXT PRIMARY KEY, \
             log_index INTEGER NOT NULL, \
             part INTEGER NOT NULL, \
             topic TEXT NOT NULL, \
             delete_after INTEGER, \
             deleted_by TEXT)",
        "CREATE INDEX es_events_topic_log_index ON es_events (topic, log_index)",
        "CREATE INDEX es_events_delete_after_id ON es_events (delete_after, id)",
        "CREATE TABLE es_link_edges ( \
             link_key TEXT NOT NULL, \
             target_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE, \
             source_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE, \
             PRIMARY KEY (target_id, link_key, source_id))",
        "CREATE INDEX es_link_edges_source_id ON es_link_edges (source_id)",
    ] {
        conn.execute(sql)
            .unwrap_or_else(|e| panic!("schema `{sql}`: {e:?}"));
    }
    for (id, log_index, part) in EVENTS {
        conn.execute(format!(
            "INSERT INTO es_events (id, log_index, part, topic, delete_after) \
             VALUES ('{id}', {log_index}, {part}, 't', NULL)"
        ))
        .unwrap_or_else(|e| panic!("insert event {id}: {e:?}"));
    }
    for (key, target, source) in EDGES {
        conn.execute(format!(
            "INSERT INTO es_link_edges (link_key, target_id, source_id) \
             VALUES ('{key}', '{target}', '{source}')"
        ))
        .unwrap_or_else(|e| panic!("insert edge {key} {target}<-{source}: {e:?}"));
    }
    assert_eq!(event_ids(&conn).len(), EVENTS.len(), "fixture events");
    assert_eq!(edges(&conn).len(), EDGES.len(), "fixture edges");
    (scratch, conn)
}

/// Runs `f`, and exits the whole test process if it takes longer than
/// `DEADLINE`. A plain timeout cannot stop a statement that loops inside
/// `step()`, and a hang would otherwise leave the suite stuck with no result.
fn with_deadline<T>(what: &str, f: impl FnOnce() -> T) -> T {
    let (done, wait) = mpsc::channel::<()>();
    let what = what.to_owned();
    let watchdog = std::thread::spawn(move || {
        if let Err(mpsc::RecvTimeoutError::Timeout) = wait.recv_timeout(DEADLINE) {
            eprintln!(
                "HANG: `{what}` did not finish within {DEADLINE:?}. A recursive CTE \
                 that does not deduplicate under UNION never terminates on this \
                 fixture, which has a self-link and a cycle."
            );
            std::process::exit(101);
        }
    });
    let out = f();
    let _ = done.send(());
    let _ = watchdog.join();
    out
}

fn text(s: &str) -> Value {
    Value::from_text(s.to_owned())
}

fn int(n: i64) -> Value {
    Value::Numeric(Numeric::Integer(n))
}

fn prepare_bound(conn: &Conn, sql: &str, params: &[Value]) -> turso_core::Result<turso_core::Statement> {
    let mut stmt = conn.prepare(sql)?;
    for (i, value) in params.iter().enumerate() {
        stmt.bind_at(NonZero::new(i + 1).expect("nonzero"), value.clone())?;
    }
    Ok(stmt)
}

/// Runs a statement with bound parameters and ignores its rows.
fn execute(conn: &Conn, sql: &str, params: &[Value]) -> turso_core::Result<()> {
    with_deadline(sql, || prepare_bound(conn, sql, params)?.run_ignore_rows())
}

/// Runs a single-integer query with bound parameters.
fn query_int(conn: &Conn, sql: &str, params: &[Value]) -> turso_core::Result<i64> {
    with_deadline(sql, || {
        let mut stmt = prepare_bound(conn, sql, params)?;
        let mut out = None;
        stmt.run_with_row_callback(|row| {
            if let Value::Numeric(Numeric::Integer(n)) = row.get::<&Value>(0)? {
                out = Some(*n);
            }
            Ok(())
        })?;
        Ok(out.expect("query returned no integer row"))
    })
}

/// Every stored event id, ascending.
fn event_ids(conn: &Conn) -> Vec<String> {
    let mut stmt = conn
        .query("SELECT id FROM es_events ORDER BY id")
        .expect("query event ids")
        .expect("statement");
    let mut ids = Vec::new();
    stmt.run_with_row_callback(|row| {
        ids.push(row.get::<&Value>(0)?.to_string());
        Ok(())
    })
    .expect("step event ids");
    ids
}

/// Every stored edge, sorted.
fn edges(conn: &Conn) -> Vec<(String, String, String)> {
    let mut stmt = conn
        .query("SELECT link_key, target_id, source_id FROM es_link_edges ORDER BY 1, 2, 3")
        .expect("query edges")
        .expect("statement");
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push((
            row.get::<&Value>(0)?.to_string(),
            row.get::<&Value>(1)?.to_string(),
            row.get::<&Value>(2)?.to_string(),
        ));
        Ok(())
    })
    .expect("step edges");
    out
}

/// The edges that should remain when exactly `alive` events are stored: every
/// fixture edge whose two ends are both alive.
fn expected_edges(alive: &[String]) -> Vec<(String, String, String)> {
    let mut out: Vec<_> = EDGES
        .iter()
        .filter(|(_, t, s)| alive.iter().any(|a| a == t) && alive.iter().any(|a| a == s))
        .map(|(k, t, s)| (k.to_string(), t.to_string(), s.to_string()))
        .collect();
    out.sort();
    out
}

fn sorted(ids: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = ids.iter().map(|s| s.to_string()).collect();
    out.sort();
    out
}

/// Runs one chunk statement and returns the removed ids, sorted.
fn run_chunk(conn: &Conn, sql: &str) -> turso_core::Result<Vec<String>> {
    let before = event_ids(conn);
    execute(conn, sql, &[text(ROOT), text(PHYSICAL), int(CHUNK)])?;
    let after = event_ids(conn);
    Ok(before.into_iter().filter(|id| !after.contains(id)).collect())
}

fn remaining_chain_count(conn: &Conn) -> i64 {
    query_int(conn, COUNT_SQL, &[text(ROOT), text(PHYSICAL)])
        .unwrap_or_else(|e| panic!("companion count query failed: {e:?}"))
}

/// The claim: repeated chunks remove exactly the newest remaining chain members,
/// leave the distractors alone, cascade the edges, delete the root last, and
/// then go quiet. The companion count agrees every round.
fn claim_chunks_walk_the_chain(mode: Mode) {
    let (_scratch, conn) = setup("recursive-chain", mode);
    let distractors: Vec<String> = EVENTS
        .iter()
        .map(|(id, _, _)| id.to_string())
        .filter(|id| !CHAIN_NEWEST_FIRST.contains(&id.as_str()))
        .collect();

    let mut remaining = CHAIN_LEN;
    for (round, expected) in EXPECTED_CHUNKS.iter().enumerate() {
        assert_eq!(
            remaining_chain_count(&conn),
            remaining,
            "{mode:?} round {round}: the companion count disagrees with the chain \
             members still stored"
        );

        let removed = run_chunk(&conn, CHUNK_SQL).unwrap_or_else(|e| {
            panic!(
                "{mode:?} round {round}: turso refused or failed the recursive chunk \
                 statement: {e:?}"
            )
        });
        assert_eq!(
            removed,
            sorted(expected),
            "{mode:?} round {round}: the chunk removed {removed:?}, expected the \
             {CHUNK} newest remaining chain members {expected:?} by (log_index DESC, \
             part DESC)"
        );
        if removed.iter().any(|id| id == ROOT) {
            assert_eq!(
                round,
                EXPECTED_CHUNKS.len() - 1,
                "{mode:?}: the root was deleted before the rest of its chain"
            );
        }
        remaining -= removed.len() as i64;

        let alive = event_ids(&conn);
        for id in &distractors {
            assert!(
                alive.contains(id),
                "{mode:?} round {round}: distractor {id} was deleted"
            );
        }
        assert_eq!(
            edges(&conn),
            expected_edges(&alive),
            "{mode:?} round {round}: es_link_edges should hold exactly the edges \
             whose two ends are still stored; ON DELETE CASCADE removed too much \
             or too little"
        );
    }

    assert_eq!(remaining_chain_count(&conn), 0, "{mode:?}: chain count after the last chunk");
    for extra in 0..2 {
        let removed = run_chunk(&conn, CHUNK_SQL)
            .unwrap_or_else(|e| panic!("{mode:?}: post-convergence chunk {extra} failed: {e:?}"));
        assert!(
            removed.is_empty(),
            "{mode:?}: chunk {extra} after the chain was empty still removed {removed:?}"
        );
    }
    assert_eq!(
        event_ids(&conn),
        sorted(&distractors.iter().map(String::as_str).collect::<Vec<_>>()),
        "{mode:?}: only the distractors should survive"
    );
}

#[test]
fn claim_recursive_chunks_walk_the_chain_wal() {
    claim_chunks_walk_the_chain(Mode::Wal);
}

#[test]
fn claim_recursive_chunks_walk_the_chain_mvcc() {
    claim_chunks_walk_the_chain(Mode::Mvcc);
}

/// The control for recursion. A walk that stops after one level takes `A` and `B`
/// first instead of `F` and `G`. If this ever matches the claim's first chunk,
/// the fixture no longer tells a recursive walk from a one-level walk, and the
/// claim's green means nothing.
fn control_one_level(mode: Mode) {
    let (_scratch, conn) = setup("control-one-level", mode);
    let removed = run_chunk(&conn, ONE_LEVEL_CHUNK_SQL)
        .unwrap_or_else(|e| panic!("{mode:?}: one-level control statement failed: {e:?}"));
    assert_eq!(removed, sorted(&ONE_LEVEL_FIRST_CHUNK), "{mode:?}");
    assert_ne!(removed, sorted(&EXPECTED_CHUNKS[0]), "{mode:?}");
}

#[test]
fn control_one_level_walk_takes_a_different_chunk_wal() {
    control_one_level(Mode::Wal);
}

#[test]
fn control_one_level_walk_takes_a_different_chunk_mvcc() {
    control_one_level(Mode::Mvcc);
}

/// The control for the `link_key` filter. A walk that follows every key reaches
/// `X` and `Y` through `'logical'` and, since they are newer than every chain
/// member, deletes them first.
fn control_any_key(mode: Mode) {
    let (_scratch, conn) = setup("control-any-key", mode);
    let removed = run_chunk(&conn, ANY_KEY_CHUNK_SQL)
        .unwrap_or_else(|e| panic!("{mode:?}: any-key control statement failed: {e:?}"));
    assert_eq!(removed, sorted(&ANY_KEY_FIRST_CHUNK), "{mode:?}");
}

#[test]
fn control_ignoring_link_key_takes_the_logical_distractors_wal() {
    control_any_key(Mode::Wal);
}

#[test]
fn control_ignoring_link_key_takes_the_logical_distractors_mvcc() {
    control_any_key(Mode::Mvcc);
}

/// The control for dedup. With `UNION ALL` and a depth bound, the walk revisits
/// `F` through its self-link and `R` through the `G -> R` cycle on every level,
/// so it yields more rows than the chain has members. If this ever equals
/// `CHAIN_LEN`, the fixture has lost its loops and the claim no longer shows that
/// `UNION` cuts them.
fn control_union_all(mode: Mode) {
    let (_scratch, conn) = setup("control-union-all", mode);
    let rows = query_int(
        &conn,
        UNION_ALL_COUNT_SQL,
        &[text(ROOT), text(PHYSICAL), int(UNION_ALL_DEPTH)],
    )
    .unwrap_or_else(|e| panic!("{mode:?}: UNION ALL control statement failed: {e:?}"));
    assert!(
        rows > CHAIN_LEN,
        "{mode:?}: a depth-{UNION_ALL_DEPTH} UNION ALL walk yielded {rows} rows, \
         expected more than the {CHAIN_LEN} distinct chain members"
    );
}

#[test]
fn control_union_all_revisits_the_cycle_wal() {
    control_union_all(Mode::Wal);
}

#[test]
fn control_union_all_revisits_the_cycle_mvcc() {
    control_union_all(Mode::Mvcc);
}
