//! Must always be green. If anything here fails, this suite is rotten and no
//! `claim_*` result means anything until it is fixed.

use turso_conformance::{open_mvcc, Scratch};

/// The engine opens, MVCC turns on, and a table can be created and read back.
#[test]
fn engine_opens_with_mvcc() {
    let scratch = Scratch::new("smoke");
    let conn = open_mvcc(&scratch.db_path()).expect("open with mvcc");
    conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
        .expect("create table");
    conn.execute("INSERT INTO t (k, v) VALUES (1, 'a')")
        .expect("insert");

    let mut stmt = conn
        .query("SELECT v FROM t WHERE k = 1")
        .expect("query")
        .expect("statement");
    let mut seen = Vec::new();
    stmt.run_with_row_callback(|row| {
        let value: &turso_core::Value = row.get(0)?;
        seen.push(format!("{value:?}"));
        Ok(())
    })
    .expect("step rows");

    assert_eq!(seen.len(), 1, "expected exactly one row back, got {seen:?}");
}

/// `BEGIN CONCURRENT` is accepted at all. Turso gates it on MVCC and errors
/// otherwise, so this failing means `open_mvcc` stopped enabling MVCC — suite
/// rot, not a claim result.
#[test]
fn begin_concurrent_is_accepted() {
    let scratch = Scratch::new("smoke-concurrent");
    let conn = open_mvcc(&scratch.db_path()).expect("open with mvcc");
    conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
        .expect("create table");
    conn.execute("BEGIN CONCURRENT").expect(
        "BEGIN CONCURRENT rejected — turso only allows it with MVCC enabled, \
         so PRAGMA journal_mode = mvcc is not taking effect",
    );
    conn.execute("INSERT INTO t (k, v) VALUES (1, 'a')")
        .expect("insert inside concurrent tx");
    conn.execute("COMMIT").expect("commit concurrent tx");
}

/// The turso revision this suite tests must be the one the product uses.
///
/// The workspace pins turso by bare `git =` URL with no `rev`, and an excluded
/// crate resolves its own `Cargo.lock` independently — so without this check a
/// green suite can attest a property of a revision event-sorcerer does not
/// build against.
#[test]
fn turso_revision_matches_workspace() {
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let ours = read_turso_rev(&here.join("Cargo.lock"));
    let workspace = read_turso_rev(&here.parent().expect("repo root").join("Cargo.lock"));

    assert_eq!(
        ours, workspace,
        "turso revision drift: this suite tests {ours:?} but the workspace builds \
         against {workspace:?}. Any claim result here describes a revision the \
         product does not use. Re-resolve turso-conformance/Cargo.lock."
    );
}

fn read_turso_rev(lock: &std::path::Path) -> String {
    let text = std::fs::read_to_string(lock)
        .unwrap_or_else(|e| panic!("read {}: {e}", lock.display()));

    // Find the [[package]] block named turso_core and return its `source` line,
    // which carries the resolved git commit after the `#`.
    let mut in_turso_core = false;
    for line in text.lines() {
        let line = line.trim();
        if line == "[[package]]" {
            in_turso_core = false;
        } else if line == "name = \"turso_core\"" {
            in_turso_core = true;
        } else if in_turso_core {
            if let Some(rest) = line.strip_prefix("source = ") {
                let source = rest.trim_matches('"');
                return source
                    .rsplit_once('#')
                    .map(|(_, rev)| rev.to_string())
                    .unwrap_or_else(|| {
                        panic!("no resolved commit in turso_core source {source:?}")
                    });
            }
        }
    }
    panic!("no turso_core package found in {}", lock.display());
}
