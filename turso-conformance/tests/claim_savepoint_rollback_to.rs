//! Claim 3: `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` work inside an open
//! transaction, under both `BEGIN` and `BEGIN CONCURRENT`.
//!
//! Blocking. `apply()` wraps a whole batch of RAFT entries in one `BEGIN` /
//! `COMMIT` (`event-sorcerer-sdk/src/storage/state_machine.rs`), and Gate 2 must
//! be able to reject one entry's bundle — an `es-atomic: true` rejection —
//! without discarding its batch-mates. The chosen mechanism is a savepoint per
//! entry, named from the entry's log index (`entry_{index}`, per **Bundle** in
//! `CONTEXT.md`: a bundle has an address, not an identity): `SAVEPOINT entry_7`
//! -> demux the parts -> `RELEASE` on success, or `ROLLBACK TO` + `RELEASE` on an
//! atomic rejection, then on to the next entry.
//!
//! The rejected alternative is one transaction per entry, which pays a commit per
//! entry where the batch pays one and breaks the property that `last_applied_log`
//! and the data it describes advance under a single outer commit. The fallback if
//! savepoints are missing is worse still: pre-decide every part's verdict before
//! any insert, which cannot express a verdict that depends on an earlier part's
//! effect in the same bundle (a part publishing into a topic an earlier part
//! created) — a case the design explicitly wants.
//!
//! Turso's `COMPAT.md` covers neither `SAVEPOINT` nor `ROLLBACK TO`, and nested
//! savepoints are parser-level simple but VDBE-level not, which is the profile of
//! a half-shipped feature — hence pinned rather than assumed. Both transaction
//! modes are probed: plain `BEGIN` is what `apply()` opens today, `BEGIN
//! CONCURRENT` is what the per-group storage layout depends on and the likelier
//! place for savepoints to be half-implemented. See
//! `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md`.
//!
//! Green as of turso `ff6103c3` (first green at `4b59a37f`). Three checks show
//! that turso is not accepting these statements and then ignoring them. One is
//! asserted by a test in this file: `BEGIN` is refused after `ROLLBACK TO`. The
//! other two were re-measured with temporary probes at both revs and are not
//! asserted here: an unknown savepoint name errors, and a second `RELEASE` of the
//! same savepoint errors. This file's job is therefore the second one ADR 0003
//! names — catching the property disappearing later — rather than an NQAF ask.

use std::sync::Arc;
use turso_conformance::{open_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

/// Plain `BEGIN` — the transaction `apply()` opens today.
const BEGIN: &str = "BEGIN";
/// `BEGIN CONCURRENT` — the MVCC mode the per-group event store layout assumes.
const BEGIN_CONCURRENT: &str = "BEGIN CONCURRENT";

fn setup(tag: &str) -> (Scratch, Conn) {
    let scratch = Scratch::new(tag);
    let conn = open_mvcc(&scratch.db_path()).expect("open");
    conn.execute("CREATE TABLE events (k INTEGER PRIMARY KEY, payload TEXT)")
        .expect("create events table");
    (scratch, conn)
}

/// One part of one bundle landing in the event store.
fn insert(conn: &Conn, k: i64) {
    conn.execute(&format!(
        "INSERT INTO events (k, payload) VALUES ({k}, 'p{k}')"
    ))
    .unwrap_or_else(|e| panic!("insert k={k}: {e:?}"));
}

/// Keys currently visible, ascending.
fn keys(conn: &Conn) -> Vec<i64> {
    let mut stmt = conn
        .query("SELECT k FROM events ORDER BY k")
        .expect("query")
        .expect("statement");
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        let value: &turso_core::Value = row.get(0)?;
        if let turso_core::Value::Numeric(turso_core::Numeric::Integer(n)) = value {
            out.push(*n);
        }
        Ok(())
    })
    .expect("step rows");
    out
}

/// Control. Without the `ROLLBACK TO`, the row written inside the savepoint
/// survives the commit.
///
/// Without this, a green claim 3a would be unfalsifiable: "row 2 is absent" could
/// equally mean the insert inside the savepoint never took effect at all, in
/// which case nothing about `ROLLBACK TO` was exercised.
#[test]
fn control_savepoint_without_rollback_keeps_the_row() {
    let (_scratch, conn) = setup("control-no-rollback");

    conn.execute(BEGIN).expect("begin");
    insert(&conn, 1);
    conn.execute("SAVEPOINT entry_7").expect("savepoint");
    insert(&conn, 2);
    conn.execute("RELEASE entry_7").expect("release");
    conn.execute("COMMIT").expect("commit");

    assert_eq!(
        keys(&conn),
        vec![1, 2],
        "a write inside a savepoint that was RELEASEd did not survive the commit — \
         this probe is not exercising ROLLBACK TO, so every other result in this \
         file is meaningless"
    );
}

/// Claim 3a — a nested savepoint unwinds only its own writes.
///
/// The Gate 2 demux loop in one line: an entry's parts are rolled back while its
/// batch-mates, written before and after under the same outer transaction, stay.
fn nested_savepoint_unwinds_only_its_own_writes(tag: &str, begin: &str) {
    let (_scratch, conn) = setup(tag);

    conn.execute(begin).expect("begin");
    insert(&conn, 1); // an earlier entry in the batch, already released
    conn.execute("SAVEPOINT entry_7").expect("savepoint entry_7");
    insert(&conn, 2); // the rejected entry's part
    conn.execute("ROLLBACK TO entry_7")
        .expect("ROLLBACK TO entry_7");
    conn.execute("RELEASE entry_7").expect("release entry_7");
    insert(&conn, 3); // a later entry in the same batch
    conn.execute("COMMIT").expect("commit");

    assert_eq!(
        keys(&conn),
        vec![1, 3],
        "ROLLBACK TO did not unwind exactly the savepoint's own writes under \
         `{begin}`. Consequence: an `es-atomic: true` bundle rejection cannot \
         unwind one entry without discarding its batch-mates, and Gate 2 falls \
         back to pre-deciding every part's verdict before any insert — which \
         cannot express a verdict depending on an earlier part's effect in the \
         same bundle. See issue-019f8c19."
    );
}

#[test]
fn claim_3a_nested_savepoint_unwinds_only_its_own_writes() {
    nested_savepoint_unwinds_only_its_own_writes("claim-3a", BEGIN);
}

#[test]
fn claim_3a_nested_savepoint_unwinds_only_its_own_writes_concurrent() {
    nested_savepoint_unwinds_only_its_own_writes("claim-3a-concurrent", BEGIN_CONCURRENT);
}

/// Claim 3b — the enclosing transaction survives `ROLLBACK TO`.
///
/// Distinct from 3a, and the property the whole mechanism rests on: if
/// `ROLLBACK TO` were implemented as a plain `ROLLBACK` it would end the batch
/// transaction outright, so the batch-mates written before the rejected entry
/// would vanish and `last_applied_log` would never advance. The subsequent insert
/// must therefore succeed *without* a new `BEGIN`, a nested `BEGIN` must still be
/// refused, and the `COMMIT` must have a transaction to commit.
#[test]
fn claim_3b_enclosing_transaction_survives_rollback_to() {
    let (_scratch, conn) = setup("claim-3b");

    conn.execute(BEGIN).expect("begin");
    insert(&conn, 1);
    conn.execute("SAVEPOINT entry_7").expect("savepoint entry_7");
    insert(&conn, 2);
    conn.execute("ROLLBACK TO entry_7")
        .expect("ROLLBACK TO entry_7");

    assert!(
        conn.execute(BEGIN).is_err(),
        "BEGIN was accepted after ROLLBACK TO, so the batch transaction is no \
         longer open — ROLLBACK TO ended it rather than unwinding to the \
         savepoint. Consequence: a rejected entry takes its batch-mates and the \
         `last_applied_log` advance with it. See issue-019f8c19."
    );

    conn.execute("RELEASE entry_7").expect("release entry_7");
    insert(&conn, 3);
    conn.execute("COMMIT")
        .expect("COMMIT after ROLLBACK TO — the batch transaction must still be open");

    assert_eq!(
        keys(&conn),
        vec![1, 3],
        "the batch transaction did not carry its surviving writes through to the \
         commit after a ROLLBACK TO. See issue-019f8c19."
    );
}

/// Claim 3c — `RELEASE` keeps the writes.
///
/// The success path of the demux loop. `RELEASE` must merge the savepoint's
/// writes into the enclosing transaction, not discard them.
#[test]
fn claim_3c_release_keeps_the_writes() {
    let (_scratch, conn) = setup("claim-3c");

    conn.execute(BEGIN).expect("begin");
    conn.execute("SAVEPOINT entry_7").expect("savepoint entry_7");
    insert(&conn, 2);
    conn.execute("RELEASE entry_7").expect("release entry_7");
    conn.execute("COMMIT").expect("commit");

    assert_eq!(
        keys(&conn),
        vec![2],
        "RELEASE discarded the savepoint's writes instead of merging them into \
         the enclosing transaction. Consequence: an accepted bundle writes \
         nothing. See issue-019f8c19."
    );
}

/// Claim 3d — `ROLLBACK TO` leaves the savepoint on the stack.
///
/// SQLite semantics: `ROLLBACK TO` unwinds but does not release, which is why the
/// demux loop issues `RELEASE` on *both* paths. If turso released implicitly, the
/// `RELEASE` on the rejection path would fail with an unknown-savepoint error and
/// abort the whole batch — turning a single bundle rejection into a state machine
/// failure.
#[test]
fn claim_3d_rollback_to_leaves_the_savepoint_on_the_stack() {
    let (_scratch, conn) = setup("claim-3d");

    conn.execute(BEGIN).expect("begin");
    conn.execute("SAVEPOINT entry_7").expect("savepoint entry_7");
    insert(&conn, 2);
    conn.execute("ROLLBACK TO entry_7")
        .expect("first ROLLBACK TO entry_7");
    insert(&conn, 3);
    conn.execute("ROLLBACK TO entry_7").expect(
        "second ROLLBACK TO entry_7 — ROLLBACK TO must not release the savepoint, \
         so the name is still valid. If it does release, the demux loop's \
         unconditional RELEASE after a rejection fails and aborts the batch",
    );
    conn.execute("RELEASE entry_7").expect(
        "RELEASE after ROLLBACK TO — required on the rejection path, since \
         ROLLBACK TO leaves the savepoint on the stack",
    );
    conn.execute("COMMIT").expect("commit");

    assert!(
        keys(&conn).is_empty(),
        "writes made after a ROLLBACK TO and unwound by a second ROLLBACK TO to \
         the same savepoint survived: {:?}. See issue-019f8c19.",
        keys(&conn)
    );
}

/// Claim 3e — sequential per-entry savepoints in one transaction.
///
/// The actual Gate 2 demux loop shape: one savepoint per RAFT entry, opened,
/// resolved and released in turn inside a single batch transaction, with one
/// entry rejected in the middle. This is the composition claims 3a–3d are
/// components of, and the one that would expose a savepoint stack that only
/// tolerates a single frame per transaction.
fn sequential_per_entry_savepoints(tag: &str, begin: &str) {
    let (_scratch, conn) = setup(tag);

    conn.execute(begin).expect("begin");

    conn.execute("SAVEPOINT entry_1").expect("savepoint entry_1");
    insert(&conn, 1);
    conn.execute("RELEASE entry_1").expect("release entry_1");

    conn.execute("SAVEPOINT entry_2").expect("savepoint entry_2");
    insert(&conn, 2);
    conn.execute("ROLLBACK TO entry_2")
        .expect("ROLLBACK TO entry_2");
    conn.execute("RELEASE entry_2").expect("release entry_2");

    conn.execute("SAVEPOINT entry_3").expect("savepoint entry_3");
    insert(&conn, 3);
    conn.execute("RELEASE entry_3").expect("release entry_3");

    conn.execute("COMMIT").expect("commit the batch");

    assert_eq!(
        keys(&conn),
        vec![1, 3],
        "a batch of three entries with the middle one atomically rejected did not \
         commit exactly entries 1 and 3 under `{begin}`. This is the Gate 2 demux \
         loop verbatim; without it, batched apply() cannot honour `es-atomic`. \
         See issue-019f8c19."
    );
}

#[test]
fn claim_3e_sequential_per_entry_savepoints() {
    sequential_per_entry_savepoints("claim-3e", BEGIN);
}

#[test]
fn claim_3e_sequential_per_entry_savepoints_concurrent() {
    sequential_per_entry_savepoints("claim-3e-concurrent", BEGIN_CONCURRENT);
}
