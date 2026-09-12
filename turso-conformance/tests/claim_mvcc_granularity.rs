//! Claim 1: MVCC conflict detection is row-granular, not page- or table-granular.
//!
//! Two connections writing one table at the same time must both commit as long as
//! they touch different rows. Tracked in
//! `issues/issue-019f76f4-...-verify-mvcc-single-global-event-store.md`.
//!
//! Why this shape and not another: SQLite's own `BEGIN CONCURRENT` detects
//! conflicts at *database page* granularity, whose documented worst case is
//! monotonically-increasing-key appends into one table — every writer targets the
//! same rightmost B-tree leaf page, so they conflict unconditionally. A probe that
//! contended updates to rows far apart in the table would pass under page
//! granularity too and hand back a false green. So the keys here are deliberately
//! adjacent, and the writes are batched, matching the batch-commit policy
//! `apply_entries` is expected to grow.

use std::sync::Arc;
use turso_conformance::{is_write_write_conflict, open_mvcc, reopen_mvcc, Scratch};

type Conn = Arc<turso_core::Connection>;

fn setup(tag: &str) -> (Scratch, Conn, Conn) {
    let scratch = Scratch::new(tag);
    let path = scratch.db_path();
    let a = open_mvcc(&path).expect("open first connection");
    a.execute("CREATE TABLE events (k INTEGER PRIMARY KEY, payload TEXT)")
        .expect("create events table");
    let b = reopen_mvcc(&path).expect("open second connection");
    (scratch, a, b)
}

fn insert_batch(conn: &Conn, keys: impl IntoIterator<Item = i64>) -> turso_core::Result<()> {
    for k in keys {
        conn.execute(&format!(
            "INSERT INTO events (k, payload) VALUES ({k}, 'p{k}')"
        ))?;
    }
    Ok(())
}

/// Control. Two transactions writing the *same* row must conflict.
///
/// Without this, a green result on the claims below would be unfalsifiable: it
/// could equally mean the interleaving never actually overlapped and conflict
/// detection was never exercised at all.
#[test]
fn control_same_row_does_conflict() {
    let (_scratch, a, b) = setup("control-same-row");

    a.execute("BEGIN CONCURRENT").expect("a begin");
    b.execute("BEGIN CONCURRENT").expect("b begin");

    insert_batch(&a, [1]).expect("a insert");
    insert_batch(&b, [1]).expect("b insert");

    a.execute("COMMIT").expect("first committer wins");
    let second = b.execute("COMMIT");

    match second {
        Err(e) if is_write_write_conflict(&e) => {}
        Err(e) => panic!("expected WriteWriteConflict on the same row, got {e:?}"),
        Ok(()) => panic!(
            "both transactions wrote row k=1 and both committed — this probe is not \
             exercising conflict detection, so every other result in this file is \
             meaningless"
        ),
    }
}

/// Claim 1a — monotonic-key batched appends (the event store shape).
///
/// Informational: the shared per-group event store has exactly one
/// latency-sensitive writer (`apply()`), so the layout in
/// `docs/adr/0004-one-shared-event-store-table-per-group.md` holds either way.
/// Row granularity is what would additionally let TTL eviction run without
/// pausing appends.
#[test]
fn claim_1a_adjacent_key_appends_do_not_conflict() {
    let (_scratch, a, b) = setup("claim-1a");

    a.execute("BEGIN CONCURRENT").expect("a begin");
    b.execute("BEGIN CONCURRENT").expect("b begin");

    // Interleaved but disjoint, and adjacent: under page-granular detection these
    // all land on the same rightmost leaf page and must conflict.
    insert_batch(&a, [1, 3, 5, 7, 9]).expect("a batch");
    insert_batch(&b, [2, 4, 6, 8, 10]).expect("b batch");

    a.execute("COMMIT").expect("first committer wins");
    let second = b.execute("COMMIT");

    if let Err(e) = second {
        assert!(
            !is_write_write_conflict(&e),
            "conflict detection is coarser than row granularity: two batches of \
             disjoint, adjacent keys conflicted. Consequence: TTL eviction must \
             serialize behind apply() rather than running concurrently. See \
             issue-019f76f4 claim 1a."
        );
        panic!("unexpected error committing the second transaction: {e:?}");
    }
}

/// Claim 1b — concurrent upserts to one table, time-ordered keys.
///
/// The load-bearing case. Two External-tier projectors writing *different*
/// entities of the same projection type genuinely happen at once and cannot be
/// made to take turns without surrendering the reason that write path skips
/// consensus. uuidv7 entity ids are time-ordered, so a burst of newly-created
/// entities clusters on the rightmost leaf page — the page-granularity pathology,
/// on the hot path.
#[test]
fn claim_1b_concurrent_upserts_time_ordered_keys_do_not_conflict() {
    let (_scratch, a, b) = setup("claim-1b-ordered");

    // Pre-existing rows, so the writes below are genuine upsert-updates — the
    // shape a projection `PUT` takes against an entity that already exists.
    insert_batch(&a, 1..=10).expect("seed");

    a.execute("BEGIN CONCURRENT").expect("a begin");
    b.execute("BEGIN CONCURRENT").expect("b begin");

    upsert(&a, [1, 3, 5]).expect("a upserts");
    upsert(&b, [2, 4, 6]).expect("b upserts");

    a.execute("COMMIT").expect("first committer wins");
    let second = b.execute("COMMIT");

    if let Err(e) = second {
        assert!(
            !is_write_write_conflict(&e),
            "conflict detection is coarser than row granularity for concurrent \
             upserts to adjacent rows. Consequence: two External-tier projectors \
             writing different entities of the same projection type will \
             conflict-and-retry under load, capping that path's throughput. \
             Correctness is unaffected (PUT is an idempotent upsert) and no latency \
             bound is owed to a projector, but this is the optimization target in \
             issue-019f76f4 claim 1b."
        );
        panic!("unexpected error committing the second transaction: {e:?}");
    }
}

/// Claim 1b, scattered-key variant — entities spread across the table rather
/// than clustered at its end. Passing here while `claim_1b_..._time_ordered_keys`
/// fails is the exact signature of page-granular detection.
#[test]
fn claim_1b_concurrent_upserts_scattered_keys_do_not_conflict() {
    let (_scratch, a, b) = setup("claim-1b-scattered");

    insert_batch(&a, (0..40).map(|i| i * 1_000)).expect("seed");

    a.execute("BEGIN CONCURRENT").expect("a begin");
    b.execute("BEGIN CONCURRENT").expect("b begin");

    upsert(&a, [0, 10_000, 20_000]).expect("a upserts");
    upsert(&b, [5_000, 15_000, 25_000]).expect("b upserts");

    a.execute("COMMIT").expect("first committer wins");
    let second = b.execute("COMMIT");

    if let Err(e) = second {
        assert!(
            !is_write_write_conflict(&e),
            "conflict detection is coarser than row granularity even for widely \
             separated rows — table-granular, not merely page-granular. See \
             issue-019f76f4 claim 1b."
        );
        panic!("unexpected error committing the second transaction: {e:?}");
    }
}

fn upsert(conn: &Conn, keys: impl IntoIterator<Item = i64>) -> turso_core::Result<()> {
    for k in keys {
        conn.execute(&format!(
            "INSERT INTO events (k, payload) VALUES ({k}, 'upserted{k}') \
             ON CONFLICT(k) DO UPDATE SET payload = 'upserted{k}'"
        ))?;
    }
    Ok(())
}
