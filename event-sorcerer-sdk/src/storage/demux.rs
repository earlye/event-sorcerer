//! Gate 2 — the apply-time half of bundle validation, and the demux that lands
//! a bundle's parts in the event store.
//!
//! Gate 1 (`bundle::validate`) runs on the leader before the entry is proposed
//! and settles everything decidable from the bytes alone. Gate 2 runs here, on
//! every member, inside `apply()`, and settles what Gate 1 could not: whether an
//! `es-id` has already landed, and whether a part survives a topic, authz or
//! plugin verdict. Those cannot be settled at Gate 1 because another entry can
//! commit between the leader's check and the apply — but they are perfectly
//! deterministic here, because everything they read is apply-visible state.
//!
//! The rule tying the gates together: **Gate 2 must never fail for anything
//! Gate 1 could have caught.** Gate 1 keeps the log clean; Gate 2 stays
//! deterministic.
//!
//! # Why nothing here returns an input error
//!
//! Once an entry commits, every member must apply it forever, including members
//! that join later and replay it. So `apply()` must map every possible input to
//! a defined outcome. *Reject* is a fine outcome — a deterministic rejection is
//! not a poison pill, since every member independently decides "no" and moves
//! on. The poison pill is an `apply()` that errors or panics. Every problem
//! derived from the entry's own bytes therefore becomes an [`Outcome::Rejected`]
//! rather than an `Err`; the only errors that escape are member-local storage
//! faults, which say this member is broken rather than that this entry is bad.

use std::sync::Arc;

use turso_core::{Connection, LimboError};

use crate::bundle::{self, validate, Bundle, Part};
use crate::storage::event_store::{self, StoredEvent};
use crate::ttl;
use crate::types::{Outcome, PartOutcome};

/// Demux one bundle into the event store, returning what became of each part.
///
/// Wraps the whole bundle in a savepoint named for the entry's address
/// (`entry_{index}` — a bundle has an address, not an identity), so an
/// `es-atomic: true` rejection can unwind this entry without discarding its
/// batch-mates: `apply()` wraps a whole batch of entries in one transaction.
/// `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` are pinned by
/// `turso-conformance/tests/claim_savepoint_rollback_to.rs`.
pub fn apply_bundle(
    conn: &Arc<Connection>,
    log_index: u64,
    message: &[u8],
) -> Result<Vec<PartOutcome>, LimboError> {
    let bundle = match bundle::decode(message) {
        Ok(bundle) => bundle,
        // Gate 1 parsed this same message before proposing it, so reaching here
        // means the log holds something Gate 1 never saw. Rejecting says so
        // identically on every member.
        Err(e) => return Ok(reject_all(1, format!("malformed bundle: {e}"))),
    };

    // Re-derived rather than trusted: `structural_checks` is deliberately the
    // subset of Gate 1 that holds on the *stamped* bytes, so re-running it here
    // can only reproduce Gate 1's verdict, never invent a new one. It is public
    // for exactly this call.
    let structural = validate::structural_checks(&bundle);
    if !structural.is_empty() {
        let report = validate::RejectionReport::new(structural);
        return Ok(reject_all(bundle.parts.len(), report.to_string()));
    }

    let ingested_at = match outer_millis(&bundle, bundle::ES_INGESTED_AT) {
        Ok(Some(at)) => at,
        Ok(None) => {
            return Ok(reject_all(
                bundle.parts.len(),
                format!("{} is missing", bundle::ES_INGESTED_AT),
            ))
        }
        Err(reason) => return Ok(reject_all(bundle.parts.len(), reason)),
    };
    let governing_ttl = match outer_millis(&bundle, bundle::ES_GOVERNING_TTL) {
        Ok(ttl) => ttl,
        Err(reason) => return Ok(reject_all(bundle.parts.len(), reason)),
    };

    let savepoint = format!("entry_{log_index}");
    conn.execute(format!("SAVEPOINT {savepoint}"))?;

    let atomic = bundle.is_atomic();
    let mut outcomes = Vec::with_capacity(bundle.parts.len());
    let mut first_rejection = None;
    for (index, part) in bundle.parts.into_iter().enumerate() {
        let outcome = apply_part(conn, log_index, index, part, ingested_at, governing_ttl)?;
        if let Outcome::Rejected(reason) = &outcome {
            first_rejection.get_or_insert((index, reason.clone()));
        }
        outcomes.push(PartOutcome {
            part: index as u32,
            outcome,
        });
    }

    // `es-atomic` governs exactly one failure class, and only part-scoped
    // verdicts within it. A dedup conflict is never a failure in either mode —
    // 99 inserts and one no-op is one transaction — which is why `Duplicate`
    // does not reach here.
    match first_rejection {
        Some((index, reason)) if atomic => {
            conn.execute(format!("ROLLBACK TO {savepoint}"))?;
            conn.execute(format!("RELEASE {savepoint}"))?;
            Ok(rolled_back(outcomes, index, &reason))
        }
        _ => {
            conn.execute(format!("RELEASE {savepoint}"))?;
            Ok(outcomes)
        }
    }
}

/// One part's verdict, and its effect.
fn apply_part(
    conn: &Arc<Connection>,
    log_index: u64,
    index: usize,
    part: Part<'_>,
    ingested_at: i64,
    governing_ttl: Option<i64>,
) -> Result<Outcome, LimboError> {
    // Present and non-empty: `structural_checks` already required it.
    let kind = part.headers.get(bundle::ES_EVENT_KIND).unwrap_or_default();

    // A TTL chunk is an ordinary event whose handler fires a local action rather
    // than storing a row — the log-anchored convention
    // (`docs/adr/0005-log-driven-ttl-eviction.md`). It is not itself retained:
    // storing it would subject the evictor to its own eviction, and a chunk is
    // convergent rather than idempotent, so nothing needs to replay it.
    if kind == ttl::EVENTS_TTL_CHUNK {
        return run_chunk(
            conn,
            &part,
            event_store::EVENTS_TABLE.to_string(),
            ingested_at,
        );
    }
    if kind == ttl::PROJECTION_ENTRY_TTL_CHUNK {
        let body = match ttl::TtlChunkBody::decode(&part.body) {
            Ok(body) => body,
            Err(e) => return Ok(Outcome::Rejected(e)),
        };
        let Some(projection_type) = body.projection_type.as_deref() else {
            return Ok(Outcome::Rejected(format!(
                "{} needs a projection_type",
                ttl::PROJECTION_ENTRY_TTL_CHUNK
            )));
        };
        let table = ttl::projection_table(projection_type);
        return run_chunk(conn, &part, table, ingested_at);
    }

    store_event(conn, log_index, index, part, ingested_at, governing_ttl)
}

/// Land one part in the event store.
///
/// A part decoded from the log entry borrows its body from that entry, so `into_owned` copies
/// the body here, once, into the `Vec` that turso's `Value::Blob` requires. This is the only
/// copy of the body in our code on the apply path; turso copies the bound blob again internally
/// (see `issue-01a210ce-5a8a-...-turso-op-variable-clones-params.md` in earlye/nqaf).
fn store_event(
    conn: &Arc<Connection>,
    log_index: u64,
    index: usize,
    part: Part<'_>,
    ingested_at: i64,
    governing_ttl: Option<i64>,
) -> Result<Outcome, LimboError> {
    let event_kind = part
        .headers
        .get(bundle::ES_EVENT_KIND)
        .unwrap_or_default()
        .to_string();
    let id = part
        .headers
        .get(bundle::ES_ID)
        .unwrap_or_default()
        .to_string();
    let topic = part
        .headers
        .get(bundle::ES_TOPIC)
        .unwrap_or_default()
        .to_string();

    // Dedup is read-then-insert rather than inferred from a rows-changed count,
    // so the outcome is decided by apply-visible state rather than by an engine
    // statistic. The insert still spells `ON CONFLICT DO NOTHING`, so a
    // conflict can never abort the transaction its bundle-mates are landing in.
    if event_store::contains(conn, &id)? {
        return Ok(Outcome::Duplicate);
    }

    // Rejected rather than folded into `None`, which would mean "asked for nothing" and so
    // silently grant the *longest* retention the group allows. Gate 1 rejects an unparseable
    // `es-ttl` for that exact reason, and re-running `structural_checks` above means this cannot
    // fire today — but the two must not be able to drift into disagreeing about it.
    let requested_ttl = match part.headers.get(bundle::ES_TTL) {
        None => None,
        Some(value) => match value.trim().parse::<i64>() {
            Ok(ttl @ 0..=validate::MAX_TTL_MILLIS) => Some(ttl),
            _ => {
                return Ok(Outcome::Rejected(format!(
                    "{} must be a non-negative integer of milliseconds, got {value:?}",
                    bundle::ES_TTL
                )))
            }
        },
    };
    // Saturating, because this is the one arithmetic expression in `apply()` that combines a
    // leader stamp with a client-supplied duration. `i64::MAX` passes Gate 1's non-negative
    // check, and a plain `+` would panic under `overflow-checks` — an `apply()` panic is the
    // poison pill this whole module is shaped to avoid — or wrap in release, so that two members
    // built with different profiles would disagree about whether the entry applies at all.
    // Saturating means "as good as never", which is what asking for a near-infinite TTL meant.
    let delete_after =
        effective_ttl(requested_ttl, governing_ttl).map(|ttl| ingested_at.saturating_add(ttl));

    // Not `unwrap_or_default()`: an empty blob satisfies `headers BLOB NOT NULL`, so the event
    // would land, report `Applied`, and permanently carry no headers — and since `apply()` no
    // longer retains the raw message, this blob is the only surviving copy of the part's
    // `es-links`, `es-positions` and content type once the log compacts past the entry.
    let headers = match serde_json::to_vec(&part.headers) {
        Ok(headers) => headers,
        Err(e) => return Ok(Outcome::Rejected(format!("headers are not encodable: {e}"))),
    };
    let links = event_store::links_in(&part.headers);
    let source_id = id.clone();
    event_store::insert(
        conn,
        StoredEvent {
            id,
            log_index,
            part: index as u32,
            topic,
            event_kind,
            headers,
            body: part.body.into_owned(),
            ingested_at,
            delete_after,
        },
    )?;
    // After the insert, so a self-link finds its own row. A duplicate returned above, so only an
    // event that actually landed adds edges.
    event_store::insert_links(conn, &source_id, &links)?;
    Ok(Outcome::Applied)
}

/// The group's governing TTL is a **ceiling**, not a flat override:
/// `effective = min(requested, governing)`, where an absent TTL counts as
/// infinity.
///
/// A flat override would force every event to the group value and break the
/// ordinary case — a metrics topic wanting one hour under a 90-day governing TTL
/// must get one hour, not ninety days. Shorter per-event TTLs are honoured; only
/// longer ones are clamped. "Unlimited" stays a settable governing value, or a
/// governing TTL would forbid never-evict rows outright.
fn effective_ttl(requested: Option<i64>, governing: Option<i64>) -> Option<i64> {
    match (requested, governing) {
        (Some(requested), Some(governing)) => Some(requested.min(governing)),
        (requested, governing) => requested.or(governing),
    }
}

/// Run one eviction chunk against the cutoff the entry carries.
///
/// The cutoff is the entry's `es-ingested-at` — the single clock reading the
/// leader stamped before proposing it. ADR 0005 requires the cutoff to be
/// leader-stamped, and this entry already carries exactly one leader-stamped
/// reading; a second field in the body would be client-supplied, which is the
/// property the ADR exists to rule out.
fn run_chunk(
    conn: &Arc<Connection>,
    part: &Part,
    table: String,
    cutoff: i64,
) -> Result<Outcome, LimboError> {
    let body = match ttl::TtlChunkBody::decode(&part.body) {
        Ok(body) => body,
        Err(e) => return Ok(Outcome::Rejected(e)),
    };
    Ok(
        match event_store::chunk(conn, &table, cutoff, body.max_events)? {
            Ok(()) => Outcome::Applied,
            Err(e) => Outcome::Rejected(e.to_string()),
        },
    )
}

/// A bundle-wide rejection, reported once per part so the caller can still
/// address the diagnostic to a position.
fn reject_all(parts: usize, reason: impl Into<String>) -> Vec<PartOutcome> {
    let reason = reason.into();
    (0..parts.max(1))
        .map(|part| PartOutcome {
            part: part as u32,
            outcome: Outcome::Rejected(reason.clone()),
        })
        .collect()
}

/// Restate every part's outcome after an atomic rollback.
///
/// Per-part verdicts are diagnostics, not partial-commit instructions: nothing
/// landed, so no part may still report `Applied`. The offending part keeps its
/// own reason — which is the diagnostic's whole job — and the rest name it.
fn rolled_back(outcomes: Vec<PartOutcome>, index: usize, reason: &str) -> Vec<PartOutcome> {
    outcomes
        .into_iter()
        .map(|outcome| {
            if outcome.part as usize == index {
                outcome
            } else {
                PartOutcome {
                    part: outcome.part,
                    outcome: Outcome::Rejected(format!(
                        "bundle rolled back: part {index} was rejected ({reason})"
                    )),
                }
            }
        })
        .collect()
}

/// Read an outer header that must parse as milliseconds.
///
/// Absent is `Ok(None)`, which is meaningful for the governing ceiling: a group may have none.
/// Present-but-unparseable is an error rather than `None`, because those two mean opposite
/// things — `None` is "no ceiling", i.e. the longest retention the group allows — so folding
/// garbage into it would resolve in the unsafe direction.
fn outer_millis(bundle: &Bundle, name: &str) -> Result<Option<i64>, String> {
    match bundle.headers.get(name) {
        None => Ok(None),
        Some(value) => value
            .parse()
            .map(Some)
            .map_err(|_| format!("{name} is not an integer: {value:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::Headers;
    use crate::storage::turso_db;

    const INGESTED_AT: i64 = 1_000_000;

    /// A connection with the production schema, driven the way `apply()` drives it: one outer
    /// transaction per batch, with each entry's demux savepointed inside it.
    fn store() -> (tempfile::TempDir, Arc<Connection>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let conn = turso_db::open(&dir.path().join("state_machine.db"), event_store::INIT_SQL)
            .expect("open");
        (dir, conn)
    }

    fn event(id: &str, topic: &str, body: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, topic.to_string());
        Part::new(headers, body.as_bytes().to_vec())
    }

    fn with_ttl(mut part: Part, ttl_millis: i64) -> Part {
        part.headers.push(bundle::ES_TTL, ttl_millis.to_string());
        part
    }

    fn id(n: u8) -> String {
        uuid::Uuid::from_bytes([n; 16]).to_string()
    }

    /// Encode a bundle the way the leader would: stamped, then encoded once.
    fn stamped(mut bundle: Bundle, governing_ttl: Option<i64>) -> Vec<u8> {
        bundle
            .headers
            .set(bundle::ES_INGESTED_AT, INGESTED_AT.to_string());
        if let Some(governing) = governing_ttl {
            bundle
                .headers
                .set(bundle::ES_GOVERNING_TTL, governing.to_string());
        }
        bundle::encode(&bundle)
    }

    fn non_atomic(parts: Vec<Part>) -> Bundle {
        let mut headers = Headers::new();
        headers.push(bundle::ES_ATOMIC, "false");
        Bundle::new(headers, parts)
    }

    /// Apply one entry inside its own batch transaction, as `apply()` does.
    fn apply(conn: &Arc<Connection>, log_index: u64, message: &[u8]) -> Vec<PartOutcome> {
        conn.execute("BEGIN").expect("begin");
        let outcomes = apply_bundle(conn, log_index, message).expect("demux");
        conn.execute("COMMIT").expect("commit");
        outcomes
    }

    fn verdicts(outcomes: &[PartOutcome]) -> Vec<Outcome> {
        outcomes.iter().map(|o| o.outcome.clone()).collect()
    }

    fn stored(conn: &Arc<Connection>) -> Vec<StoredEvent> {
        event_store::read_all(conn).expect("read")
    }

    /// A part-scoped Gate 2 rejection that needs no plugin: a projection chunk naming a
    /// projection type whose table does not exist.
    fn rejectable_part() -> Part<'static> {
        let mut part = crate::ttl::chunk_bundle(
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("nonexistent", 10),
        )
        .parts
        .remove(0);
        part.headers.set(bundle::ES_ID, id(9));
        part
    }

    #[test]
    fn a_bundle_lands_one_row_per_part_with_its_own_position() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(2), "beta", "second"),
                ],
            ),
            None,
        );

        let result = apply(&conn, 7, &message);

        assert_eq!(verdicts(&result), vec![Outcome::Applied, Outcome::Applied]);
        let rows = stored(&conn);
        assert_eq!(rows.len(), 2);
        // The address is `(index, part)`: both parts share the entry's index, and `part` is what
        // keeps them distinct. Before `part` joined the tuple, these two collided.
        assert_eq!((rows[0].log_index, rows[0].part), (7, 0));
        assert_eq!((rows[1].log_index, rows[1].part), (7, 1));
        assert_eq!(rows[0].body, b"first");
        assert_eq!(rows[1].body, b"second");
        // Topics are labels on a shared table, so a part bound for a topic no earlier event used
        // needs no declaration step to get there.
        assert_eq!(rows[0].topic, "alpha");
        assert_eq!(rows[1].topic, "beta");
    }

    #[test]
    fn a_duplicate_id_is_a_no_op_rather_than_a_failure() {
        let (_dir, conn) = store();
        apply(
            &conn,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "original")), None),
        );

        // Same id, different body, arriving again — alongside a fresh event, so this also pins
        // that the conflict does not take its bundle-mate down with it.
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "resent"),
                    event(&id(2), "alpha", "new"),
                ],
            ),
            None,
        );
        let result = apply(&conn, 2, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Duplicate, Outcome::Applied]
        );
        let rows = stored(&conn);
        assert_eq!(rows.len(), 2);
        // The original wins: a duplicate is dropped, never an upsert.
        assert_eq!(rows[0].body, b"original");
        assert_eq!(rows[0].log_index, 1);
        assert_eq!(rows[1].body, b"new");
    }

    #[test]
    fn a_duplicate_does_not_roll_back_an_atomic_bundle() {
        let (_dir, conn) = store();
        apply(
            &conn,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "original")), None),
        );

        // Atomic by default, and a dedup conflict still must not be fatal: 99 inserts and one
        // no-op is one transaction. This is why the atomicity knob governs only policy
        // rejections.
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "resent"),
                    event(&id(2), "alpha", "sibling"),
                ],
            ),
            None,
        );
        let result = apply(&conn, 2, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Duplicate, Outcome::Applied]
        );
        assert_eq!(stored(&conn).len(), 2, "the sibling must still have landed");
    }

    #[test]
    fn an_atomic_bundle_rolls_back_entirely_when_a_part_is_rejected() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![event(&id(1), "alpha", "doomed"), rejectable_part()],
            ),
            None,
        );

        let result = apply(&conn, 1, &message);

        assert!(
            stored(&conn).is_empty(),
            "an atomic bundle with a rejected part must land nothing"
        );
        // Per-part verdicts are diagnostics, not partial-commit instructions — so no part may
        // still claim it applied, and the one that actually failed keeps its own reason.
        assert!(matches!(result[1].outcome, Outcome::Rejected(_)));
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("part 0 should report the rollback, got {:?}", result[0]);
        };
        assert!(
            reason.contains("rolled back") && reason.contains("part 1"),
            "part 0's diagnostic should name the part that failed: {reason}"
        );
    }

    #[test]
    fn a_non_atomic_bundle_omits_the_rejected_part_and_commits_the_rest() {
        let (_dir, conn) = store();
        let message = stamped(
            non_atomic(vec![
                event(&id(1), "alpha", "kept"),
                rejectable_part(),
                event(&id(2), "alpha", "also kept"),
            ]),
            None,
        );

        let result = apply(&conn, 1, &message);

        assert!(matches!(result[1].outcome, Outcome::Rejected(_)));
        assert_eq!(result[0].outcome, Outcome::Applied);
        assert_eq!(result[2].outcome, Outcome::Applied);
        let rows = stored(&conn);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].body, b"kept");
        assert_eq!(rows[1].body, b"also kept");
        // The omitted part still consumed its ordinal: a position is the part's place in the
        // bundle as submitted, not a running count of what survived.
        assert_eq!((rows[0].part, rows[1].part), (0, 2));
    }

    #[test]
    fn an_atomic_rollback_leaves_its_batch_mates_alone() {
        let (_dir, conn) = store();
        let good = stamped(Bundle::single(event(&id(1), "alpha", "survivor")), None);
        let bad = stamped(
            Bundle::new(
                Headers::new(),
                vec![event(&id(2), "alpha", "doomed"), rejectable_part()],
            ),
            None,
        );

        // One transaction, two entries — the shape `apply()` actually gets from openraft, and
        // the reason the rollback is a savepoint rather than a `ROLLBACK`.
        conn.execute("BEGIN").expect("begin");
        apply_bundle(&conn, 1, &good).expect("demux good");
        apply_bundle(&conn, 2, &bad).expect("demux bad");
        conn.execute("COMMIT").expect("commit");

        let rows = stored(&conn);
        assert_eq!(
            rows.len(),
            1,
            "the batch-mate must survive its neighbour's rollback"
        );
        assert_eq!(rows[0].body, b"survivor");
    }

    #[test]
    fn the_governing_ttl_is_a_ceiling_not_a_flat_override() {
        let (_dir, conn) = store();
        let governing = 90_000;
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    // Shorter than the ceiling: honoured. A metrics topic wanting one hour under
                    // a 90-day governing TTL must get one hour, not ninety days.
                    with_ttl(event(&id(1), "alpha", "short"), 1_000),
                    // Longer than the ceiling: clamped down to it.
                    with_ttl(event(&id(2), "alpha", "long"), 500_000),
                    // No request at all counts as infinity, so it clamps to the ceiling too.
                    event(&id(3), "alpha", "unset"),
                ],
            ),
            Some(governing),
        );

        apply(&conn, 1, &message);

        let rows = stored(&conn);
        assert_eq!(rows[0].delete_after, Some(INGESTED_AT + 1_000));
        assert_eq!(rows[1].delete_after, Some(INGESTED_AT + governing));
        assert_eq!(rows[2].delete_after, Some(INGESTED_AT + governing));
    }

    #[test]
    fn with_no_governing_ttl_an_unset_retention_means_never_evict() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "forever"),
                    with_ttl(event(&id(2), "alpha", "expiring"), 5_000),
                ],
            ),
            None,
        );

        apply(&conn, 1, &message);

        let rows = stored(&conn);
        // NULL rather than a far-future sentinel: the eviction predicate excludes it by ordinary
        // SQL comparison semantics, with no special-casing.
        assert_eq!(rows[0].delete_after, None);
        assert_eq!(rows[1].delete_after, Some(INGESTED_AT + 5_000));
    }

    #[test]
    fn delete_after_derives_from_the_carried_stamp_not_from_a_local_clock() {
        let (_dir, conn) = store();
        // A stamp far in the past. If `apply()` read its own clock, `delete_after` would land
        // near now; it must land near the stamp, on every member, forever.
        let message = stamped(
            Bundle::single(with_ttl(event(&id(1), "alpha", "x"), 60_000)),
            None,
        );

        apply(&conn, 1, &message);

        let rows = stored(&conn);
        assert_eq!(rows[0].ingested_at, INGESTED_AT);
        assert_eq!(rows[0].delete_after, Some(INGESTED_AT + 60_000));
    }

    #[test]
    fn an_events_ttl_chunk_evicts_against_the_cutoff_the_entry_carries() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_ttl(event(&id(1), "alpha", "early"), 1_000),
                    with_ttl(event(&id(2), "alpha", "late"), 2_000),
                    event(&id(3), "alpha", "immortal"),
                ],
            ),
            None,
        );
        apply(&conn, 1, &message);

        // A chunk whose carried stamp sits between the two expiries.
        let mut chunk = crate::ttl::chunk_bundle(
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk
            .headers
            .set(bundle::ES_INGESTED_AT, (INGESTED_AT + 1_500).to_string());
        let result = apply(&conn, 2, &bundle::encode(&chunk));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        let rows = stored(&conn);
        assert_eq!(rows.len(), 2, "only the already-expired row should go");
        assert_eq!(rows[0].body, b"late");
        assert_eq!(rows[1].body, b"immortal");
    }

    /// A row sitting *exactly* at the carried cutoff must survive.
    ///
    /// Without this, `an_events_ttl_chunk_evicts_against_the_cutoff_the_entry_carries` passes
    /// just as happily against a `<=` chunk: its rows sit either side of the cutoff, never on
    /// it, so nothing in the file distinguishes the two predicates. Spelling the boundary
    /// wrongly is a silent over-eviction of exactly the rows on it, and — because
    /// `any_expired` spells it `<` — it also desynchronises the driver loop's probe from what a
    /// chunk will actually take. `claim_4d` seeds id 70 at the cutoff for the same reason.
    #[test]
    fn a_row_expiring_exactly_at_the_cutoff_survives() {
        let (_dir, conn) = store();
        let cutoff = INGESTED_AT + 1_500;
        apply(
            &conn,
            1,
            &stamped(
                Bundle::new(
                    Headers::new(),
                    vec![
                        // delete_after == cutoff: at it, not below it.
                        with_ttl(event(&id(1), "alpha", "at the boundary"), 1_500),
                        // One millisecond below: must go, so the chunk is doing work at all.
                        with_ttl(event(&id(2), "alpha", "just below"), 1_499),
                    ],
                ),
                None,
            ),
        );

        let mut chunk = crate::ttl::chunk_bundle(
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk
            .headers
            .set(bundle::ES_INGESTED_AT, cutoff.to_string());
        apply(&conn, 2, &bundle::encode(&chunk));

        let rows = stored(&conn);
        assert_eq!(
            rows.len(),
            1,
            "the chunk should take only the row below the cutoff, leaving the one at it"
        );
        assert_eq!(rows[0].body, b"at the boundary");
        assert_eq!(rows[0].delete_after, Some(cutoff));
    }

    #[test]
    fn a_chunk_is_not_itself_retained() {
        let (_dir, conn) = store();
        let chunk = crate::ttl::chunk_bundle(
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );

        apply(&conn, 1, &stamped(chunk, None));

        // Storing the evictor would subject it to its own eviction, and nothing needs to replay
        // it: a chunk is convergent, not idempotent.
        assert!(stored(&conn).is_empty());
    }

    #[test]
    fn a_chunk_removes_no_more_than_its_bound() {
        let (_dir, conn) = store();
        let parts: Vec<Part> = (1..=5)
            .map(|n| with_ttl(event(&id(n), "alpha", "x"), 1_000))
            .collect();
        apply(&conn, 1, &stamped(Bundle::new(Headers::new(), parts), None));

        let mut chunk = crate::ttl::chunk_bundle(
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(2),
        );
        chunk
            .headers
            .set(bundle::ES_INGESTED_AT, (INGESTED_AT + 9_999).to_string());
        apply(&conn, 2, &bundle::encode(&chunk));

        // Bounded, because the chunk runs on the single serial applier: an unbounded DELETE
        // after a TTL reduction would stall the log for its whole duration.
        assert_eq!(stored(&conn).len(), 3);
    }

    #[test]
    fn a_projection_chunk_naming_an_unbuilt_type_is_rejected_not_an_error() {
        let (_dir, conn) = store();

        let result = apply(&conn, 1, &stamped(Bundle::single(rejectable_part()), None));

        // Deterministic on every member, because table existence is apply-visible — so this is
        // a rejection rather than the one thing `apply()` may never do.
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains("nonexistent_projections"), "{reason}");
    }

    #[test]
    fn a_projection_chunk_evicts_its_own_types_table() {
        let (_dir, conn) = store();
        conn.execute("CREATE TABLE widget_projections (id TEXT PRIMARY KEY, delete_after INTEGER)")
            .expect("create projection table");
        for (row, delete_after) in [("a", 10), ("b", 900), ("c", 10)] {
            conn.execute(format!(
                "INSERT INTO widget_projections (id, delete_after) VALUES ('{row}', {delete_after})"
            ))
            .expect("seed");
        }

        let mut chunk = crate::ttl::chunk_bundle(
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("widget", 10),
        );
        chunk.headers.set(bundle::ES_INGESTED_AT, "500");
        let result = apply(&conn, 1, &bundle::encode(&chunk));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        // Projection TTL is a second, independent TTL over a second table — which is why there
        // are two chunk kinds rather than one. The row at 900 outlives this cutoff.
        assert_eq!(
            event_store::probe(&conn, "widget_projections", 500).expect("probe"),
            event_store::Probe::Quiet
        );
        assert_eq!(
            event_store::probe(&conn, "widget_projections", 1_000).expect("probe"),
            event_store::Probe::Expired
        );
        // The event store is untouched by a projection chunk.
        assert!(stored(&conn).is_empty());
    }

    #[test]
    fn an_entry_that_never_passed_gate_one_is_rejected_rather_than_erroring() {
        let (_dir, conn) = store();

        // Not reachable through `submit`, which decodes before proposing — but `apply()` must be
        // total for whatever the log holds, including what a buggy or hostile leader wrote.
        let result = apply(&conn, 1, b"this is not a MIME message at all");

        assert!(matches!(result[0].outcome, Outcome::Rejected(_)));
        assert!(stored(&conn).is_empty());
    }

    #[test]
    fn an_entry_missing_its_ingestion_stamp_is_rejected_rather_than_defaulting() {
        let (_dir, conn) = store();
        // Unstamped: every retention derived from it would otherwise come from some fallback,
        // which is the divergence the stamp exists to prevent.
        let message = bundle::encode(&Bundle::single(event(&id(1), "alpha", "x")));

        let result = apply(&conn, 1, &message);

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_INGESTED_AT), "{reason}");
        assert!(stored(&conn).is_empty());
    }

    /// The stored `headers` blob is the only surviving copy of a part's headers once the log
    /// compacts past its entry, since `apply()` no longer retains the raw message. Nothing else
    /// reads it, so without this test the whole column could be written empty and every other
    /// test would stay green.
    #[test]
    fn a_parts_headers_and_kind_survive_into_the_row() {
        let (_dir, conn) = store();
        let mut part = event(&id(1), "alpha", "body");
        part.headers.push(bundle::CONTENT_TYPE, "application/json");
        part.headers.push(bundle::ES_LINKS, r#"{"actor":"who"}"#);

        apply(&conn, 1, &stamped(Bundle::single(part), None));

        let rows = stored(&conn);
        assert_eq!(rows[0].event_kind, "test.happened");
        let headers: Headers =
            serde_json::from_slice(&rows[0].headers).expect("the blob is the part's headers");
        assert_eq!(headers.get(bundle::CONTENT_TYPE), Some("application/json"));
        assert_eq!(headers.get(bundle::ES_LINKS), Some(r#"{"actor":"who"}"#));
        assert_eq!(headers.get(bundle::ES_TOPIC), Some("alpha"));
    }

    /// `es-ttl: i64::MAX` clears Gate 1's non-negative check but would overflow
    /// `ingested_at + ttl`, which panics under `overflow-checks` and wraps without — the first
    /// is a poison pill, the second makes a debug member and a release member disagree.
    ///
    /// Gate 1 rejects it, so this cannot arrive through `submit`. It is tested here anyway
    /// because `apply()` must be total for whatever the log holds, and because the two
    /// mechanisms guarding it — Gate 1's bound and this saturation — must not be able to drift
    /// into each other's absence.
    #[test]
    fn an_absurd_retention_saturates_rather_than_overflowing() {
        let (_dir, conn) = store();
        let mut part = event(&id(1), "alpha", "x");
        part.headers.push(bundle::ES_TTL, i64::MAX.to_string());

        let result = apply(&conn, 1, &stamped(Bundle::single(part), None));

        // Rejected by the re-run of Gate 1's bound before the arithmetic is even reached.
        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_TTL), "{reason}");
        assert!(stored(&conn).is_empty());
    }

    /// The same arithmetic, reached directly, with Gate 1's bound taken out of the picture.
    #[test]
    fn effective_retention_saturates_at_the_far_end_of_time() {
        assert_eq!(
            i64::MAX.saturating_add(1),
            i64::MAX,
            "the guard this test stands for is `saturating_add`, not `+`"
        );
        assert_eq!(effective_ttl(Some(5), Some(9)), Some(5));
        assert_eq!(effective_ttl(Some(9), Some(5)), Some(5));
        assert_eq!(effective_ttl(None, Some(5)), Some(5));
        assert_eq!(effective_ttl(Some(5), None), Some(5));
        assert_eq!(effective_ttl(None, None), None);
    }

    /// A chunk body may not exceed the apply-time ceiling, whatever it asks for.
    ///
    /// `max_events` arrives from the event body, so without the clamp any client that can
    /// publish a bundle can ask for an effectively unbounded `DELETE` on the single serial
    /// applier — the stall that "bounded" exists to prevent.
    #[test]
    fn an_oversized_chunk_bound_is_clamped_at_apply_time() {
        let decoded =
            ttl::TtlChunkBody::decode(br#"{"max_events": 18446744073709551615}"#).expect("decode");
        assert_eq!(decoded.max_events, ttl::MAX_MAX_EVENTS);

        // And the floor: a zero bound would have the driver loop propose no-op chunks forever,
        // since the probe can never go quiet if nothing is ever removed.
        let decoded = ttl::TtlChunkBody::decode(br#"{"max_events": 0}"#).expect("decode");
        assert_eq!(decoded.max_events, 1);
    }

    /// A chunk target that could never be a table name is rejected before it reaches `format!`.
    ///
    /// `table_exists` binds its parameter, so this is defence in depth rather than the only
    /// guard — but the two are separate, and only this distinguishes them.
    #[test]
    fn a_chunk_target_that_is_not_an_identifier_is_rejected_and_changes_nothing() {
        let (_dir, conn) = store();
        apply(
            &conn,
            1,
            &stamped(Bundle::single(event(&id(1), "alpha", "keep me")), None),
        );

        let mut chunk = ttl::chunk_bundle(
            ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &ttl::TtlChunkBody::projection(r#"events"; DROP TABLE events--"#, 10),
        );
        chunk.headers.set(bundle::ES_ATOMIC, "false");
        let result = apply(&conn, 2, &stamped(chunk, None));

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains("not a valid table name"), "{reason}");
        assert_eq!(stored(&conn).len(), 1, "the event store must be intact");
    }

    /// Gate 2 re-derives Gate 1's structural verdict, and that branch has to be reachable.
    ///
    /// The malformed-bytes test returns from `decode` above it, so without this the whole
    /// `structural_checks` re-run could be deleted with every test still green. `es-ttl` on the
    /// outer message decodes cleanly and violates a structural rule, which is exactly the shape
    /// needed.
    #[test]
    fn an_entry_violating_a_structural_rule_is_rejected_at_gate_two() {
        let (_dir, conn) = store();
        let mut outer = Headers::new();
        outer.push(bundle::ES_TTL, "1000");
        let message = stamped(Bundle::new(outer, vec![event(&id(1), "alpha", "x")]), None);

        let result = apply(&conn, 1, &message);

        let Outcome::Rejected(reason) = &result[0].outcome else {
            panic!("expected a rejection, got {:?}", result[0]);
        };
        assert!(reason.contains(bundle::ES_TTL), "{reason}");
        assert!(stored(&conn).is_empty());
    }

    /// Two parts of one bundle sharing an `es-id`.
    ///
    /// Gate 1 checks that each `es-id` is a UUID but never that they differ, so this is the one
    /// input that reaches the dedup path from *within* a single entry. It also says which of the
    /// two dedup mechanisms does the work: the `contains` probe sees part 0's row because both
    /// run on the same connection inside one savepoint.
    #[test]
    fn two_parts_sharing_an_id_land_once() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "first"),
                    event(&id(1), "alpha", "second"),
                ],
            ),
            None,
        );

        let result = apply(&conn, 1, &message);

        assert_eq!(
            verdicts(&result),
            vec![Outcome::Applied, Outcome::Duplicate]
        );
        let rows = stored(&conn);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"first");
    }

    fn with_links(mut part: Part<'static>, links: &str) -> Part<'static> {
        part.headers.push(bundle::ES_LINKS, links.to_string());
        part
    }

    /// `part` with an `es-links` header holding the single entry `key` → `target`.
    fn with_link(part: Part<'static>, key: &str, target: &str) -> Part<'static> {
        with_links(part, &format!(r#"{{"{key}":"{target}"}}"#))
    }

    fn edge_count(conn: &Arc<Connection>) -> i64 {
        let mut count = 0;
        let mut stmt = conn
            .prepare("SELECT COUNT(*) FROM link_edges")
            .expect("count edges");
        stmt.run_with_row_callback(|row| {
            count = row.get::<i64>(0)?;
            Ok(())
        })
        .expect("step count");
        count
    }

    /// `(link_key, source body)` for each event linking to `target`.
    fn linked_from(
        conn: &Arc<Connection>,
        target: &str,
        key: Option<&str>,
    ) -> Vec<(String, String)> {
        event_store::links_to(conn, target, key)
            .expect("links_to")
            .into_iter()
            .map(|(key, event)| (key, String::from_utf8(event.body).expect("utf8 body")))
            .collect()
    }

    fn evict_below(conn: &Arc<Connection>, log_index: u64, cutoff: i64) {
        let mut chunk = ttl::chunk_bundle(ttl::EVENTS_TTL_CHUNK, &ttl::TtlChunkBody::events(10));
        chunk
            .headers
            .set(bundle::ES_INGESTED_AT, cutoff.to_string());
        let result = apply(conn, log_index, &bundle::encode(&chunk));
        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
    }

    #[test]
    fn links_become_edges_that_links_to_finds_with_or_without_a_key() {
        let (_dir, conn) = store();
        let target = id(1);
        apply(
            &conn,
            1,
            &stamped(Bundle::single(event(&target, "alpha", "target")), None),
        );
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_links(
                        event(&id(2), "alpha", "both keys"),
                        &format!(r#"{{"physical":"{target}","actor":"{target}"}}"#),
                    ),
                    with_link(event(&id(3), "beta", "physical only"), "physical", &target),
                ],
            ),
            None,
        );

        assert_eq!(
            verdicts(&apply(&conn, 2, &message)),
            vec![Outcome::Applied, Outcome::Applied]
        );

        let pair = |key: &str, body: &str| (key.to_string(), body.to_string());
        assert_eq!(
            linked_from(&conn, &target, None),
            vec![
                pair("actor", "both keys"),
                pair("physical", "both keys"),
                pair("physical", "physical only"),
            ]
        );
        assert_eq!(
            linked_from(&conn, &target, Some("physical")),
            vec![
                pair("physical", "both keys"),
                pair("physical", "physical only")
            ]
        );
        assert_eq!(linked_from(&conn, &target, Some("acks")), vec![]);
        assert_eq!(linked_from(&conn, &id(2), None), vec![]);
    }

    #[test]
    fn a_link_to_a_missing_target_is_skipped_and_the_event_still_lands() {
        let (_dir, conn) = store();
        let part = with_link(event(&id(1), "alpha", "orphan"), "physical", &id(9));

        let result = apply(&conn, 1, &stamped(Bundle::single(part), None));

        assert_eq!(verdicts(&result), vec![Outcome::Applied]);
        assert_eq!(stored(&conn).len(), 1);
        assert_eq!(edge_count(&conn), 0);
    }

    /// Parts apply in order, so a link to a later part of the same bundle finds no row and is
    /// skipped, while a link to an earlier part is recorded.
    #[test]
    fn a_link_within_a_bundle_is_recorded_only_toward_an_earlier_part() {
        let (_dir, conn) = store();

        apply(&conn, 1, &forward_and_backward_links());

        assert_eq!(stored(&conn).len(), 2);
        assert_eq!(linked_from(&conn, &id(2), None), vec![]);
        assert_eq!(
            linked_from(&conn, &id(1), None),
            vec![("previous".to_string(), "second".to_string())]
        );
    }

    /// Two parts that link to each other: the first forward to the second, the second back.
    fn forward_and_backward_links() -> Vec<u8> {
        stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_link(event(&id(1), "alpha", "first"), "next", &id(2)),
                    with_link(event(&id(2), "alpha", "second"), "previous", &id(1)),
                ],
            ),
            None,
        )
    }

    /// `replace_all` restores events in position order whatever order it is handed them in, so
    /// it records the same edges `apply()` did: the backward link, not the forward one.
    #[test]
    fn replace_all_rebuilds_edges_in_position_order_whatever_the_input_order() {
        let (_dir, conn) = store();
        apply(&conn, 1, &forward_and_backward_links());
        let mut events = stored(&conn);
        events.reverse();

        event_store::replace_all(&conn, events).expect("replace_all");

        assert_eq!(linked_from(&conn, &id(2), None), vec![]);
        assert_eq!(
            linked_from(&conn, &id(1), None),
            vec![("previous".to_string(), "second".to_string())]
        );
    }

    #[test]
    fn a_self_link_is_recorded() {
        let (_dir, conn) = store();
        let part = with_link(event(&id(1), "alpha", "me"), "self", &id(1));

        apply(&conn, 1, &stamped(Bundle::single(part), None));

        assert_eq!(
            linked_from(&conn, &id(1), None),
            vec![("self".to_string(), "me".to_string())]
        );
    }

    #[test]
    fn a_duplicate_event_adds_no_edges() {
        let (_dir, conn) = store();
        let targets = Bundle::new(
            Headers::new(),
            vec![event(&id(1), "alpha", "a"), event(&id(2), "alpha", "b")],
        );
        apply(&conn, 1, &stamped(targets, None));
        let source = |key: &str, target: &str| {
            Bundle::single(with_link(event(&id(3), "alpha", "source"), key, target))
        };
        apply(&conn, 2, &stamped(source("physical", &id(1)), None));

        // Same id, different links: the duplicate is dropped, and so are its links.
        let result = apply(&conn, 3, &stamped(source("actor", &id(2)), None));

        assert_eq!(verdicts(&result), vec![Outcome::Duplicate]);
        assert_eq!(edge_count(&conn), 1);
        assert_eq!(linked_from(&conn, &id(2), None), vec![]);
    }

    #[test]
    fn evicting_the_target_cascades_its_edges_away() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    with_ttl(event(&id(1), "alpha", "target"), 1_000),
                    with_link(event(&id(2), "alpha", "source"), "physical", &id(1)),
                ],
            ),
            None,
        );
        apply(&conn, 1, &message);
        assert_eq!(edge_count(&conn), 1);

        evict_below(&conn, 2, INGESTED_AT + 1_500);

        let rows = stored(&conn);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"source");
        assert_eq!(edge_count(&conn), 0);
    }

    #[test]
    fn evicting_the_source_cascades_its_edges_away() {
        let (_dir, conn) = store();
        let message = stamped(
            Bundle::new(
                Headers::new(),
                vec![
                    event(&id(1), "alpha", "target"),
                    with_ttl(
                        with_link(event(&id(2), "alpha", "source"), "physical", &id(1)),
                        1_000,
                    ),
                ],
            ),
            None,
        );
        apply(&conn, 1, &message);
        assert_eq!(edge_count(&conn), 1);

        evict_below(&conn, 2, INGESTED_AT + 1_500);

        let rows = stored(&conn);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"target");
        assert_eq!(edge_count(&conn), 0);
    }

    /// The probe distinguishes "nothing expired" from "no such table".
    ///
    /// Collapsing the two is what would make a misconfigured projection type look exactly like
    /// an idle one — the sweep stops, the pass reports success, and that table is never evicted.
    #[test]
    fn the_probe_tells_a_missing_table_from_a_quiet_one() {
        let (_dir, conn) = store();

        assert_eq!(
            event_store::probe(&conn, "widget_projections", i64::MAX).expect("probe"),
            event_store::Probe::NoSuchTable
        );
        assert_eq!(
            event_store::probe(&conn, "not an identifier", i64::MAX).expect("probe"),
            event_store::Probe::NoSuchTable
        );
        assert_eq!(
            event_store::probe(&conn, event_store::EVENTS_TABLE, i64::MAX).expect("probe"),
            event_store::Probe::Quiet
        );
    }

    /// The schema really does create its indexes.
    ///
    /// None is needed for correctness, which is why deleting the `CREATE INDEX` lines leaves
    /// every other test green: the eviction chunk is ordered by its query so that it does not
    /// depend on a plan, and without `link_edges_source_id` the source-side cascade scans
    /// `link_edges` instead of failing. But `event_store::INIT_SQL`'s doc and
    /// `claim_bounded_eviction_chunk.rs` both assert `(delete_after, id)` is "the shape
    /// production actually has", and `INIT_SQL`'s doc names `link_edges_source_id` as serving
    /// that cascade; those cross-references should be true rather than aspirational.
    /// It incidentally pins that a multi-statement `execute` runs every statement.
    #[test]
    fn the_schema_creates_its_indexes() {
        let (_dir, conn) = store();
        let mut names = Vec::new();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'index'")
            .expect("query indexes");
        stmt.run_with_row_callback(|row| {
            names.push(row.get::<String>(0)?);
            Ok(())
        })
        .expect("step indexes");

        assert!(
            names.iter().any(|n| n == "events_topic_log_index"),
            "missing the subscribe index; found {names:?}"
        );
        assert!(
            names.iter().any(|n| n == "events_delete_after_id"),
            "missing the eviction index, the shape the conformance test measures against; \
             found {names:?}"
        );
        assert!(
            names.iter().any(|n| n == "link_edges_source_id"),
            "missing the index for link_edges' source-side cascade; found {names:?}"
        );
    }
}
