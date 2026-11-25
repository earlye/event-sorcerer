//! The global per-group event store — the table `apply()` demuxes a bundle's
//! parts into, and the substrate every apply-time read depends on.
//!
//! One shared table per group rather than one per topic
//! (`docs/adr/0004-one-shared-event-store-table-per-group.md`): a bundle's
//! parts are routinely bound for different topics, and one atomic multi-row
//! insert across a shared table is considerably more natural than one across N
//! dynamically-named ones. A topic is therefore a label on a row, not a table —
//! which is also why nothing here *creates* a topic: publishing into an unknown
//! topic is the creation, so a part may publish into a topic an earlier part of
//! the same bundle created, at no cost.
//!
//! Everything here is a deterministic function of the log prefix —
//! **apply-visible state**, in `CONTEXT.md`'s terms. Nothing reads a clock: the
//! `ingested_at` a `delete_after` derives from is leader-stamped into the entry,
//! and an eviction cutoff is carried by the entry that triggers it
//! (`docs/adr/0005-log-driven-ttl-eviction.md`).

use serde::{Deserialize, Serialize};
use turso_core::{LimboError, Value};

use crate::storage::turso_db::{Conn, Sql};

/// The event store's schema.
///
/// `delete_after` is deliberately **nullable**: `NULL` is the never-evict
/// marker, and it needs no special-casing in the eviction predicate, since any
/// comparison against `NULL` evaluates to `NULL` rather than `TRUE`.
///
/// Two indexes, with very different access patterns. `(topic, log_index)` is
/// what per-topic cursor-based subscribe reads, and is the last surviving reason
/// per-topic tables were ever wanted. `(delete_after, id)` is the eviction
/// chunk's shape — the one
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs` calls
/// `ASCENDING_INDEX` and measures production against.
pub const INIT_SQL: &str = "\
    CREATE TABLE IF NOT EXISTS es_events ( \
        id TEXT PRIMARY KEY, \
        log_index INTEGER NOT NULL, \
        part INTEGER NOT NULL, \
        topic TEXT NOT NULL, \
        event_kind TEXT NOT NULL, \
        headers BLOB NOT NULL, \
        body BLOB NOT NULL, \
        ingested_at INTEGER NOT NULL, \
        delete_after INTEGER \
    ); \
    CREATE INDEX IF NOT EXISTS es_events_topic_log_index ON es_events (topic, log_index); \
    CREATE INDEX IF NOT EXISTS es_events_delete_after_id ON es_events (delete_after, id);\
";

/// The event store's table name, and `events.ttl_chunk`'s target.
pub const EVENTS_TABLE: &str = "es_events";

/// One event as it lives in the store.
///
/// `log_index` and `part` are the own-position half `apply()` fills, since the
/// log index does not exist until the entry commits; `ingested_at` is the half
/// the leader stamped before proposing it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEvent {
    /// The event's `es-id` — its permanent identity, and the dedup key.
    pub id: String,
    pub log_index: u64,
    pub part: u32,
    pub topic: String,
    pub event_kind: String,
    /// The part's headers, JSON-encoded.
    pub headers: Vec<u8>,
    pub body: Vec<u8>,
    pub ingested_at: i64,
    /// `None` means never evict.
    pub delete_after: Option<i64>,
}

fn position(index: usize) -> std::num::NonZeroUsize {
    std::num::NonZeroUsize::new(index).expect("bind positions are 1-based")
}

fn blob_at(row: &turso_core::Row, index: usize) -> Result<Vec<u8>, LimboError> {
    let value: &Value = row.get(index)?;
    match value {
        Value::Blob(bytes) => Ok(bytes.clone()),
        other => Err(LimboError::ConversionError(format!(
            "column {index} is {other:?}, expected a blob"
        ))),
    }
}

fn nullable_int_at(row: &turso_core::Row, index: usize) -> Result<Option<i64>, LimboError> {
    let value: &Value = row.get(index)?;
    match value {
        Value::Null => Ok(None),
        Value::Numeric(turso_core::Numeric::Integer(n)) => Ok(Some(*n)),
        other => Err(LimboError::ConversionError(format!(
            "column {index} is {other:?}, expected an integer or null"
        ))),
    }
}

/// Is an event with this id already stored?
///
/// The dedup window tracks the event's own retention rather than the log's:
/// nothing outlives an event row for dedup purposes, so an evicted event's id is
/// free to arrive again. That is only deterministic because eviction is
/// log-anchored — see `docs/adr/0005-log-driven-ttl-eviction.md`.
pub fn contains(conn: &Conn, id: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new("SELECT 1 FROM es_events WHERE id = ? LIMIT 1")?)?;
    stmt.bind_at(position(1), Value::build_text(id.to_string()))?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// Insert one event, treating a duplicate id as a no-op.
///
/// `ON CONFLICT DO NOTHING` rather than a plain `INSERT`: a dedup conflict is
/// never a failure in either atomicity mode, so it must not be able to abort the
/// transaction its bundle-mates are landing in.
pub fn insert(conn: &Conn, event: StoredEvent) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "INSERT INTO es_events \
             (id, log_index, part, topic, event_kind, headers, body, ingested_at, delete_after) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT (id) DO NOTHING",
    )?)?;
    for (index, value) in row_values(event).into_iter().enumerate() {
        stmt.bind_at(position(index + 1), value)?;
    }
    stmt.run_ignore_rows()
}

/// The values `insert` binds, in the column order of its `INSERT`. Takes the event by value so
/// its headers and body move into the bound blobs rather than being copied here. turso still
/// copies bound blobs internally (see
/// `issue-01a210ce-5a8a-...-turso-op-variable-clones-params.md` in earlye/nqaf).
fn row_values(event: StoredEvent) -> [Value; 9] {
    [
        /* 0: id */ Value::build_text(event.id),
        /* 1: log_index */ Value::from_i64(event.log_index as i64),
        /* 2: part */ Value::from_i64(event.part as i64),
        /* 3: topic */ Value::build_text(event.topic),
        /* 4: event_kind */ Value::build_text(event.event_kind),
        /* 5: headers */ Value::Blob(event.headers),
        /* 6: body */ Value::Blob(event.body),
        /* 7: ingested_at */ Value::from_i64(event.ingested_at),
        /* 8: delete_after */
        match event.delete_after {
            Some(at) => Value::from_i64(at),
            None => Value::Null,
        },
    ]
}

/// Every stored event, in position order.
///
/// `(log_index, part)` is the event's address, so ordering by it is ordering by
/// position — which is what makes two members' stores comparable element for
/// element.
pub fn read_all(conn: &Conn) -> Result<Vec<StoredEvent>, LimboError> {
    let mut out = Vec::new();
    let mut stmt = conn.prepare(Sql::new(
        "SELECT id, log_index, part, topic, event_kind, headers, body, ingested_at, delete_after \
           FROM es_events ORDER BY log_index, part",
    )?)?;
    stmt.run_with_row_callback(|row| {
        let log_index: i64 = row.get(1)?;
        let part: i64 = row.get(2)?;
        out.push(StoredEvent {
            id: row.get::<String>(0)?,
            log_index: log_index as u64,
            part: part as u32,
            topic: row.get::<String>(3)?,
            event_kind: row.get::<String>(4)?,
            headers: blob_at(row, 5)?,
            body: blob_at(row, 6)?,
            ingested_at: row.get(7)?,
            delete_after: nullable_int_at(row, 8)?,
        });
        Ok(())
    })?;
    Ok(out)
}

/// Replace the whole store with a checkpoint's contents.
pub fn replace_all(conn: &Conn, events: Vec<StoredEvent>) -> Result<(), LimboError> {
    conn.execute(Sql::new("DELETE FROM es_events")?)?;
    for event in events {
        insert(conn, event)?;
    }
    Ok(())
}

/// Reject anything that is not a plain SQL identifier.
///
/// A chunk's target table is interpolated rather than bound, because SQL cannot
/// bind an identifier — and `projection-entry.ttl_chunk` takes its target from
/// the event body, so the name arrives from a client. The check is deterministic
/// on every member, being a function of the entry's own bytes.
fn is_plain_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Does this table exist?
///
/// Reading `sqlite_master` for a table *name* is apply-visible: every table this
/// state machine has is created either by `INIT_SQL`, which is identical on
/// every member, or by `apply()` itself. What would not be apply-visible is
/// which indexes back it or how it is physically laid out, and this asks
/// neither.
pub fn table_exists(conn: &Conn, name: &str) -> Result<bool, LimboError> {
    let mut stmt = conn.prepare(Sql::new(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
    )?)?;
    stmt.bind_at(position(1), Value::build_text(name.to_string()))?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

/// Why a chunk could not run.
///
/// Both variants are deterministic on every member, which is what lets `apply()`
/// turn them into a rejection rather than an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkError {
    /// The target is not a plain SQL identifier.
    BadTarget(String),
    /// No such table here — and therefore on no member, since table existence is
    /// apply-visible.
    NoSuchTable(String),
}

impl std::fmt::Display for ChunkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadTarget(name) => write!(f, "{name:?} is not a valid table name"),
            Self::NoSuchTable(name) => write!(f, "no table {name:?} to evict from"),
        }
    }
}

/// One bounded, deterministically ordered eviction chunk.
///
/// The spelling is pinned by
/// `turso-conformance/tests/claim_bounded_eviction_chunk.rs`, and neither half of
/// it is cosmetic. **Bounded**, because the chunk runs on the single serial
/// applier, and an unbounded `DELETE` after a TTL reduction stalls the log for
/// its whole duration. **Ordered by `(delete_after, id)`**, because members may
/// legitimately differ in physical storage shape — so an unordered `LIMIT n`
/// removes whatever rows the plan reaches first, which is not a group-wide
/// constant. The `id` tiebreak is load-bearing on its own: a
/// `topic.changed { recalculateExisting, mode: absolute }` stamps an arbitrary
/// number of rows with one identical `delete_after`, and without it the boundary
/// *inside* that cohort is again a property of the plan.
///
/// `ORDER BY`/`LIMIT` sit in a subselect because turso's translator refuses them
/// directly on a `DELETE`. That is the design, not a fallback.
///
/// The predicate is `<`, never `<=`: a row sitting exactly at the cutoff
/// survives. [`any_expired`] must spell it the same way, or the two disagree
/// about the boundary and the driver loop either spins or over-evicts.
///
/// `cutoff` and `max_events` are interpolated rather than bound so the statement
/// is textually the one the conformance test measures.
///
/// # The target's column contract
///
/// Every eviction target must carry an `id` primary key and a nullable `delete_after`. The event
/// store does by construction; a `{type}_projections` table is the projections API's to create,
/// and this is the contract it has to meet. A target missing either column makes this statement
/// fail, and that failure would escape `apply()` *deterministically on every member* — a poison
/// pill rather than a local fault, which is the one outcome this module cannot absorb. Nothing
/// builds those tables yet, so the constraint is recorded here rather than enforced.
pub fn chunk(
    conn: &Conn,
    table: &str,
    cutoff: i64,
    max_events: u64,
) -> Result<Result<(), ChunkError>, LimboError> {
    if !is_plain_identifier(table) {
        return Ok(Err(ChunkError::BadTarget(table.to_string())));
    }
    if !table_exists(conn, table)? {
        return Ok(Err(ChunkError::NoSuchTable(table.to_string())));
    }
    conn.execute(Sql::new(format!(
        "DELETE FROM {table} WHERE id IN ( \
             SELECT id FROM {table} \
              WHERE delete_after < {cutoff} \
              ORDER BY delete_after, id \
              LIMIT {max_events} \
         )"
    ))?)?;
    Ok(Ok(()))
}

/// What a probe found.
///
/// Three states rather than a `bool`, because "this table holds nothing expired" and "there is no
/// such table" are not the same answer and must not produce the same behaviour. Collapsing them
/// makes a misconfigured projection type look exactly like a quiet one: the sweep stops, the pass
/// reports success, and that projection is never evicted for the lifetime of the process with
/// every signal saying the system is healthy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// At least one row sits below the cutoff.
    Expired,
    /// The table is there and has nothing to evict.
    Quiet,
    /// No such table, or a name that could never be one.
    NoSuchTable,
}

/// Is there any row left for a chunk to take?
///
/// An existence probe rather than `count(*)`: the driver loop only branches on
/// zero/nonzero, and `count(*)` scans the whole backlog in exactly the
/// post-TTL-reduction case the loop exists to handle. The predicate must match
/// [`chunk`]'s exactly — see its note on `<`.
///
/// Unlike [`chunk`], this runs *outside* `apply()`, which is why it can afford to distinguish a
/// missing table rather than having to fold it into a deterministic verdict.
pub fn probe(conn: &Conn, table: &str, cutoff: i64) -> Result<Probe, LimboError> {
    if !is_plain_identifier(table) || !table_exists(conn, table)? {
        return Ok(Probe::NoSuchTable);
    }
    let mut stmt = conn.prepare(Sql::new(format!(
        "SELECT 1 FROM {table} WHERE delete_after < {cutoff} LIMIT 1"
    ))?)?;
    let mut found = false;
    stmt.run_with_row_callback(|_row| {
        found = true;
        Ok(())
    })?;
    Ok(if found { Probe::Expired } else { Probe::Quiet })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_an_event_moves_its_headers_and_body_rather_than_copying_them() {
        let event = StoredEvent {
            id: "id".to_string(),
            log_index: 1,
            part: 0,
            topic: "t".to_string(),
            event_kind: "k".to_string(),
            headers: b"[]".to_vec(),
            body: b"payload".to_vec(),
            ingested_at: 0,
            delete_after: None,
        };
        let headers = event.headers.as_ptr();
        let body = event.body.as_ptr();

        let values = row_values(event);

        let Value::Blob(bound_headers) = &values[5] else {
            panic!("headers should bind as a blob, got {:?}", values[5]);
        };
        let Value::Blob(bound_body) = &values[6] else {
            panic!("body should bind as a blob, got {:?}", values[6]);
        };
        assert_eq!(bound_headers.as_ptr(), headers);
        assert_eq!(bound_body.as_ptr(), body);
    }
}
