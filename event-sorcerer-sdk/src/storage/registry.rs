//! The topic registry: the projection type `es_topics`, whose table `es_topics_projections`
//! holds one row per declared topic. `topic.created`, `topic.changed` and auto-create on publish
//! write it, inside `apply()` (`crate::storage::demux`).
//!
//! The registry is **loaded** exactly when its table exists. Applying
//! `topic.created { name: "es_topics", asProjection: true }`, which only the group's first
//! application entry may carry, creates the table and writes the registry's own row in the same
//! `apply()`, so every member agrees on whether it is loaded at every log index. See
//! `docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`.
//!
//! A row's id is the topic's name, and its body is the JSON document
//! `{ "name", "asProjection", "ttlMillis", "tombstoneTtlMillis"?, "consensus"? }` (`RegistryRow`).

use serde::{Deserialize, Serialize};
use turso_core::LimboError;

use crate::bundle::{self, Headers};
use crate::storage::event_store::table_exists;
use crate::storage::projection::{self, ProjectionRow, ProjectionWrite};
use crate::storage::turso_db::Conn;
use crate::topic::{Consensus, ProjectionType, CONSUMERS_TYPE, REGISTRY_TABLE};

/// A registry row's body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RegistryRow {
    pub name: String,
    pub as_projection: bool,
    /// `None` means the topic has no TTL of its own.
    pub ttl_millis: Option<i64>,
    /// How long a projection type keeps a tombstone; `None` means forever. Only a projection
    /// type has one, and the body leaves it out when it is `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tombstone_ttl_millis: Option<i64>,
    /// Left out of the body when it is [`Consensus::Required`].
    #[serde(default, skip_serializing_if = "Consensus::is_required")]
    pub consensus: Consensus,
}

/// A topic's registry entry, as [`lookup`] returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicEntry {
    pub name: String,
    /// The projection type, when the topic is one. Its [`ProjectionType::table`] is the table
    /// that holds the type's rows.
    pub projection_type: Option<ProjectionType>,
    /// The topic's TTL in milliseconds, `None` meaning none.
    pub ttl_millis: Option<i64>,
    /// How long a tombstone of the projection type is kept, in milliseconds, `None` meaning
    /// forever. Independent of `ttl_millis`.
    pub tombstone_ttl_millis: Option<i64>,
    /// Whether writes to the projection type skip the RAFT log. Always
    /// [`Consensus::Required`] for a topic that is not a projection type.
    pub consensus: Consensus,
}

impl TopicEntry {
    /// The table that holds the projection type's rows, when the topic is a projection type.
    pub fn table(&self) -> Option<String> {
        self.projection_type.as_ref().map(ProjectionType::table)
    }
}

/// Is the registry loaded: has `es_topics` been declared?
pub fn is_loaded(conn: &Conn) -> Result<bool, LimboError> {
    table_exists(conn, REGISTRY_TABLE)
}

fn corrupt(name: &str, why: impl std::fmt::Display) -> LimboError {
    LimboError::ConversionError(format!("corrupt registry row {name:?}: {why}"))
}

/// The registry row for `name`, or `None` when the registry is not loaded or has no row for it.
pub(crate) fn read(conn: &Conn, name: &str) -> Result<Option<RegistryRow>, LimboError> {
    if !is_loaded(conn)? {
        return Ok(None);
    }
    read_loaded(conn, name)
}

/// [`read`], for a caller that has already found the registry loaded.
pub(crate) fn read_loaded(conn: &Conn, name: &str) -> Result<Option<RegistryRow>, LimboError> {
    let Some(row) = projection::read_row(conn, &ProjectionType::registry(), name)? else {
        return Ok(None);
    };
    serde_json::from_slice(&row.body)
        .map(Some)
        .map_err(|e| corrupt(name, e))
}

/// Does registry row `row`, as the projection feed carries it, make its topic a projection type?
/// A registry row's id is its topic's name; see the module doc.
pub fn row_is_projection(row: &ProjectionRow) -> Result<bool, LimboError> {
    serde_json::from_slice::<RegistryRow>(&row.body)
        .map(|registry_row| registry_row.as_projection)
        .map_err(|e| corrupt(&row.id, e))
}

/// `topic`'s registry entry, or `None` when the registry is not loaded or has no row for it.
///
/// [`CONSUMERS_TYPE`] has no registry row, but exists in every group without being declared, so
/// its entry is always the projection type [`ProjectionType::consumers`], with no TTLs.
pub fn lookup(conn: &Conn, topic: &str) -> Result<Option<TopicEntry>, LimboError> {
    if topic == CONSUMERS_TYPE {
        return Ok(Some(TopicEntry {
            name: CONSUMERS_TYPE.to_string(),
            projection_type: Some(ProjectionType::consumers()),
            ttl_millis: None,
            tombstone_ttl_millis: None,
            consensus: Consensus::Required,
        }));
    }
    let Some(row) = read(conn, topic)? else {
        return Ok(None);
    };
    let projection_type = if row.as_projection {
        Some(ProjectionType::new_or_reserved(row.name.as_str()).map_err(|e| corrupt(topic, e))?)
    } else {
        None
    };
    Ok(Some(TopicEntry {
        name: row.name,
        projection_type,
        ttl_millis: row.ttl_millis,
        tombstone_ttl_millis: row.tombstone_ttl_millis,
        consensus: row.consensus,
    }))
}

/// Writes `row` as the registry row for `row.name`, with `source_index` as its source index, and
/// appends the write to `writes`, so that subscribers to the registry type hear of it.
///
/// Writes without the ordering guard. `apply()` makes every registry write, in log order, and a
/// guard on the log index would turn the second of two writes in one entry, such as a
/// `topic.created` and a `topic.changed` in one bundle, into a no-op. Crate-private, because
/// `apply()` is the registry's only writer.
pub(crate) fn write(
    conn: &Conn,
    row: &RegistryRow,
    source_index: u64,
    writes: &mut Vec<ProjectionWrite>,
) -> Result<(), LimboError> {
    let mut headers = Headers::new();
    headers.push(bundle::CONTENT_TYPE, "application/json");
    let headers = serde_json::to_vec(&headers)
        .map_err(|e| LimboError::ConversionError(format!("registry row headers: {e}")))?;
    let body = serde_json::to_vec(row)
        .map_err(|e| LimboError::ConversionError(format!("registry row body: {e}")))?;
    let row = ProjectionRow {
        id: row.name.clone(),
        source_index,
        headers,
        body,
        delete_after: None,
        deleted_by: None,
    };
    let projection_type = ProjectionType::registry();
    projection::put_row(conn, &projection_type, row.clone())?;
    writes.push(ProjectionWrite::Upserted {
        projection_type,
        row,
    });
    Ok(())
}

/// Every projection type that the registry lists, the registry itself included, in name order,
/// and [`CONSUMERS_TYPE`] once its table exists. `apply()` creates that table when an ack first
/// moves a consumer's position.
pub fn projection_types(conn: &Conn) -> Result<Vec<ProjectionType>, LimboError> {
    let mut out = Vec::new();
    let consumers = ProjectionType::consumers();
    if projection::table_exists_for(conn, &consumers)? {
        out.push(consumers);
    }
    if !is_loaded(conn)? {
        return Ok(out);
    }
    const PAGE: u64 = 256;
    let registry = ProjectionType::registry();
    let mut after: Option<String> = None;
    loop {
        let page = projection::read_rows(conn, &registry, after.as_deref(), PAGE)?;
        let Some(last) = page.last() else { break };
        after = Some(last.id.clone());
        for row in page {
            let body: RegistryRow =
                serde_json::from_slice(&row.body).map_err(|e| corrupt(&row.id, e))?;
            if body.as_projection {
                out.push(
                    ProjectionType::new_or_reserved(body.name.as_str())
                        .map_err(|e| corrupt(&row.id, e))?,
                );
            }
        }
    }
    out.sort();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed_row(id: &str, body: &[u8]) -> ProjectionRow {
        ProjectionRow {
            id: id.to_string(),
            source_index: 1,
            headers: Vec::new(),
            body: body.to_vec(),
            delete_after: None,
            deleted_by: None,
        }
    }

    /// A registry row's `asProjection` says whether its topic is a projection type, and a body
    /// that is not a registry row is an error that names the row.
    #[test]
    fn row_is_projection_reads_as_projection() {
        let projection = br#"{"name":"widgets","asProjection":true,"ttlMillis":null}"#;
        assert!(row_is_projection(&feed_row("widgets", projection)).unwrap());
        let events = br#"{"name":"orders","asProjection":false,"ttlMillis":null}"#;
        assert!(!row_is_projection(&feed_row("orders", events)).unwrap());
        let error = row_is_projection(&feed_row("junk", b"not json")).unwrap_err();
        assert!(error.to_string().contains("\"junk\""), "{error}");
    }
}
