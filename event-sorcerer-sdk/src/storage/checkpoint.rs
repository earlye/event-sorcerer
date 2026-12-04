//! Checkpoints: how a leader streams one to a follower, and how the follower stages and installs
//! it. See `docs/adr/0011-checkpoints-stream-as-mime-documents.md` for the decisions.
//!
//! # Wire format
//!
//! A checkpoint is a series of MIME documents (`crate::bundle::document`). A part may carry a
//! `content-length` of its own, which is stored with its other headers, so a later one in an
//! event's document belongs to the event. Every document carries `es-meta-checkpoint-id`.
//!
//! ```text
//! Content-Length: <n>                                  the header document
//! es-meta-checkpoint-id: <uuid>
//! es-meta-checkpoint-last-log-id: <LogId, JSON>
//! es-meta-checkpoint-membership: <StoredMembership, JSON>
//! es-meta-checkpoint-events: <count>
//! es-meta-checkpoint-projection-rows: <count>
//!
//! {"purges":[...],"config":{...},"projection_types":[...]}
//! Content-Length: <n>                                  one per event, in (log_index, part) order
//! <the event's stored headers, in stored order>
//! es-meta-checkpoint-id: <uuid>
//! es-meta-log-index: <n>
//! es-meta-part: <n>
//! es-meta-ingested-at: <ms>
//! es-meta-delete-after: <ms>                           absent when the event is never evicted
//!
//! <the event's body, verbatim>
//! Content-Length: <n>                                  one per projection row, by type, then id
//! <the row's stored headers, in stored order>
//! es-meta-checkpoint-id: <uuid>
//! es-meta-projection-type: <type>
//! es-meta-projection-id: <id>
//! es-meta-source-index: <n>
//! es-meta-delete-after: <ms>                           absent when the row is never evicted
//! es-meta-projection-deleted-by: <uuid>                present only on a tombstone
//!
//! <the row's body, verbatim>
//! Content-Length: 0                                    the end document
//! es-meta-checkpoint-id: <uuid>
//! es-meta-checkpoint-end-id: <uuid>
//! es-meta-checkpoint-events: <count>
//! es-meta-checkpoint-projection-rows: <count>
//!
//! ```
//!
//! The end document, not the end of the stream, is what says the checkpoint is complete: a
//! checkpoint is often the start of a subscription, which goes on after it. Its counts must match
//! the events and projection rows received. `es-meta-` is reserved
//! (`crate::bundle::ES_META_PREFIX`), so a follower tells the store's bookkeeping from an event's
//! own headers by name.
//!
//! `projection_types` lists every projection type that the topic registry lists, the registry
//! itself included (`crate::storage::registry`). The install recreates exactly those tables, even
//! an empty one, and fills them with the rows. The rows include tombstones, which are state: a
//! member without them would let a stale upsert recreate a deleted entity. The row counts count
//! them too.
//!
//! # Transfer and resume
//!
//! The leader's [`Source`] holds a view (`turso_db::View`): a read transaction on a connection of
//! its own, opened by `get_current_snapshot`, which `RaftNetwork::full_snapshot`
//! (`crate::network`) streams from. Each connection that `full_snapshot` makes is two requests to
//! the follower's `checkpoint` route (`crate::routes`):
//!
//! 1. `GET`, the handshake. The follower answers with the [`Staged`] checkpoint it holds: its id
//!    and the position of the last event staged, or `null`.
//! 2. `POST`, whose body is the stream. If the follower holds this source's checkpoint, the
//!    leader sends the header document and then only the events past the staged position.
//!    Otherwise it sends the whole checkpoint, and a header document with an id other than the
//!    staged one is what tells the follower that its staged checkpoint is dead: it discards the
//!    staging and starts again.
//!
//! The follower stages events in batched commits ([`receive`]), and when a connection drops it
//! also commits every complete document it has, so the next handshake reports them. The staged
//! position covers events only: a stream that resumes sends every projection row again, and the
//! follower replaces the rows it already staged. The
//! handshake waits for a receive in progress to finish, so that a leader that noticed the drop
//! first does not see the staging from before it and give up. A follower whose stream stops
//! arriving for [`IDLE_TIMEOUT`] answers 408, which the leader treats as a drop.
//! `full_snapshot` gives up on a checkpoint when a connection drops without moving the staged
//! position, and openraft starts over with a new one later. Resume never crosses
//! `full_snapshot` calls: openraft marks the follower caught up to the `last_log_id` of the
//! checkpoint it passed to that call, and the view closes when the call returns.
//!
//! Once the end document checks out, the follower hands openraft a [`Received`] checkpoint, and
//! `install_snapshot` swaps the staged events and projection rows in with the purges, config and
//! meta, in one transaction.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use bytes::Bytes;
use futures::Stream;
use futures::StreamExt;
use openraft::LogId;
use openraft::SnapshotMeta;
use openraft::StoredMembership;
use serde::Deserialize;
use serde::Serialize;
use turso_core::LimboError;
use uuid::Uuid;

use crate::bundle;
use crate::bundle::document::write_document;
use crate::bundle::document::Document;
use crate::bundle::document::DocumentReader;
use crate::bundle::Headers;
use crate::storage::event_store;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::Position;
use crate::storage::event_store::StoredEvent;
use crate::storage::projection;
use crate::storage::projection::ProjectionRow;
use crate::storage::registry;
use crate::storage::state_machine;
use crate::storage::turso_db::Handle;
use crate::storage::turso_db::View;
use crate::topic::ProjectionType;
use crate::types::Node;
use crate::types::NodeId;

/// The `Content-Type` of a checkpoint stream.
pub const MEDIA_TYPE: &str = "application/x-es-checkpoint";

pub const CHECKPOINT_ID: &str = "es-meta-checkpoint-id";
pub const LAST_LOG_ID: &str = "es-meta-checkpoint-last-log-id";
pub const MEMBERSHIP: &str = "es-meta-checkpoint-membership";
pub const EVENTS: &str = "es-meta-checkpoint-events";
pub const END_ID: &str = "es-meta-checkpoint-end-id";
pub const LOG_INDEX: &str = "es-meta-log-index";
pub const PART: &str = "es-meta-part";
pub const INGESTED_AT: &str = "es-meta-ingested-at";
pub const DELETE_AFTER: &str = "es-meta-delete-after";
pub const PROJECTION_ROWS: &str = "es-meta-checkpoint-projection-rows";
pub const PROJECTION_TYPE: &str = "es-meta-projection-type";
pub const PROJECTION_ID: &str = "es-meta-projection-id";
pub const SOURCE_INDEX: &str = "es-meta-source-index";
pub const DELETED_BY: &str = "es-meta-projection-deleted-by";

/// Events per item of the leader's stream, and per read of its view.
const SEND_PAGE: u64 = 32;

/// The follower commits its staging once it holds this many events and projection rows together,
/// or this many body bytes.
const STAGE_BATCH_DOCUMENTS: usize = 256;
const STAGE_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// How long either side of a transfer waits for the stream to move before it treats the
/// connection as dropped: the follower for a chunk of bytes, the leader for its transport to
/// take the next page of events. Without it, a peer that vanishes without closing the connection
/// would hold the follower's receive, and with it every later checkpoint, forever.
pub const IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// openraft's `SnapshotData`.
pub enum CheckpointData {
    /// A leader's open view, which `full_snapshot` streams.
    Source(Source),
    /// A follower's checkpoint, received in full and staged, which `install_snapshot` swaps in.
    Received(Received),
}

/// A checkpoint as it is being sent: an id, the meta read inside the view, and the view.
pub struct Source {
    id: Uuid,
    meta: SnapshotMeta<NodeId, Node>,
    view: View,
    /// Counted on first use rather than when the view opens: `get_current_snapshot`, which opens
    /// it, runs on the task that applies entries, and a count reads every row.
    events: Option<u64>,
    /// The projection types the registry lists, and their total row count, read on first use
    /// like `events`.
    projections: Option<(Vec<ProjectionType>, u64)>,
}

impl Source {
    /// `last_log_id` and `last_membership` must have been read inside `view`.
    pub(crate) fn new(
        view: View,
        last_log_id: Option<LogId<NodeId>>,
        last_membership: StoredMembership<NodeId, Node>,
    ) -> Self {
        let id = Uuid::now_v7();
        Self {
            id,
            meta: SnapshotMeta {
                last_log_id,
                last_membership,
                snapshot_id: id.to_string(),
            },
            view,
            events: None,
            projections: None,
        }
    }

    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn meta(&self) -> &SnapshotMeta<NodeId, Node> {
        &self.meta
    }

    fn events(&mut self) -> Result<u64, LimboError> {
        if let Some(events) = self.events {
            return Ok(events);
        }
        let events = event_store::count(&self.view, event_store::EVENTS_TABLE)?;
        self.events = Some(events);
        Ok(events)
    }

    fn projections(&mut self) -> Result<&(Vec<ProjectionType>, u64), LimboError> {
        if self.projections.is_none() {
            let types = registry::projection_types(&self.view)?;
            let mut rows = 0;
            for projection_type in &types {
                rows += projection::count_stored_rows(&self.view, projection_type)?;
            }
            self.projections = Some((types, rows));
        }
        Ok(self.projections.as_ref().expect("set above"))
    }

    fn projection_rows(&mut self) -> Result<u64, LimboError> {
        Ok(self.projections()?.1)
    }

    fn header_document(&mut self) -> Result<Vec<u8>, LimboError> {
        let projection_types = self
            .projections()?
            .0
            .iter()
            .map(|projection_type| projection_type.name().to_string())
            .collect();
        let body = serde_json::to_vec(&Contents {
            purges: event_store::read_purges(&self.view)?,
            config: event_store::read_config(&self.view)?,
            projection_types,
        })
        .map_err(json_error)?;
        let mut headers = Headers::new();
        headers.push(CHECKPOINT_ID, self.id.to_string());
        headers.push(
            LAST_LOG_ID,
            serde_json::to_string(&self.meta.last_log_id).map_err(json_error)?,
        );
        headers.push(
            MEMBERSHIP,
            serde_json::to_string(&self.meta.last_membership).map_err(json_error)?,
        );
        headers.push(EVENTS, self.events()?.to_string());
        headers.push(PROJECTION_ROWS, self.projection_rows()?.to_string());
        let mut out = Vec::new();
        write_document(&mut out, &Headers::new(), &headers, &body);
        Ok(out)
    }

    fn end_document(&mut self) -> Result<Vec<u8>, LimboError> {
        let mut headers = Headers::new();
        headers.push(CHECKPOINT_ID, self.id.to_string());
        headers.push(END_ID, self.id.to_string());
        headers.push(EVENTS, self.events()?.to_string());
        headers.push(PROJECTION_ROWS, self.projection_rows()?.to_string());
        let mut out = Vec::new();
        write_document(&mut out, &Headers::new(), &headers, &[]);
        Ok(out)
    }

    /// The next page of event documents past `after`, and the position of the last one, or
    /// `None` once there are no more.
    fn event_documents(
        &self,
        after: Option<Position>,
    ) -> Result<Option<(Vec<u8>, Position)>, LimboError> {
        let page = event_store::read_page(&self.view, event_store::EVENTS_TABLE, after, SEND_PAGE)?;
        let Some(last) = page.last() else {
            return Ok(None);
        };
        let last = (last.log_index, last.part);
        let mut out = Vec::new();
        for event in page {
            let stored = stored_headers(&event.headers, &format!("event {}", event.id))?;
            let mut meta = Headers::new();
            meta.push(CHECKPOINT_ID, self.id.to_string());
            meta.push(LOG_INDEX, event.log_index.to_string());
            meta.push(PART, event.part.to_string());
            meta.push(INGESTED_AT, event.ingested_at.to_string());
            if let Some(delete_after) = event.delete_after {
                meta.push(DELETE_AFTER, delete_after.to_string());
            }
            write_document(&mut out, &stored, &meta, &event.body);
        }
        Ok(Some((out, last)))
    }

    /// The next page of projection-row documents, starting after row `after` of the
    /// `type_index`th projection type, and the cursor of its last row; or `None` once every row
    /// is sent.
    fn projection_documents(
        &mut self,
        mut type_index: usize,
        mut after: Option<String>,
    ) -> Result<Option<(Vec<u8>, RowCursor)>, LimboError> {
        let id = self.id;
        let types = self.projections()?.0.clone();
        loop {
            let Some(projection_type) = types.get(type_index) else {
                return Ok(None);
            };
            let page = projection::read_stored_rows(
                &self.view,
                projection_type,
                after.as_deref(),
                SEND_PAGE,
            )?;
            let Some(last) = page.last() else {
                type_index += 1;
                after = None;
                continue;
            };
            let next = (type_index, Some(last.id.clone()));
            let mut out = Vec::new();
            for row in page {
                let stored =
                    stored_headers(&row.headers, &format!("{projection_type} row {}", row.id))?;
                let mut meta = Headers::new();
                meta.push(CHECKPOINT_ID, id.to_string());
                meta.push(PROJECTION_TYPE, projection_type.name().to_string());
                meta.push(PROJECTION_ID, row.id);
                meta.push(SOURCE_INDEX, row.source_index.to_string());
                if let Some(delete_after) = row.delete_after {
                    meta.push(DELETE_AFTER, delete_after.to_string());
                }
                if let Some(deleted_by) = row.deleted_by {
                    meta.push(DELETED_BY, deleted_by);
                }
                write_document(&mut out, &stored, &meta, &row.body);
            }
            return Ok(Some((out, next)));
        }
    }
}

/// Where a stream of projection rows stands: the index of a projection type in the header
/// document's list, and the id of the last row of that type sent.
type RowCursor = (usize, Option<String>);

/// Decodes stored headers for a checkpoint document. A stored header under the reserved prefix
/// fails the stream, because the follower would read it as bookkeeping. Validation refuses such
/// headers at ingest, so one here was stored before that check existed.
fn stored_headers(json: &[u8], what: &str) -> Result<Headers<'static>, LimboError> {
    let stored: Headers<'static> = serde_json::from_slice(json)
        .map_err(|e| LimboError::ConversionError(format!("corrupt headers on {what}: {e}")))?;
    if let Some((name, _)) = stored
        .iter()
        .find(|(name, _)| name.starts_with(bundle::ES_META_PREFIX))
    {
        return Err(LimboError::ConversionError(format!(
            "{what} has a stored header {name} under the reserved {} prefix",
            bundle::ES_META_PREFIX
        )));
    }
    Ok(stored)
}

/// The header document's body: the replicated state beside the events.
///
/// `es_link_edges` is not carried, since the install rebuilds it from the events. The ongoing
/// purges are carried, because nothing else records them: a member that installed a checkpoint
/// taken mid-purge and lost the row would hold a different `es_evict_purges` from the others,
/// and would never finish that purge as leader. The group configuration is carried for the same
/// reason: it is projected from `group.configured` events, which may since have been evicted.
/// `projection_types` names the tables that the install recreates. It is required: a header
/// document without it is malformed, rather than read as a group with no projection types,
/// which would drop the follower's registry.
#[derive(Serialize, Deserialize)]
struct Contents {
    purges: Vec<OngoingPurge>,
    config: BTreeMap<String, String>,
    projection_types: Vec<String>,
}

fn json_error(e: serde_json::Error) -> LimboError {
    LimboError::ConversionError(e.to_string())
}

/// The documents of `source`'s checkpoint: the header document, the events past `after`, every
/// projection row, and the end document, a page of events or rows per item. An error ends the
/// stream.
///
/// The source is shared rather than moved in, because a stream that a dropped connection
/// abandons must leave the view open for the next connection to resume from.
pub fn documents(
    source: Arc<Mutex<Source>>,
    after: Option<Position>,
) -> impl Stream<Item = Result<Bytes, LimboError>> + Send + 'static {
    enum Next {
        Header,
        Events(Option<Position>),
        Projections(RowCursor),
        Done,
    }
    /// The next page of projection rows from the cursor, or the end document when no
    /// rows are left.
    fn projections_or_end(
        source: &mut Source,
        (index, after): RowCursor,
    ) -> Result<(Vec<u8>, Next), LimboError> {
        match source.projection_documents(index, after)? {
            Some((docs, next)) => Ok((docs, Next::Projections(next))),
            None => source.end_document().map(|doc| (doc, Next::Done)),
        }
    }
    futures::stream::unfold(Next::Header, move |next| {
        let source = source.clone();
        async move {
            let mut source = source.lock().expect("a checkpoint source panicked");
            let produced = match next {
                Next::Header => source
                    .header_document()
                    .map(|doc| (doc, Next::Events(after))),
                Next::Events(after) => match source.event_documents(after) {
                    Ok(Some((docs, last))) => Ok((docs, Next::Events(Some(last)))),
                    Ok(None) => projections_or_end(&mut source, (0, None)),
                    Err(e) => Err(e),
                },
                Next::Projections(cursor) => projections_or_end(&mut source, cursor),
                Next::Done => return None,
            };
            Some(match produced {
                Ok((doc, next)) => (Ok(Bytes::from(doc)), next),
                Err(e) => {
                    // The transport reports this only as a failed request, so the cause is
                    // logged here.
                    tracing::error!(
                        checkpoint = %source.id,
                        error = %e,
                        "reading the checkpoint view failed; ending the stream"
                    );
                    (Err(e), Next::Done)
                }
            })
        }
    })
}

/// The checkpoint a follower holds in its staging, which the handshake reports.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Staged {
    pub id: Uuid,
    /// The last event staged, or `None` before the first batch commits.
    pub through: Option<Position>,
    /// The `last_log_id` from the checkpoint's header document. Once this member has applied it,
    /// openraft would refuse the checkpoint, so its staging is stale. `None` when the header had
    /// none, or in staging written by older versions; either way it is treated as stale.
    #[serde(default)]
    pub last_log_id: Option<LogId<NodeId>>,
}

/// A checkpoint received in full: its events and projection rows are staged, and the rest is
/// here.
pub struct Received {
    pub(crate) id: Uuid,
    pub(crate) meta: SnapshotMeta<NodeId, Node>,
    pub(crate) purges: Vec<OngoingPurge>,
    pub(crate) config: BTreeMap<String, String>,
    pub(crate) projection_types: Vec<ProjectionType>,
}

impl Received {
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn meta(&self) -> &SnapshotMeta<NodeId, Node> {
        &self.meta
    }
}

/// Why [`receive`] did not end with a whole checkpoint. Whatever it staged before failing stays
/// staged, for a resume.
#[derive(Debug)]
pub enum ReceiveError {
    /// The stream failed or ended before the end document.
    Interrupted(String),
    /// The documents do not make a checkpoint.
    Malformed(String),
    /// Staging failed on this member.
    Storage(String),
}

impl std::fmt::Display for ReceiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interrupted(why) => write!(f, "the checkpoint stream was cut off: {why}"),
            Self::Malformed(why) => write!(f, "malformed checkpoint: {why}"),
            Self::Storage(why) => write!(f, "staging the checkpoint failed: {why}"),
        }
    }
}

impl std::error::Error for ReceiveError {}

fn malformed(why: impl Into<String>) -> ReceiveError {
    ReceiveError::Malformed(why.into())
}

fn storage(e: impl std::fmt::Display) -> ReceiveError {
    ReceiveError::Storage(e.to_string())
}

/// What a checkpoint reads from each document.
impl Document {
    fn meta(&self, name: &str) -> Result<&str, ReceiveError> {
        self.headers
            .get(name)
            .ok_or_else(|| malformed(format!("a document has no {name}")))
    }

    fn parsed<T: std::str::FromStr>(&self, name: &str) -> Result<T, ReceiveError> {
        let value = self.meta(name)?;
        value
            .parse()
            .map_err(|_| malformed(format!("{name} {value:?} does not parse")))
    }

    fn json<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<T, ReceiveError> {
        serde_json::from_str(self.meta(name)?)
            .map_err(|e| malformed(format!("{name} does not parse: {e}")))
    }

    /// The document's stored headers: every content header except the `es-meta-*` bookkeeping.
    fn stored_headers(&self) -> Headers<'static> {
        let mut stored = Headers::new();
        for (name, value) in self.content() {
            if !name.starts_with(bundle::ES_META_PREFIX) {
                stored.push(name.to_string(), value.to_string());
            }
        }
        stored
    }

    /// The projection row this document carries, and its type, which must be one of `types`.
    /// Its stored headers are found as [`Self::event`] finds an event's.
    fn projection_row(
        self,
        types: &[ProjectionType],
    ) -> Result<(ProjectionType, ProjectionRow), ReceiveError> {
        let named = self.meta(PROJECTION_TYPE)?;
        let projection_type = types
            .iter()
            .find(|projection_type| projection_type.name() == named)
            .cloned()
            .ok_or_else(|| {
                malformed(format!(
                    "a row of projection type {named:?}, which the header document does not list"
                ))
            })?;
        let stored = self.stored_headers();
        let row = ProjectionRow {
            id: self.meta(PROJECTION_ID)?.to_string(),
            source_index: self.parsed(SOURCE_INDEX)?,
            headers: serde_json::to_vec(&stored).map_err(storage)?,
            body: self.body.to_vec(),
            delete_after: match self.headers.get(DELETE_AFTER) {
                None => None,
                Some(_) => Some(self.parsed(DELETE_AFTER)?),
            },
            deleted_by: self.headers.get(DELETED_BY).map(str::to_string),
        };
        Ok((projection_type, row))
    }

    /// The event this document carries. Its stored headers are every header except the framing
    /// `Content-Length`, which comes first, and the `es-meta-*` bookkeeping.
    fn event(self) -> Result<StoredEvent, ReceiveError> {
        let stored = self.stored_headers();
        let field = |name: &str| {
            stored.get(name).map(str::to_string).ok_or_else(|| {
                malformed(format!(
                    "the event at {LOG_INDEX} {:?} has no {name}",
                    self.headers.get(LOG_INDEX)
                ))
            })
        };
        Ok(StoredEvent {
            id: field(bundle::ES_ID)?,
            log_index: self.parsed(LOG_INDEX)?,
            part: self.parsed(PART)?,
            topic: field(bundle::ES_TOPIC)?,
            event_kind: field(bundle::ES_EVENT_KIND)?,
            headers: serde_json::to_vec(&stored).map_err(storage)?,
            body: self.body.to_vec(),
            ingested_at: self.parsed(INGESTED_AT)?,
            delete_after: match self.headers.get(DELETE_AFTER) {
                None => None,
                Some(_) => Some(self.parsed(DELETE_AFTER)?),
            },
        })
    }
}

/// The checkpoint this member has staged, for the handshake.
pub async fn staged(db: &Handle) -> Result<Option<Staged>, ReceiveError> {
    let conn = db.read().await.map_err(storage)?;
    state_machine::read_staged(&conn).map_err(storage)
}

/// Discards the staged checkpoint if it is `id`'s: openraft declined to install it.
pub async fn discard(db: &Handle, id: Uuid) -> Result<(), ReceiveError> {
    let tx = db.begin().await.map_err(storage)?;
    if state_machine::read_staged(&tx)
        .map_err(storage)?
        .is_some_and(|staged| staged.id == id)
    {
        event_store::clear_staging(&tx).map_err(storage)?;
        state_machine::clear_staged(&tx).map_err(storage)?;
    }
    tx.commit().map_err(storage)
}

/// Events and projection rows received but not yet committed to the staging tables.
struct Batch {
    id: Uuid,
    through: Option<Position>,
    last_log_id: Option<LogId<NodeId>>,
    events: Vec<StoredEvent>,
    rows: Vec<(ProjectionType, ProjectionRow)>,
    bytes: usize,
}

impl Batch {
    fn is_full(&self) -> bool {
        self.events.len() + self.rows.len() >= STAGE_BATCH_DOCUMENTS
            || self.bytes >= STAGE_BATCH_BYTES
    }

    async fn commit(&mut self, db: &Handle) -> Result<(), ReceiveError> {
        if self.events.is_empty() && self.rows.is_empty() {
            return Ok(());
        }
        let tx = db.begin().await.map_err(storage)?;
        for event in self.events.drain(..) {
            event_store::stage(&tx, event).map_err(storage)?;
        }
        if !self.rows.is_empty() {
            projection::create_staging(&tx).map_err(storage)?;
        }
        for (projection_type, row) in self.rows.drain(..) {
            projection::stage(&tx, &projection_type, row).map_err(storage)?;
        }
        state_machine::write_staged(
            &tx,
            &Staged {
                id: self.id,
                through: self.through,
                last_log_id: self.last_log_id,
            },
        )
        .map_err(storage)?;
        self.bytes = 0;
        tx.commit().map_err(storage)
    }
}

/// Reads a checkpoint stream into the staging table, resuming the staged checkpoint if the
/// stream continues it, and returns once the end document checks out.
///
/// If the stream breaks, the complete documents received so far are committed before the error
/// is returned, so that the next connection resumes after them.
pub async fn receive<S, E>(db: &Handle, body: S) -> Result<Received, ReceiveError>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    receive_with_idle(db, body, IDLE_TIMEOUT).await
}

/// [`receive`], waiting at most `idle` for each chunk of the stream.
pub(super) async fn receive_with_idle<S, E>(
    db: &Handle,
    body: S,
    idle: std::time::Duration,
) -> Result<Received, ReceiveError>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    let mut body = std::pin::pin!(body);
    let mut reader = DocumentReader::default();

    let header = next_document(&mut reader, &mut body, idle, "no header document").await?;
    let id: Uuid = header.parsed(CHECKPOINT_ID)?;
    let events: u64 = header.parsed(EVENTS)?;
    let meta = SnapshotMeta {
        last_log_id: header.json(LAST_LOG_ID)?,
        last_membership: header.json(MEMBERSHIP)?,
        snapshot_id: id.to_string(),
    };
    let rows: u64 = header.parsed(PROJECTION_ROWS)?;
    let contents: Contents = serde_json::from_slice(&header.body)
        .map_err(|e| malformed(format!("the header document's body does not parse: {e}")))?;
    let projection_types = contents
        .projection_types
        .iter()
        .map(|name| ProjectionType::new_or_registry(name.as_str()).map_err(malformed))
        .collect::<Result<Vec<_>, _>>()?;

    let through = {
        let tx = db.begin().await.map_err(storage)?;
        let through = match state_machine::read_staged(&tx).map_err(storage)? {
            Some(staged) if staged.id == id => staged.through,
            other => {
                if let Some(dead) = other {
                    tracing::info!(dead = %dead.id, %id, "discarding a staged checkpoint");
                }
                event_store::clear_staging(&tx).map_err(storage)?;
                state_machine::write_staged(
                    &tx,
                    &Staged {
                        id,
                        through: None,
                        last_log_id: meta.last_log_id,
                    },
                )
                .map_err(storage)?;
                None
            }
        };
        tx.commit().map_err(storage)?;
        through
    };

    let mut batch = Batch {
        id,
        through,
        last_log_id: meta.last_log_id,
        events: Vec::new(),
        rows: Vec::new(),
        bytes: 0,
    };
    let mut previous: Option<Position> = None;
    loop {
        let doc = match next_document(
            &mut reader,
            &mut body,
            idle,
            "the stream ended before the end document",
        )
        .await
        {
            Ok(doc) => doc,
            Err(ReceiveError::Interrupted(why)) => {
                if let Err(e) = batch.commit(db).await {
                    return Err(ReceiveError::Storage(format!(
                        "{e}, after the stream was cut off: {why}"
                    )));
                }
                return Err(ReceiveError::Interrupted(why));
            }
            Err(e) => return Err(e),
        };
        let doc_id: Uuid = doc.parsed(CHECKPOINT_ID)?;
        if doc_id != id {
            return Err(malformed(format!(
                "a document of checkpoint {doc_id} inside checkpoint {id}"
            )));
        }
        if doc.headers.contains(END_ID) {
            let end_id: Uuid = doc.parsed(END_ID)?;
            let end_events: u64 = doc.parsed(EVENTS)?;
            let end_rows: u64 = doc.parsed(PROJECTION_ROWS)?;
            batch.commit(db).await?;
            let (staged, staged_rows) = {
                let conn = db.read().await.map_err(storage)?;
                (
                    event_store::count(&conn, event_store::STAGING_TABLE).map_err(storage)?,
                    projection::count_staged(&conn).map_err(storage)?,
                )
            };
            if end_id != id || end_events != events || staged != events {
                return Err(malformed(format!(
                    "the end document names checkpoint {end_id} with {end_events} events; \
                     checkpoint {id} promised {events}, and {staged} are staged"
                )));
            }
            if end_rows != rows || staged_rows != rows {
                return Err(malformed(format!(
                    "the end document counts {end_rows} projection rows; checkpoint {id} \
                     promised {rows}, and {staged_rows} are staged"
                )));
            }
            return Ok(Received {
                id,
                meta,
                purges: contents.purges,
                config: contents.config,
                projection_types,
            });
        }
        if doc.headers.contains(PROJECTION_TYPE) {
            let (projection_type, row) = doc.projection_row(&projection_types)?;
            batch.bytes += row.body.len();
            batch.rows.push((projection_type, row));
            if batch.is_full() {
                batch.commit(db).await?;
            }
            continue;
        }
        let event = doc.event()?;
        let position = (event.log_index, event.part);
        if previous.is_some_and(|previous| position <= previous) {
            return Err(malformed(format!(
                "event {position:?} is not past {previous:?}"
            )));
        }
        previous = Some(position);
        // Defensive: the handshake waits for the previous receive, so a stream normally starts
        // just past what is staged. One that starts earlier must not stage an event twice.
        if through.is_some_and(|through| position <= through) {
            continue;
        }
        batch.through = Some(position);
        batch.bytes += event.body.len();
        batch.events.push(event);
        if batch.is_full() {
            batch.commit(db).await?;
        }
    }
}

/// The next whole document of `body`, reading more of it as needed. A stream that fails, ends,
/// or sends nothing for `idle` is `Interrupted`; `ended` says why when it ends.
async fn next_document<S, E>(
    reader: &mut DocumentReader,
    body: &mut std::pin::Pin<&mut S>,
    idle: std::time::Duration,
    ended: &str,
) -> Result<Document, ReceiveError>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    loop {
        if let Some(doc) = reader.next_document().map_err(malformed)? {
            return Ok(doc);
        }
        match tokio::time::timeout(idle, body.next()).await {
            Ok(Some(Ok(chunk))) => reader.push(&chunk),
            Ok(Some(Err(e))) => return Err(ReceiveError::Interrupted(e.to_string())),
            Ok(None) => return Err(ReceiveError::Interrupted(ended.into())),
            Err(_) => {
                return Err(ReceiveError::Interrupted(format!(
                    "nothing arrived for {idle:?}"
                )))
            }
        }
    }
}
