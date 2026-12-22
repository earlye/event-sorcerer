//! Checkpoints: how a leader streams one to a follower, and how the follower stages and installs
//! it. See `docs/adr/0011-checkpoints-stream-as-mime-documents.md` for the decisions.
//!
//! # Wire format
//!
//! A checkpoint is a series of MIME documents (`crate::bundle::document`). Every document carries
//! `es-meta-checkpoint-id`. The events travel as their bundles (`event_store::BundleRow`): one
//! document per `es_bundles` row, whose body is the row's bytes verbatim, overwritten ranges
//! included, each followed by one document per event stored in it, which carries only the
//! event's bookkeeping. The follower rebuilds each event's stored headers by parsing its range
//! of the bundle's bytes (`bundle::part_headers`). A tombstone's range is shredded, so its
//! document carries its id, topic and kind instead, and its stored headers are an empty list.
//!
//! ```text
//! Content-Length: <n>                                  the header document
//! es-meta-checkpoint-id: <uuid>
//! es-meta-checkpoint-last-log-id: <LogId, JSON>
//! es-meta-checkpoint-membership: <StoredMembership, JSON>
//! es-meta-checkpoint-bundles: <count>
//! es-meta-checkpoint-events: <count>
//! es-meta-checkpoint-projection-rows: <count>
//!
//! {"purges":[...],"recalcs":[...],"config":{...},"projection_types":[...]}
//! Content-Length: <n>                                  one per bundle, in log_index order
//! es-meta-checkpoint-id: <uuid>
//! es-meta-bundle-log-index: <n>
//! es-meta-unstored-delete-after: <ms>                  absent when unset
//! es-meta-unstored-ranges: <[[start, end], ...], JSON> absent when unset
//!
//! <the bundle's stored bytes, verbatim>
//! Content-Length: 0                                    one per event of that bundle, by part
//! es-meta-checkpoint-id: <uuid>
//! es-meta-log-index: <n>
//! es-meta-part: <n>
//! es-meta-part-start: <offset>
//! es-meta-body-start: <offset>
//! es-meta-part-end: <offset>
//! es-meta-ingested-at: <ms>
//! es-meta-delete-after: <ms>                           absent when the event is never evicted,
//!                                                      or the tombstone never deleted
//! es-meta-event-deleted-by: <who>                      present only on a tombstone, with:
//! es-meta-event-id: <id>
//! es-meta-event-topic: <topic>
//! es-meta-event-kind: <kind>
//!
//! Content-Length: <n>                                  one per projection row, by type, then id
//! <the row's stored headers, in stored order>
//! es-meta-checkpoint-id: <uuid>
//! es-meta-projection-type: <type>
//! es-meta-projection-id: <id>
//! es-meta-source-index: <n>
//! es-meta-delete-after: <ms>                           absent when the row is never evicted
//! es-meta-projection-deleted-by: <uuid>                present only on a tombstone
//! es-meta-projection-upserted-at: <ms>
//! es-meta-projection-upserted-log-index: <n>
//! es-meta-projection-upserted-part: <n>
//!
//! <the row's body, verbatim>
//! Content-Length: 0                                    the end document
//! es-meta-checkpoint-id: <uuid>
//! es-meta-checkpoint-end-id: <uuid>
//! es-meta-checkpoint-bundles: <count>
//! es-meta-checkpoint-events: <count>
//! es-meta-checkpoint-projection-rows: <count>
//!
//! ```
//!
//! The end document, not the end of the stream, is what says the checkpoint is complete: a
//! checkpoint is often the start of a subscription, which goes on after it. Its counts must match
//! the bundles, events and projection rows received. `es-meta-` is reserved
//! (`crate::bundle::ES_META_PREFIX`), so a follower tells the store's bookkeeping from an event's
//! own headers by name.
//!
//! `projection_types` lists every projection type that the topic registry lists, the registry
//! itself included, and `es.consumers` once it has a table
//! (`crate::storage::registry::projection_types`). The install recreates exactly those tables, even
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
//!    leader sends the header document and then only the events past the staged position, with
//!    their bundles. The bundle at the staged position's log index is sent again, and the
//!    follower replaces the copy that it staged.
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
//! `install_snapshot` swaps the staged events and projection rows in with the purges, the TTL
//! recalculations, config and meta, in one transaction.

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
use crate::bundle::PartSpan;
use crate::storage::bundle_files::PinGuard;
use crate::storage::event_store;
use crate::storage::event_store::BundleRow;
use crate::storage::event_store::EventRow;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::OngoingRecalc;
use crate::storage::event_store::Position;
use crate::storage::event_store::Unstored;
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
pub const BUNDLES: &str = "es-meta-checkpoint-bundles";
pub const BUNDLE_LOG_INDEX: &str = "es-meta-bundle-log-index";
pub const UNSTORED_DELETE_AFTER: &str = "es-meta-unstored-delete-after";
pub const UNSTORED_RANGES: &str = "es-meta-unstored-ranges";
pub const PART_START: &str = "es-meta-part-start";
pub const BODY_START: &str = "es-meta-body-start";
pub const PART_END: &str = "es-meta-part-end";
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
pub const EVENT_DELETED_BY: &str = "es-meta-event-deleted-by";
pub const EVENT_ID: &str = "es-meta-event-id";
pub const EVENT_TOPIC: &str = "es-meta-event-topic";
pub const EVENT_KIND: &str = "es-meta-event-kind";
pub const UPSERTED_AT: &str = "es-meta-projection-upserted-at";
pub const UPSERTED_LOG_INDEX: &str = "es-meta-projection-upserted-log-index";
pub const UPSERTED_PART: &str = "es-meta-projection-upserted-part";

/// Bundles, with their events, per item of the leader's stream, and per read of its view; and
/// projection rows per item.
const SEND_PAGE: u64 = 32;

/// The follower commits its staging once it holds this many bundles, events and projection rows
/// together, or this many body and bundle bytes.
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
    /// The bundle and event counts, counted on first use rather than when the view opens:
    /// `get_current_snapshot`, which opens it, runs on the task that applies entries, and a count
    /// reads every row.
    counts: Option<(u64, u64)>,
    /// The projection types the registry lists, and their total row count, read on first use
    /// like `counts`.
    projections: Option<(Vec<ProjectionType>, u64)>,
    /// The bundles of `view`'s snapshot, pinned until the checkpoint ends: while a pin is held,
    /// a sweep neither unlinks nor scrubs the bundle's file, so the stream reads the bytes that
    /// the snapshot's rows describe (`crate::storage::bundle_files`).
    _pins: PinGuard,
}

impl Source {
    /// `last_log_id` and `last_membership` must have been read inside `view`, and `pins` taken
    /// for the bundles that `view` lists before anything could remove their files.
    pub(crate) fn new(
        view: View,
        last_log_id: Option<LogId<NodeId>>,
        last_membership: StoredMembership<NodeId, Node>,
        pins: PinGuard,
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
            counts: None,
            projections: None,
            _pins: pins,
        }
    }

    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn meta(&self) -> &SnapshotMeta<NodeId, Node> {
        &self.meta
    }

    /// How many bundles and events the checkpoint carries.
    fn counts(&mut self) -> Result<(u64, u64), LimboError> {
        if let Some(counts) = self.counts {
            return Ok(counts);
        }
        let counts = (
            event_store::count(&self.view, event_store::BUNDLES_TABLE)?,
            event_store::count(&self.view, event_store::EVENTS_TABLE)?,
        );
        self.counts = Some(counts);
        Ok(counts)
    }

    /// Adds the bundle and event counts to `headers`.
    fn push_counts(&mut self, headers: &mut Headers) -> Result<(), LimboError> {
        let (bundles, events) = self.counts()?;
        headers.push(BUNDLES, bundles.to_string());
        headers.push(EVENTS, events.to_string());
        Ok(())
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
            recalcs: event_store::read_recalcs(&self.view)?,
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
        self.push_counts(&mut headers)?;
        headers.push(PROJECTION_ROWS, self.projection_rows()?.to_string());
        let mut out = Vec::new();
        write_document(&mut out, &Headers::new(), &headers, &body);
        Ok(out)
    }

    fn end_document(&mut self) -> Result<Vec<u8>, LimboError> {
        let mut headers = Headers::new();
        headers.push(CHECKPOINT_ID, self.id.to_string());
        headers.push(END_ID, self.id.to_string());
        self.push_counts(&mut headers)?;
        headers.push(PROJECTION_ROWS, self.projection_rows()?.to_string());
        let mut out = Vec::new();
        write_document(&mut out, &Headers::new(), &headers, &[]);
        Ok(out)
    }

    /// The next page of bundle documents, each followed by its events' documents, for the events
    /// past `after`; and the position past the last bundle sent, or `None` once there are no more.
    ///
    /// A page starts at the bundle at `after`'s log index, which is sent again with only its
    /// events past `after`, unless `after` is already past every part of it.
    fn event_documents(
        &self,
        after: Option<Position>,
    ) -> Result<Option<(Vec<u8>, Position)>, LimboError> {
        let from = match after {
            None => 0,
            Some((index, u32::MAX)) => index.saturating_add(1),
            Some((index, _)) => index,
        };
        let page =
            event_store::read_bundles(&self.view, event_store::BUNDLES_TABLE, from, SEND_PAGE)?;
        let Some(last) = page.last() else {
            return Ok(None);
        };
        let last = event_store::end_of(last.log_index);
        let mut out = Vec::new();
        for bundle in page {
            let after_part = match after {
                Some((index, part)) if index == bundle.log_index => Some(part),
                _ => None,
            };
            let events = event_store::rows_at(&self.view, bundle.log_index, after_part)?;
            let mut meta = Headers::new();
            meta.push(CHECKPOINT_ID, self.id.to_string());
            meta.push(BUNDLE_LOG_INDEX, bundle.log_index.to_string());
            if let Some(unstored) = &bundle.unstored {
                meta.push(UNSTORED_DELETE_AFTER, unstored.delete_after.to_string());
                meta.push(
                    UNSTORED_RANGES,
                    serde_json::to_string(&unstored.ranges).map_err(json_error)?,
                );
            }
            write_document(&mut out, &Headers::new(), &meta, &bundle.bytes);
            for event in events {
                let mut meta = Headers::new();
                meta.push(CHECKPOINT_ID, self.id.to_string());
                meta.push(LOG_INDEX, event.log_index.to_string());
                meta.push(PART, event.part.to_string());
                meta.push(PART_START, event.span.start().to_string());
                meta.push(BODY_START, event.span.body_start().to_string());
                meta.push(PART_END, event.span.end().to_string());
                meta.push(INGESTED_AT, event.ingested_at.to_string());
                if let Some(delete_after) = event.delete_after {
                    meta.push(DELETE_AFTER, delete_after.to_string());
                }
                if let Some(deleted_by) = event.deleted_by {
                    meta.push(EVENT_DELETED_BY, deleted_by);
                    meta.push(EVENT_ID, event.id);
                    meta.push(EVENT_TOPIC, event.topic);
                    meta.push(EVENT_KIND, event.event_kind);
                }
                write_document(&mut out, &Headers::new(), &meta, &[]);
            }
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
                meta.push(UPSERTED_AT, row.upserted_at.to_string());
                meta.push(UPSERTED_LOG_INDEX, row.upserted_log_index.to_string());
                meta.push(UPSERTED_PART, row.upserted_part.to_string());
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
/// and would never finish that purge as leader. The ongoing TTL recalculations
/// (`es_ttl_recalcs`) are carried for the same reason. The group configuration is carried
/// because it is projected from `group.configured` events, which may since have been evicted.
/// `projection_types` names the tables that the install recreates. It is required: a header
/// document without it is malformed, rather than read as a group with no projection types,
/// which would drop the follower's registry.
#[derive(Serialize, Deserialize)]
struct Contents {
    purges: Vec<OngoingPurge>,
    recalcs: Vec<OngoingRecalc>,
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
    pub(crate) recalcs: Vec<OngoingRecalc>,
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

/// What a checkpoint reads from each document. A trait, because [`Document`] belongs to the
/// wire crate.
trait CheckpointDocument: Sized {
    fn meta(&self, name: &str) -> Result<&str, ReceiveError>;
    fn parsed<T: std::str::FromStr>(&self, name: &str) -> Result<T, ReceiveError>;
    fn json<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<T, ReceiveError>;
    fn stored_headers(&self) -> Headers<'static>;
    fn projection_row(
        self,
        types: &[ProjectionType],
    ) -> Result<(ProjectionType, ProjectionRow), ReceiveError>;
    fn bundle(self) -> Result<BundleRow, ReceiveError>;
    fn event(self, stored_in: &BundleRow) -> Result<EventRow, ReceiveError>;
}

impl CheckpointDocument for Document {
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
            upserted_at: self.parsed(UPSERTED_AT)?,
            upserted_log_index: self.parsed(UPSERTED_LOG_INDEX)?,
            upserted_part: self.parsed(UPSERTED_PART)?,
        };
        Ok((projection_type, row))
    }

    /// The bundle this document carries: its body is the bundle's stored bytes.
    ///
    /// Its unstored ranges come as two headers, which must come together, and each range must lie
    /// within the bytes.
    fn bundle(self) -> Result<BundleRow, ReceiveError> {
        let log_index: u64 = self.parsed(BUNDLE_LOG_INDEX)?;
        let unstored = match (
            self.headers.contains(UNSTORED_DELETE_AFTER),
            self.headers.contains(UNSTORED_RANGES),
        ) {
            (false, false) => None,
            (true, true) => Some(Unstored {
                delete_after: self.parsed(UNSTORED_DELETE_AFTER)?,
                ranges: self.json(UNSTORED_RANGES)?,
            }),
            _ => {
                return Err(malformed(format!(
                    "the bundle at log index {log_index} carries only one of \
                     {UNSTORED_DELETE_AFTER} and {UNSTORED_RANGES}"
                )))
            }
        };
        let len = self.body.len();
        if let Some(&(start, end)) = unstored
            .iter()
            .flat_map(|u| &u.ranges)
            .find(|&&(start, end)| start > end || end > len)
        {
            return Err(malformed(format!(
                "the bundle at log index {log_index} has unstored range ({start}, {end}), which \
                 is out of order or outside its {len} bytes"
            )));
        }
        Ok(BundleRow {
            log_index,
            bytes: self.body.to_vec(),
            unstored,
        })
    }

    /// The event this document describes, which is stored in `stored_in`. Its stored headers are
    /// parsed from its range of the bundle's bytes, which is how `apply()` parsed them. A
    /// tombstone's are an empty list, and its id, topic and kind come from the document. A
    /// tombstone without `es-meta-delete-after` is kept until something else removes it: its
    /// topic's `tombstoneTtl` is `null`, never (ADR 0023).
    fn event(self, stored_in: &BundleRow) -> Result<EventRow, ReceiveError> {
        let log_index: u64 = self.parsed(LOG_INDEX)?;
        if log_index != stored_in.log_index {
            return Err(malformed(format!(
                "an event at log index {log_index} follows the bundle at {}",
                stored_in.log_index
            )));
        }
        let (start, body_start, end) = (
            self.parsed(PART_START)?,
            self.parsed(BODY_START)?,
            self.parsed(PART_END)?,
        );
        let span = PartSpan::new(start, body_start, end)
            .filter(|span| span.end() <= stored_in.bytes.len())
            .ok_or_else(|| {
                malformed(format!(
                    "the event at log index {log_index} has range ({start}, {body_start}, \
                     {end}), which is out of order or outside its bundle of {} bytes",
                    stored_in.bytes.len()
                ))
            })?;
        let delete_after = match self.headers.get(DELETE_AFTER) {
            None => None,
            Some(_) => Some(self.parsed(DELETE_AFTER)?),
        };
        if let Some(deleted_by) = self.headers.get(EVENT_DELETED_BY) {
            return Ok(EventRow {
                id: self.meta(EVENT_ID)?.to_string(),
                log_index,
                part: self.parsed(PART)?,
                topic: self.meta(EVENT_TOPIC)?.to_string(),
                event_kind: self.meta(EVENT_KIND)?.to_string(),
                headers: crate::storage::event_store::tombstone_headers(),
                span,
                ingested_at: self.parsed(INGESTED_AT)?,
                delete_after,
                deleted_by: Some(deleted_by.to_string()),
            });
        }
        let stored = bundle::part_headers(&stored_in.bytes, span).map_err(|e| {
            malformed(format!(
                "the event at log index {log_index} does not parse from its bundle: {e}"
            ))
        })?;
        let field = |name: &str| {
            stored.get(name).map(str::to_string).ok_or_else(|| {
                malformed(format!("the event at log index {log_index} has no {name}"))
            })
        };
        Ok(EventRow {
            id: field(bundle::ES_ID)?,
            log_index,
            part: self.parsed(PART)?,
            topic: field(bundle::ES_TOPIC)?,
            event_kind: field(bundle::ES_EVENT_KIND)?,
            headers: serde_json::to_vec(&stored).map_err(storage)?,
            span,
            ingested_at: self.parsed(INGESTED_AT)?,
            delete_after,
            deleted_by: None,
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
    bundles: Vec<BundleRow>,
    events: Vec<EventRow>,
    rows: Vec<(ProjectionType, ProjectionRow)>,
    bytes: usize,
}

impl Batch {
    fn is_full(&self) -> bool {
        self.bundles.len() + self.events.len() + self.rows.len() >= STAGE_BATCH_DOCUMENTS
            || self.bytes >= STAGE_BATCH_BYTES
    }

    async fn commit(&mut self, db: &Handle) -> Result<(), ReceiveError> {
        if self.bundles.is_empty() && self.events.is_empty() && self.rows.is_empty() {
            return Ok(());
        }
        let tx = db.begin().await.map_err(storage)?;
        for row in self.bundles.drain(..) {
            event_store::insert_bundle(&tx, event_store::STAGING_BUNDLES_TABLE, row)
                .map_err(storage)?;
        }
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
    let bundles: u64 = header.parsed(BUNDLES)?;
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
        .map(|name| ProjectionType::new_or_reserved(name.as_str()).map_err(malformed))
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
        bundles: Vec::new(),
        events: Vec::new(),
        rows: Vec::new(),
        bytes: 0,
    };
    let mut previous: Option<Position> = None;
    // The bundle whose events the stream is sending: every event document follows its bundle's.
    let mut current: Option<BundleRow> = None;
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
            let end_bundles: u64 = doc.parsed(BUNDLES)?;
            let end_events: u64 = doc.parsed(EVENTS)?;
            let end_rows: u64 = doc.parsed(PROJECTION_ROWS)?;
            batch.commit(db).await?;
            let (staged_bundles, staged, staged_rows) = {
                let conn = db.read().await.map_err(storage)?;
                (
                    event_store::count(&conn, event_store::STAGING_BUNDLES_TABLE)
                        .map_err(storage)?,
                    event_store::count(&conn, event_store::STAGING_TABLE).map_err(storage)?,
                    projection::count_staged(&conn).map_err(storage)?,
                )
            };
            if end_bundles != bundles || staged_bundles != bundles {
                return Err(malformed(format!(
                    "the end document counts {end_bundles} bundles; checkpoint {id} promised \
                     {bundles}, and {staged_bundles} are staged"
                )));
            }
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
                recalcs: contents.recalcs,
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
        if doc.headers.contains(BUNDLE_LOG_INDEX) {
            let bundle = doc.bundle()?;
            if let Some(before) = &current {
                if bundle.log_index <= before.log_index {
                    return Err(malformed(format!(
                        "bundle {} is not past bundle {}",
                        bundle.log_index, before.log_index
                    )));
                }
            }
            batch.bytes += bundle.bytes.len();
            batch.bundles.push(bundle.clone());
            current = Some(bundle);
            if batch.is_full() {
                batch.commit(db).await?;
            }
            continue;
        }
        let Some(stored_in) = &current else {
            return Err(malformed("an event document before any bundle document"));
        };
        let event = doc.event(stored_in)?;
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
