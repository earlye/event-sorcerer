//! `RaftStateMachine`/`RaftSnapshotBuilder`, backed by the `es_raft_state_machine_meta`,
//! `es_bundles`, `es_events`, `es_link_edges`, `es_evict_purges`, `es_ttl_recalcs`,
//! `es_group_config`, `es_checkpoint_staging`, `es_checkpoint_staging_bundles`, `es_archive_index` and
//! `es_pending_scrub` tables of the group db (`turso_db`). The last two are member-local and hold
//! no replicated state; see `docs/adr/0027-archived-bundle-bodies-are-member-local.md`.
//!
//! The state machine's state *is* the event store (`event_store`): `apply()` demuxes each
//! entry's bundle into it through Gate 2 (`demux`). The store keeps the bundle's bytes as
//! logged in a file named for its log index, and each event points into them by byte range, so
//! the bytes outlive the log's compaction for as long as an event stored in them lives
//! (`docs/adr/0029-hot-bundle-bytes-live-in-files.md`). A purge records an evicted event's range
//! in `es_pending_scrub` in the same transaction that deletes its row, and a sweep overwrites it in
//! the file afterwards. The parts that never
//! became events are overwritten when the entry is applied, unless the group sets a retention
//! for them, in which case they stay until a TTL chunk passes that retention; see
//! `docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`.
//!
//! A checkpoint is the event store itself, read through a view and streamed; nothing persists
//! one. See `crate::storage::checkpoint`.

use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft::storage::Snapshot;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::RaftLogId;
use openraft::RaftTypeConfig;
use openraft::SnapshotMeta;
use openraft::StorageError;
use openraft::StorageIOError;
use openraft::StoredMembership;
use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use eaux_sql_builder::state::NoRows;
use eaux_sql_builder::turso;
use eaux_sql_builder::{col, val, Column, ColumnType, Detached, Ident};
use futures::Stream;
use serde::Serialize;
use tokio::sync::broadcast;

use crate::bundle::Bundle;
use crate::group_config;
use crate::group_config::RaftTimeoutsWatch;
use crate::storage::archive;
use crate::storage::archive::read_pending_scrub;
use crate::storage::archive::PendingScrub;
use crate::storage::archive::PendingScrubCursor;
use crate::storage::archive::SweepReport;
use crate::storage::bundle_files;
use crate::storage::checkpoint;
use crate::storage::checkpoint::CheckpointData;
use crate::storage::checkpoint::ReceiveError;
use crate::storage::checkpoint::Received;
use crate::storage::checkpoint::Source;
use crate::storage::checkpoint::Staged;
use crate::storage::demux;
use crate::storage::demux::Announcements;
use crate::storage::event_store;
use crate::storage::event_store::EventRange;
use crate::storage::event_store::ExpiredEvent;
use crate::storage::event_store::OngoingPurge;
use crate::storage::event_store::OngoingRecalc;
use crate::storage::event_store::Position;
use crate::storage::event_store::Probe;
use crate::storage::event_store::Seek;
use crate::storage::event_store::StoredEvent;
use crate::storage::pack;
use crate::storage::projection;
use crate::storage::projection::ProjectionRow;
use crate::storage::projection::ProjectionWrite;
use crate::storage::registry;
use crate::storage::registry::TopicEntry;
use crate::storage::turso_db::Conn;
use crate::storage::turso_db::Handle;
use crate::storage::turso_db::SqlExt;
use crate::storage::turso_db::TursoStatement;
use crate::storage::turso_db::Tx;
use crate::storage::unbox;
use crate::storage::HelperResult;
use crate::topic::ProjectionType;
use crate::types::AppResponse;
use crate::types::GroupId;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// How many events a search for a time reads each time it holds the db.
const SEEK_PAGE: u64 = 1024;

/// The tables this store writes, and nothing else does.
pub const TABLES: &[&str] = &[
    "es_raft_state_machine_meta",
    event_store::BUNDLES_TABLE,
    event_store::EVENTS_TABLE,
    event_store::LINK_EDGES_TABLE,
    event_store::PURGES_TABLE,
    event_store::RECALCS_TABLE,
    event_store::GROUP_CONFIG_TABLE,
    event_store::STAGING_TABLE,
    event_store::STAGING_BUNDLES_TABLE,
    event_store::ARCHIVE_INDEX_TABLE,
    event_store::PENDING_SCRUB_TABLE,
    event_store::BUNDLE_LOCATOR_TABLE,
];

const SM_META: Ident = Ident::from_static("es_raft_state_machine_meta");
const KEY: Ident = Ident::from_static("key");
const VALUE_JSON: Ident = Ident::from_static("value_json");

/// This store's schema, the event store's included, as statements to run in order.
pub fn init_statements() -> Vec<TursoStatement<NoRows>> {
    let meta = turso::create_table(Detached, SM_META)
        .if_not_exists()
        .column(Column::new(KEY, ColumnType::Text).primary_key())
        .column(Column::new(VALUE_JSON, ColumnType::Blob).not_null())
        .build();
    std::iter::once(meta)
        .chain(event_store::init_statements())
        .collect()
}

/// Meta-table keys as constants rather than bare string literals scattered across call sites —
/// a typo here is a compile error instead of `read_sm_meta` silently returning `Ok(None)`.
const META_LAST_APPLIED_LOG: &str = "last_applied_log";
const META_LAST_MEMBERSHIP: &str = "last_membership";
/// The [`Staged`] checkpoint that this member is receiving, if any.
const META_STAGED_CHECKPOINT: &str = "staged_checkpoint";
/// The log index of the latest entry that completed a chain purge. Every entry that carried an
/// evicted event comes before it, so a member that purges its log through this index holds no
/// log copy of any evicted event.
const META_COMPACT_THROUGH: &str = "compact_through";

/// What a member reads to decide whether copies of evicted events are left on it: the log index
/// it must compact through, the checkpoint it has staged, and the last log id it has applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Residue {
    pub(crate) compact_through: Option<u64>,
    pub(crate) staged: Option<Staged>,
    pub(crate) last_applied: Option<LogId<NodeId>>,
}

impl Residue {
    /// Is the staged checkpoint one that openraft would refuse to install? A checkpoint that
    /// ends at or before what this member has applied is. Staging without a `last_log_id`,
    /// which older versions wrote, is treated the same way.
    pub(crate) fn staging_is_stale(&self) -> bool {
        self.staged.is_some_and(|staged| match staged.last_log_id {
            None => true,
            Some(last) => Some(last) <= self.last_applied,
        })
    }
}

/// One event that links to a target, and the link key it links under. A source that links to
/// the same target under two keys is two `Link`s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    pub key: String,
    pub source: StoredEvent,
}

/// Same ownership shape as `LogStore` (a `Handle`, `Clone`, traits implemented directly on the
/// type) rather than requiring callers to wrap this in an external `Arc` — the two stores are
/// meant to be parallel abstractions over the group db, so they share one calling convention
/// instead of two.
#[derive(Clone)]
pub struct StateMachineStore {
    db: Handle,
    /// The group this store belongs to. Gate 2 accepts a `group.configured` event only on this
    /// group's topic.
    group: GroupId,
    /// Held from the start of a checkpoint receive until openraft has installed or declined it.
    /// There is one staging table, and a second leader's stream would otherwise discard the
    /// staging that a first one's install is about to swap in.
    receiving: Arc<tokio::sync::Mutex<()>>,
    /// The live feed of projection writes to every type in the group, sent to only after the
    /// transaction that made them commits. A subscriber that falls more than
    /// [`PROJECTION_FEED_CAPACITY`] writes behind, counting writes to every type, misses some,
    /// and reads the current rows again.
    projection_writes: broadcast::Sender<Arc<ProjectionWrite>>,
    /// The live feed of the events that TTL chunks expired, in one batch for each committed
    /// `apply`. It is in memory only, and a subscriber that falls more than
    /// [`EXPIRY_FEED_CAPACITY`] batches behind misses some
    /// (`docs/adr/0034-event-expiry-notices-are-ephemeral.md`).
    expiries: broadcast::Sender<Arc<[ExpiredEvent]>>,
    /// Receives the applied `raft-timeouts` value after each `apply` and checkpoint install.
    /// `None` until a node sets it.
    raft_timeouts: Option<Arc<std::sync::Mutex<RaftTimeoutsWatch>>>,
}

/// How many projection writes the live feed holds for its slowest subscriber.
pub const PROJECTION_FEED_CAPACITY: usize = 1024;

/// How many batches of expired events the live feed holds for its slowest subscriber.
pub const EXPIRY_FEED_CAPACITY: usize = 64;

impl StateMachineStore {
    pub fn new(db: Handle, group: GroupId) -> Self {
        Self {
            db,
            group,
            receiving: Arc::default(),
            projection_writes: broadcast::channel(PROJECTION_FEED_CAPACITY).0,
            expiries: broadcast::channel(EXPIRY_FEED_CAPACITY).0,
            raft_timeouts: None,
        }
    }

    /// Reports to `watch` what this store, and each clone made from it after this call, applies.
    pub(crate) fn watch_raft_timeouts(&mut self, watch: RaftTimeoutsWatch) {
        self.raft_timeouts = Some(Arc::new(std::sync::Mutex::new(watch)));
    }

    /// Commits `tx`. The watch then receives the `raft-timeouts` value that `tx` left. The value
    /// is only used for a warning, so a failure to read it is logged and `tx` still commits.
    fn commit_applied(&self, tx: Tx) -> HelperResult<()> {
        let Some(watch) = &self.raft_timeouts else {
            tx.commit().map_err(to_io)?;
            return Ok(());
        };
        let value = event_store::config_value(&tx, group_config::RAFT_TIMEOUTS_KEY);
        tx.commit().map_err(to_io)?;
        match value {
            Ok(value) => {
                watch
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .observe(value);
            }
            Err(e) => tracing::warn!(
                group = %self.group,
                key = group_config::RAFT_TIMEOUTS_KEY,
                error = %e,
                "could not read the applied value, so not checking whether a restart would \
                 change the RAFT timeouts"
            ),
        }
        Ok(())
    }

    /// A receiver of the projection writes that commit from now on.
    pub fn projection_writes(&self) -> broadcast::Receiver<Arc<ProjectionWrite>> {
        self.projection_writes.subscribe()
    }

    /// A receiver of the batches of events that expire from now on.
    pub fn event_expiries(&self) -> broadcast::Receiver<Arc<[ExpiredEvent]>> {
        self.expiries.subscribe()
    }

    /// Sends `announcements`, which have committed, to the live feeds. Having no subscriber is
    /// not an error.
    fn announce(&self, announcements: Announcements) {
        for write in announcements.writes {
            let _ = self.projection_writes.send(Arc::new(write));
        }
        if !announcements.expired.is_empty() {
            let _ = self.expiries.send(announcements.expired.into());
        }
    }

    /// Stores a bundle of bypassed writes on the leader, in one transaction of its own, and
    /// announces what changed once it commits; see [`demux::store_bypassed`]. The response
    /// reports the last log index applied here as its index, since a bypassed write has no log
    /// entry. Returns the rows that changed, for the leader to push to its followers.
    pub(crate) async fn store_bypassed(
        &self,
        bundle: Bundle<'_>,
    ) -> anyhow::Result<(AppResponse, Vec<(ProjectionType, ProjectionRow)>)> {
        let mut tx = self.db.begin().await?;
        let index = read_sm_meta::<LogId<NodeId>>(&tx, META_LAST_APPLIED_LOG)
            .map_err(unbox)?
            .map_or(0, |log_id| log_id.index);
        let mut writes = Vec::new();
        let stored = demux::store_bypassed(&mut tx, index, bundle, &mut writes)?;
        tx.commit()?;
        self.announce(Announcements {
            writes,
            ..Default::default()
        });
        Ok(stored)
    }

    /// Stores rows of bypassed writes that the leader pushed, in one transaction, through the
    /// ordering guard. It announces each row that won the guard once it commits. A row whose
    /// type has no table here, because this member has not applied the type's `topic.created`,
    /// stores none of them: the error names the type, and this member lacks the rows until it
    /// next installs a checkpoint.
    ///
    /// The only thing it recomputes is whether the type keeps tombstones, from this member's
    /// registry. A push is not ordered against the log, so while a `topic.changed` that moves
    /// `tombstoneTtl` between zero and a positive value has applied on one member and not
    /// the other, a pushed delete can leave a tombstone on one and no row on the other. ADR 0020
    /// already accepts that pushed rows can differ between members until the member next
    /// installs a checkpoint, which may not happen soon.
    pub(crate) async fn store_pushed(
        &self,
        rows: Vec<(ProjectionType, ProjectionRow)>,
    ) -> anyhow::Result<Result<(), String>> {
        let tx = self.db.begin().await?;
        let mut writes = Vec::new();
        for (projection_type, row) in rows {
            if !projection::table_exists_for(&tx, &projection_type)? {
                tx.rollback()?;
                return Ok(Err(format!(
                    "projection type {projection_type} has no table on this member"
                )));
            }
            let tombstone_ttl = registry::tombstone_ttl(&tx, projection_type.name())?;
            if projection::write_row(&tx, &projection_type, row.clone(), tombstone_ttl)? {
                writes.push(ProjectionWrite::stored(projection_type, row, true));
            }
        }
        tx.commit()?;
        self.announce(Announcements {
            writes,
            ..Default::default()
        });
        Ok(Ok(()))
    }

    /// Waits for any other checkpoint receive to finish. Hold the guard across
    /// [`Self::receive_checkpoint`], the install, and [`Self::discard_checkpoint`].
    pub async fn lock_receiving(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.receiving.clone().lock_owned().await
    }

    /// Every live event, in position order: what tests poll to confirm convergence. Tombstones
    /// are left out, although a checkpoint carries them; `event_store::read_page` returns every
    /// row.
    pub async fn read_events(&self) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_all(&conn).map_err(anyhow::Error::from)
    }

    /// The event with this id in `topic`, if this member has it stored.
    pub async fn read_event(&self, topic: &str, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_one(&conn, topic, id).map_err(anyhow::Error::from)
    }

    /// The event with this id, in whatever topic it is stored, if this member has it.
    pub async fn read_event_by_id(&self, id: &str) -> anyhow::Result<Option<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_by_id(&conn, id).map_err(anyhow::Error::from)
    }

    /// The events that link to the event `target_id` in `topic`, each with the link key it
    /// matched under, or `None` if `topic` holds no such event. Both queries run under the same
    /// `read()` lock, so no apply can land between them.
    pub async fn links_to(
        &self,
        topic: &str,
        target_id: &str,
        link_key: Option<&str>,
    ) -> anyhow::Result<Option<Vec<Link>>> {
        let conn = self.db.read().await?;
        if event_store::read_one(&conn, topic, target_id)?.is_none() {
            return Ok(None);
        }
        let links = event_store::links_to(&conn, target_id, link_key)?;
        Ok(Some(
            links
                .into_iter()
                .map(|(key, source)| Link { key, source })
                .collect(),
        ))
    }

    /// The events this member has stored in `topic` within `range`, in position order.
    pub async fn read_range(
        &self,
        topic: &str,
        range: &EventRange,
    ) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_range(&conn, topic, range).map_err(anyhow::Error::from)
    }

    /// At most `limit` events past `after`, in `topic` or in every topic, in position order.
    pub async fn read_after(
        &self,
        topic: Option<&str>,
        after: Option<Position>,
        limit: u64,
    ) -> anyhow::Result<Vec<StoredEvent>> {
        let conn = self.db.read().await?;
        event_store::read_after(&conn, topic, after, limit).map_err(anyhow::Error::from)
    }

    /// The position of the first event ingested at or after `ingested_at`, in `topic` or in every
    /// topic, looking at least up to log index `through`. The db is released between pages, so
    /// that a long search does not hold up `apply()` or other reads.
    pub async fn first_ingested_at_or_after(
        &self,
        topic: Option<&str>,
        ingested_at: i64,
        through: Option<u64>,
    ) -> anyhow::Result<Option<Position>> {
        self.search_ingested_at(topic, ingested_at, through, SEEK_PAGE)
            .await
    }

    /// [`Self::first_ingested_at_or_after`], `page` events at a time.
    async fn search_ingested_at(
        &self,
        topic: Option<&str>,
        ingested_at: i64,
        through: Option<u64>,
        page: u64,
    ) -> anyhow::Result<Option<Position>> {
        let mut after = None;
        loop {
            let conn = self.db.read().await?;
            match event_store::seek_ingested_at(&conn, topic, ingested_at, after, page)? {
                Seek::Found(position) => return Ok(Some(position)),
                Seek::More(last) if through.is_some_and(|through| last.0 <= through) => {
                    after = Some(last);
                }
                Seek::More(_) | Seek::End => return Ok(None),
            }
        }
    }

    /// How many events lie past `after`, in `topic` or in every topic, up to `cap`.
    pub async fn count_after(
        &self,
        topic: Option<&str>,
        after: Option<Position>,
        cap: u64,
    ) -> anyhow::Result<u64> {
        let conn = self.db.read().await?;
        event_store::count_after(&conn, topic, after, cap).map_err(anyhow::Error::from)
    }

    /// Is there any row in `table` that a chunk with this cutoff would remove?
    ///
    /// The `ttl-manager` loop's probe. A read from outside `apply()`, and advisory: it decides
    /// only whether to propose a chunk, never what a chunk removes.
    pub async fn probe(&self, table: &str, cutoff: i64) -> anyhow::Result<Probe> {
        let conn = self.db.read().await?;
        event_store::probe(&conn, table, cutoff).map_err(anyhow::Error::from)
    }

    /// One archive step: move the bodies of eligible bundles into an archive file
    /// ([`crate::storage::archive::run`]). Does nothing when this member has no archive or its
    /// `archive_after` is unset. `now_ms` is this member's own clock.
    pub async fn archive(
        &self,
        now_ms: i64,
        max_bundles: u64,
    ) -> anyhow::Result<crate::storage::ArchiveReport> {
        crate::storage::archive::run(&self.db, now_ms, max_bundles).await
    }

    /// Pack the surviving bytes of the bundle and pack files `files` into one new pack file
    /// ([`crate::storage::pack::compact`]).
    pub async fn compact(
        &self,
        files: &[String],
    ) -> Result<crate::storage::CompactReport, crate::storage::CompactError> {
        crate::storage::pack::compact(&self.db, files).await
    }

    /// One sweep of the bundle files: overwrite, in the hot, pack and archive files, the ranges that
    /// purges have recorded ([`crate::storage::archive::sweep_shreds`]), then remove the files
    /// that nothing needs ([`crate::storage::archive::collect_orphans`]). A file that a
    /// checkpoint is streaming waits for a later sweep. A purge has reached the files only
    /// once it has run. Opening the db runs it once, and `EventSorcererNode` runs it every few
    /// seconds.
    pub async fn sweep_bundle_files(&self) -> anyhow::Result<SweepReport> {
        let tx = self.db.begin().await?;
        let report = sweep_bundle_files(&tx)?;
        tx.commit()?;
        Ok(report)
    }

    /// Every ongoing chain purge, in request order.
    pub async fn read_purges(&self) -> anyhow::Result<Vec<OngoingPurge>> {
        let conn = self.db.read().await?;
        event_store::read_purges(&conn).map_err(anyhow::Error::from)
    }

    /// The oldest ongoing chain purge: the purge loop's read, advisory like [`Self::probe`].
    pub async fn first_purge(&self) -> anyhow::Result<Option<OngoingPurge>> {
        let conn = self.db.read().await?;
        event_store::first_purge(&conn).map_err(anyhow::Error::from)
    }

    /// Every ongoing TTL recalculation, in log order.
    pub async fn read_recalcs(&self) -> anyhow::Result<Vec<OngoingRecalc>> {
        let conn = self.db.read().await?;
        event_store::read_recalcs(&conn).map_err(anyhow::Error::from)
    }

    /// The oldest ongoing TTL recalculation: the TTL loop's read, advisory like [`Self::probe`].
    pub async fn first_recalc(&self) -> anyhow::Result<Option<OngoingRecalc>> {
        let conn = self.db.read().await?;
        event_store::first_recalc(&conn).map_err(anyhow::Error::from)
    }

    /// The whole group configuration, as applied so far on this member.
    pub async fn read_config(&self) -> anyhow::Result<BTreeMap<String, String>> {
        let conn = self.db.read().await?;
        event_store::read_config(&conn).map_err(anyhow::Error::from)
    }

    /// One group configuration key's value, as applied so far on this member.
    pub async fn config_value(&self, key: &str) -> anyhow::Result<Option<String>> {
        let conn = self.db.read().await?;
        event_store::config_value(&conn, key).map_err(anyhow::Error::from)
    }

    /// `topic`'s registry entry as applied so far on this member, or `None` when the registry is
    /// not loaded or has no row for it.
    pub async fn lookup_topic(&self, topic: &str) -> anyhow::Result<Option<TopicEntry>> {
        let conn = self.db.read().await?;
        registry::lookup(&conn, topic).map_err(anyhow::Error::from)
    }

    /// Every projection type that the registry lists, and `es.consumers` once an ack has created
    /// its table, as applied so far on this member.
    pub async fn projection_types(&self) -> anyhow::Result<Vec<ProjectionType>> {
        let conn = self.db.read().await?;
        registry::projection_types(&conn).map_err(anyhow::Error::from)
    }

    /// Row `id` of `projection_type`, if it is stored and is not a tombstone. `es.consumers` has
    /// no table, and so no rows, until an ack first moves a position.
    pub async fn read_projection_row(
        &self,
        projection_type: &ProjectionType,
        id: &str,
    ) -> anyhow::Result<Option<ProjectionRow>> {
        let conn = self.db.read().await?;
        if projection_type.is_consumers() && !projection::table_exists_for(&conn, projection_type)?
        {
            return Ok(None);
        }
        projection::read_row(&conn, projection_type, id).map_err(anyhow::Error::from)
    }

    /// At most `limit` rows of `projection_type` with an id after `after`, in id order, leaving
    /// out tombstones. A type that the registry does not list as a projection type, because this
    /// member has not applied its `topic.created` or no one has created it, has no table and no
    /// rows, and so does `es.consumers` until an ack first moves a position. A type that the
    /// registry lists always has a table, so a listed type without one is an error.
    pub async fn read_projection_page(
        &self,
        projection_type: &ProjectionType,
        after: Option<&str>,
        limit: u64,
    ) -> anyhow::Result<Vec<ProjectionRow>> {
        let conn = self.db.read().await?;
        if !projection::table_exists_for(&conn, projection_type)? {
            let listed = !projection_type.is_consumers()
                && registry::lookup(&conn, projection_type.name())?
                    .is_some_and(|entry| entry.projection_type.is_some());
            anyhow::ensure!(
                !listed,
                "projection type {:?} is in the registry but has no table",
                projection_type.name()
            );
            return Ok(Vec::new());
        }
        projection::read_rows(&conn, projection_type, after, limit).map_err(anyhow::Error::from)
    }

    /// Every row of `projection_type`, tombstones included, in id order, or `None` when its table
    /// does not exist.
    #[cfg(test)]
    pub async fn read_projection_rows(
        &self,
        projection_type: &ProjectionType,
    ) -> anyhow::Result<Option<Vec<ProjectionRow>>> {
        let conn = self.db.read().await?;
        if !projection::table_exists_for(&conn, projection_type)? {
            return Ok(None);
        }
        Ok(Some(projection::read_stored_rows(
            &conn,
            projection_type,
            None,
            u64::MAX,
        )?))
    }

    /// The checkpoint that this member has staged, which it reports in the handshake.
    pub async fn staged_checkpoint(&self) -> Result<Option<Staged>, ReceiveError> {
        checkpoint::staged(&self.db).await
    }

    /// Stages a checkpoint stream; see [`checkpoint::receive`].
    pub async fn receive_checkpoint<S, E>(&self, body: S) -> Result<Received, ReceiveError>
    where
        S: Stream<Item = Result<Bytes, E>>,
        E: std::fmt::Display,
    {
        checkpoint::receive(&self.db, body).await
    }

    /// [`Self::receive_checkpoint`], waiting at most `idle` for each chunk.
    #[cfg(test)]
    pub(crate) async fn receive_checkpoint_with_idle<S, E>(
        &self,
        body: S,
        idle: std::time::Duration,
    ) -> Result<Received, ReceiveError>
    where
        S: Stream<Item = Result<Bytes, E>>,
        E: std::fmt::Display,
    {
        checkpoint::receive_with_idle(&self.db, body, idle).await
    }

    /// Discards staged checkpoint `id`, which openraft declined to install.
    pub async fn discard_checkpoint(&self, id: uuid::Uuid) -> Result<(), ReceiveError> {
        checkpoint::discard(&self.db, id).await
    }

    /// The compaction target, the staged checkpoint and the last applied log id, read together.
    pub(crate) async fn residue(&self) -> anyhow::Result<Residue> {
        let conn = self.db.read().await?;
        Ok(read_residue(&conn).map_err(unbox)?)
    }

    /// This member's `es_pending_scrub`; see [`read_pending_scrub`]. The read guard is held
    /// across both of its statements, so the totals and the page agree.
    pub(crate) async fn pending_scrub(
        &self,
        after: Option<PendingScrubCursor>,
        length: Option<u64>,
    ) -> anyhow::Result<PendingScrub> {
        let conn = self.db.read().await?;
        Ok(read_pending_scrub(&conn, after, length)?)
    }

    /// Records `staged` as this member's staging, without staging any events.
    #[cfg(test)]
    pub(crate) async fn write_staged_for_test(&self, staged: &Staged) {
        let tx = self.db.begin().await.expect("begin");
        write_staged(&tx, staged).map_err(unbox).expect("write");
        tx.commit().expect("commit");
    }

    /// Every row of `es_bundles`, in log index order.
    #[cfg(test)]
    pub(crate) async fn bundles_for_test(&self) -> Vec<event_store::BundleRow> {
        let conn = self.db.read().await.expect("read");
        event_store::read_bundles(&conn, event_store::BUNDLES_TABLE, 0, u64::MAX)
            .expect("read bundles")
    }

    /// Discards the staged checkpoint if openraft would refuse it now
    /// ([`Residue::staging_is_stale`]), and returns it. A stream that stopped with no later one
    /// to resume or replace it leaves its staging behind, and that staging can hold events that
    /// were evicted since.
    ///
    /// Does nothing while a receive or install holds the staging; that receive or install keeps or
    /// discards it.
    pub(crate) async fn discard_stale_checkpoint(&self) -> anyhow::Result<Option<Staged>> {
        let Ok(_receiving) = self.receiving.clone().try_lock_owned() else {
            return Ok(None);
        };
        // Most passes find nothing stale. Check through a read, so that they issue no BEGIN and
        // no ROLLBACK.
        let stale = {
            let conn = self.db.read().await?;
            read_residue(&conn).map_err(unbox)?.staging_is_stale()
        };
        if !stale {
            return Ok(None);
        }
        let tx = self.db.begin().await?;
        // The state can change between the read and the begin.
        let residue = read_residue(&tx).map_err(unbox)?;
        if !residue.staging_is_stale() {
            tx.rollback()?;
            return Ok(None);
        }
        event_store::clear_staging(&tx)?;
        clear_staged(&tx).map_err(unbox)?;
        tx.commit()?;
        Ok(residue.staged)
    }

    /// Opens a view, reads the checkpoint's meta inside it, and pins the bundle files and pack
    /// files that it lists.
    ///
    /// The db is held from the view's first read until the pins are in, so no sweep can unlink or
    /// scrub a file of the snapshot's bundles in between. A bundle that is purged later keeps its
    /// file until the checkpoint ends.
    async fn open_source(&self) -> HelperResult<Source> {
        let held = self.db.read().await.map_err(to_read_io)?;
        let view = self.db.view().map_err(to_read_io)?;
        let last_applied_log = read_sm_meta::<LogId<NodeId>>(&view, META_LAST_APPLIED_LOG)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&view, META_LAST_MEMBERSHIP)?
                .unwrap_or_default();
        let hot = event_store::bundle_log_indexes(&view).map_err(to_read_io)?;
        let packs = pack::pack_names(&view).map_err(to_read_io)?;
        let pins = self
            .db
            .bundles()
            .pin_names(hot.into_iter().map(bundle_files::file_name).chain(packs));
        drop(held);
        Ok(Source::new(view, last_applied_log, last_membership, pins))
    }
}

fn to_io<E: std::error::Error + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::write_state_machine(&e),
    }
}

fn to_read_io<E: std::error::Error + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::read_state_machine(&e),
    }
}

fn corrupt(context: &str, e: serde_json::Error) -> turso_core::LimboError {
    turso_core::LimboError::ConversionError(format!("corrupt {context}: {e}"))
}

fn write_sm_meta<T: Serialize>(conn: &Conn, key: &str, value: &T) -> HelperResult<()> {
    let json = serde_json::to_vec(value).map_err(to_io)?;
    conn.insert_into(SM_META)
        .or_replace()
        .columns([KEY, VALUE_JSON])
        .values([val(key), val(json)])
        .execute()
        .map_err(to_io)?;
    Ok(())
}

fn read_sm_meta<T: serde::de::DeserializeOwned>(conn: &Conn, key: &str) -> HelperResult<Option<T>> {
    let mut result = None;
    conn.select([VALUE_JSON])
        .from(SM_META)
        .where_(col(KEY).eq(val(key)))
        .query(|row| {
            let value: &turso_core::Value = row.get(0)?;
            let turso_core::Value::Blob(bytes) = value else {
                return Err(turso_core::LimboError::ConversionError(
                    "expected blob".into(),
                ));
            };
            result = Some(
                serde_json::from_slice(bytes)
                    .map_err(|e| corrupt("es_raft_state_machine_meta value", e))?,
            );
            Ok(())
        })
        .map_err(to_io)?;
    Ok(result)
}

/// Replaces this member's projection tables with a checkpoint's: drops every table that
/// `registry::projection_types` lists, the registry's own and `es.consumers` included,
/// then creates each of `projection_types` and fills it with its staged rows.
fn replace_projections(
    conn: &Conn,
    projection_types: &[ProjectionType],
) -> Result<(), turso_core::LimboError> {
    for local in registry::projection_types(conn)? {
        projection::drop_table(conn, &local)?;
    }
    for projection_type in projection_types {
        projection::install_from_staging(conn, projection_type)?;
    }
    Ok(())
}

pub(super) fn read_staged(conn: &Conn) -> HelperResult<Option<Staged>> {
    read_sm_meta(conn, META_STAGED_CHECKPOINT)
}

pub(super) fn write_staged(conn: &Conn, staged: &Staged) -> HelperResult<()> {
    write_sm_meta(conn, META_STAGED_CHECKPOINT, staged)
}

/// Raises the compaction target to `index`, the entry that completed a chain purge. Never lowers
/// it.
pub(super) fn raise_compact_through(conn: &Conn, index: u64) -> HelperResult<()> {
    if read_sm_meta::<u64>(conn, META_COMPACT_THROUGH)?.is_some_and(|current| current >= index) {
        return Ok(());
    }
    write_sm_meta(conn, META_COMPACT_THROUGH, &index)
}

pub(super) fn read_residue(conn: &Conn) -> HelperResult<Residue> {
    Ok(Residue {
        compact_through: read_sm_meta(conn, META_COMPACT_THROUGH)?,
        staged: read_staged(conn)?,
        last_applied: read_sm_meta(conn, META_LAST_APPLIED_LOG)?,
    })
}

pub(super) fn clear_staged(conn: &Conn) -> HelperResult<()> {
    conn.delete()
        .from(SM_META)
        .where_(col(KEY).eq(val(META_STAGED_CHECKPOINT)))
        .execute()
        .map_err(to_io)?;
    Ok(())
}

/// One sweep of the bundle files in `conn`'s transaction: write the recorded purges to the files,
/// then remove the files that nothing needs. It holds the db for the length of the file work, so
/// that no `apply()` runs between its write of a bundle file and its commit of the row.
pub(crate) fn sweep_bundle_files(conn: &Conn) -> anyhow::Result<SweepReport> {
    let scrubbed = archive::sweep_pending(conn)?;
    let last_applied = read_sm_meta::<LogId<NodeId>>(conn, META_LAST_APPLIED_LOG)
        .map_err(unbox)?
        .map(|log_id| log_id.index);
    let removed = archive::collect_orphans(conn, last_applied)?;
    Ok(SweepReport { scrubbed, removed })
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    /// openraft keeps only the meta of a snapshot it builds, so this reads only the meta. The view
    /// that it reads through closes as soon as openraft drops the data.
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let source = self.open_source().await.map_err(unbox)?;
        Ok(Snapshot {
            meta: source.meta().clone(),
            snapshot: Box::new(CheckpointData::Source(source)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), StorageError<NodeId>> {
        let conn = self.db.read().await.map_err(to_io)?;
        let last_applied_log =
            read_sm_meta::<LogId<NodeId>>(&conn, META_LAST_APPLIED_LOG).map_err(unbox)?;
        let last_membership =
            read_sm_meta::<StoredMembership<NodeId, Node>>(&conn, META_LAST_MEMBERSHIP)
                .map_err(unbox)?
                .unwrap_or_default();
        Ok((last_applied_log, last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<AppResponse>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry> + Send,
    {
        let mut tx = self.db.begin().await.map_err(to_io)?;
        let mut announcements = Announcements::default();
        let responses =
            apply_entries(&mut tx, self.group, entries, &mut announcements).map_err(unbox)?;
        self.commit_applied(tx).map_err(unbox)?;
        self.announce(announcements);
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    /// Never called: a follower receives a checkpoint through the `checkpoint` route, which hands
    /// openraft a [`Received`] checkpoint to install. openraft calls this only from its chunked
    /// transport, which `generic-snapshot-data` turns off.
    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<<TypeConfig as RaftTypeConfig>::SnapshotData>, StorageError<NodeId>> {
        Err(to_io(std::io::Error::other(
            "checkpoints are received through the checkpoint route, not in chunks",
        )))
    }

    /// Swaps the staged events and projection rows in, with the purges, recalculations, config and
    /// meta, in one transaction.
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Node>,
        snapshot: Box<<TypeConfig as RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<NodeId>> {
        let CheckpointData::Received(received) = *snapshot else {
            return Err(to_io(std::io::Error::other(
                "only a received checkpoint can be installed",
            )));
        };
        let tx = self.db.begin().await.map_err(to_io)?;
        let staged = read_staged(&tx).map_err(unbox)?;
        if staged.map(|staged| staged.id) != Some(received.id) {
            tx.rollback().map_err(to_io)?;
            return Err(to_io(std::io::Error::other(format!(
                "checkpoint {} is no longer staged ({staged:?} is)",
                received.id
            ))));
        }
        // Before the events: replacing them empties both staging tables.
        replace_projections(&tx, &received.projection_types).map_err(to_io)?;
        event_store::replace_all_from_staging(&tx).map_err(to_io)?;
        clear_staged(&tx).map_err(unbox)?;
        event_store::replace_purges(&tx, &received.purges).map_err(to_io)?;
        event_store::replace_recalcs(&tx, &received.recalcs).map_err(to_io)?;
        event_store::replace_config(&tx, &received.config).map_err(to_io)?;
        if let Some(log_id) = &meta.last_log_id {
            write_sm_meta(&tx, META_LAST_APPLIED_LOG, log_id).map_err(unbox)?;
        }
        write_sm_meta(&tx, META_LAST_MEMBERSHIP, &meta.last_membership).map_err(unbox)?;
        self.commit_applied(tx).map_err(unbox)?;
        self.announce(Announcements {
            writes: vec![ProjectionWrite::Replaced],
            ..Default::default()
        });
        Ok(())
    }

    /// The store as it is now, through a view of its own. Opening one reads only the meta, which
    /// matters because this runs on the task that applies entries; `full_snapshot` streams the
    /// rest. A store that has applied nothing has no checkpoint to send.
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let source = self.open_source().await.map_err(unbox)?;
        if source.meta().last_log_id.is_none() {
            return Ok(None);
        }
        Ok(Some(Snapshot {
            meta: source.meta().clone(),
            snapshot: Box::new(CheckpointData::Source(source)),
        }))
    }
}

/// Applies every entry — `apply` holds this whole call inside one transaction guard, which is
/// what actually guarantees crash safety here: a crash before COMMIT rolls back the whole batch,
/// and everything is durable once COMMIT returns. Payload is still
/// written before `last_applied_log` is recorded for the same entry, purely for read-order
/// clarity within the (already-atomic) transaction — not because the ordering itself is
/// load-bearing for correctness.
///
/// Appends to `announcements` what the entries changed that subscribers are to be told of once
/// the transaction commits.
fn apply_entries<I>(
    tx: &mut Tx,
    group: GroupId,
    entries: I,
    announcements: &mut Announcements,
) -> HelperResult<Vec<AppResponse>>
where
    I: IntoIterator<Item = <TypeConfig as RaftTypeConfig>::Entry>,
{
    let mut responses = Vec::new();

    for entry in entries {
        let log_id = *entry.get_log_id();
        let empty = AppResponse {
            index: log_id.index,
            ingested_at: None,
            parts: Vec::new(),
        };

        let response = match entry.payload {
            EntryPayload::Blank => empty,
            EntryPayload::Normal(req) => {
                // Gate 2. The bundle's parts are demuxed into the event store here, and the
                // message itself is kept in `es_bundles`, where each stored event's range lives
                // under its own `delete_after` rather than the log's compaction.
                //
                // The only errors that escape are member-local storage faults. Everything
                // derived from the entry's own bytes becomes a per-part rejection instead,
                // because an `apply()` that errors would re-fail on every member forever — the
                // one outcome the two-gate split exists to prevent.
                demux::apply_bundle(tx, group, log_id.index, &req.message, announcements)
                    .map_err(to_io)?
            }
            EntryPayload::Membership(membership) => {
                let stored = StoredMembership::new(Some(log_id), membership);
                write_sm_meta(tx, META_LAST_MEMBERSHIP, &stored)?;
                empty
            }
        };

        // The order within the transaction does not matter: the entry and `last_applied_log`
        // commit together.
        write_sm_meta(tx, META_LAST_APPLIED_LOG, &log_id)?;
        responses.push(response);
    }
    Ok(responses)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::bundle;
    use crate::bundle::{Bundle, Headers, Part};
    use crate::storage;
    use crate::storage::event_store::Position;
    use crate::storage::turso_db::scratch_storage;
    use crate::storage::turso_db::Sql;
    use crate::storage::Storage;
    use crate::types::AppRequest;
    use crate::types::Outcome;
    use futures::StreamExt;
    use openraft::CommittedLeaderId;
    use openraft::Entry;
    use std::sync::Mutex;

    pub(crate) fn leader_stamped(parts: Vec<Part>) -> Vec<u8> {
        let mut bundle = Bundle::new(Headers::new(), parts);
        bundle.headers.set(bundle::ES_INGESTED_AT, "1000000");
        bundle.headers.set(bundle::ES_GOVERNING_TTL, "null");
        bundle::encode(&bundle)
    }

    pub(crate) fn event(n: u8, body: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "test.happened");
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        headers.push(bundle::ES_TOPIC, "snapshot-test");
        headers.push(bundle::ES_TTL, "null");
        Part::new(headers, body.as_bytes().to_vec())
    }

    pub(crate) fn open(storage: &Storage) -> StateMachineStore {
        let (_log, state_machine, _) =
            storage::open(storage, GroupId::nil(), NodeId::nil()).expect("open");
        state_machine
    }

    pub(crate) fn entry(index: u64, message: Vec<u8>) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, NodeId::nil()), index),
            payload: EntryPayload::Normal(AppRequest {
                message: message.into(),
            }),
        }
    }

    /// The current checkpoint of `source`: its meta, and its view, shared the way
    /// `full_snapshot` shares it across connections.
    pub(crate) async fn checkpoint_of(
        source: &mut StateMachineStore,
    ) -> (SnapshotMeta<NodeId, Node>, Arc<Mutex<Source>>) {
        let snapshot = source
            .get_current_snapshot()
            .await
            .expect("get checkpoint")
            .expect("a store that has applied entries has a checkpoint");
        let CheckpointData::Source(view) = *snapshot.snapshot else {
            panic!("a leader's checkpoint is a source");
        };
        (snapshot.meta, Arc::new(Mutex::new(view)))
    }

    /// Every byte of the stream of `view`'s checkpoint past `after`.
    async fn stream_bytes(view: &Arc<Mutex<Source>>, after: Option<Position>) -> Vec<u8> {
        checkpoint::documents(view.clone(), after)
            .map(|chunk| chunk.expect("read the view"))
            .fold(Vec::new(), |mut out, chunk| async move {
                out.extend_from_slice(&chunk);
                out
            })
            .await
    }

    /// `bytes` as a stream that arrives in small chunks, so that documents straddle them, and
    /// that then fails if `drops`.
    fn arriving(bytes: &[u8], drops: bool) -> impl Stream<Item = Result<Bytes, String>> {
        let mut chunks: Vec<Result<Bytes, String>> = bytes
            .chunks(7)
            .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
            .collect();
        if drops {
            chunks.push(Err("connection reset".to_string()));
        }
        futures::stream::iter(chunks)
    }

    /// The handshake: where `target` asks the stream of `view`'s checkpoint to start.
    async fn resume_point(
        target: &StateMachineStore,
        view: &Arc<Mutex<Source>>,
    ) -> Option<Position> {
        let id = view.lock().unwrap().id();
        match target.staged_checkpoint().await.expect("handshake") {
            Some(staged) if staged.id == id => staged.through,
            _ => None,
        }
    }

    /// What the network does: a handshake, the stream past what `target` has staged, and the
    /// install.
    async fn send(source: &mut StateMachineStore, target: &mut StateMachineStore) {
        let (meta, view) = checkpoint_of(source).await;
        let after = resume_point(target, &view).await;
        let bytes = stream_bytes(&view, after).await;
        install(target, &meta, &bytes).await;
    }

    /// The search for a time reads page after page until it finds a match, and reads no further
    /// page once one reaches past `through`.
    #[tokio::test]
    async fn a_search_for_a_time_pages_up_to_through() {
        let mut store = open(&scratch_storage());
        let entries = (1..=6u8).map(|n| {
            let ingested_at = if n < 5 { "1000000" } else { "2000000" };
            let mut bundle = Bundle::new(Headers::new(), vec![event(n, "body")]);
            bundle.headers.set(bundle::ES_INGESTED_AT, ingested_at);
            bundle.headers.set(bundle::ES_GOVERNING_TTL, "null");
            entry(u64::from(n), bundle::encode(&bundle))
        });
        store.apply(entries).await.expect("apply");

        for (through, expected) in [(Some(4), Some((5, 0))), (Some(2), None), (None, None)] {
            let found = store
                .search_ingested_at(None, 2_000_000, through, 2)
                .await
                .expect("search");
            assert_eq!(found, expected, "through {through:?}");
        }
    }

    /// A checkpoint pins the bundles of its snapshot until it is dropped, so that a sweep leaves
    /// their files alone while it streams.
    #[tokio::test]
    async fn an_open_checkpoint_pins_its_bundles_until_it_is_dropped() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![event(1, "first")]))])
            .await
            .expect("apply");
        assert!(!source.db.bundles().is_pinned(1));

        let (_, view) = checkpoint_of(&mut source).await;
        assert!(source.db.bundles().is_pinned(1));
        drop(view);

        assert!(!source.db.bundles().is_pinned(1));
    }

    /// A compacted bundle is exported as its original bytes, the checkpoint pins its pack until
    /// it is dropped, and an install forgets the receiver's own locator rows.
    #[tokio::test]
    async fn a_checkpoint_exports_a_packed_bundle_and_pins_its_pack() {
        let mut source = open(&scratch_storage());
        let mut target = open(&scratch_storage());
        for store in [&mut source, &mut target] {
            store
                .apply([entry(1, leader_stamped(vec![event(1, "first")]))])
                .await
                .expect("apply");
        }
        let bundles = source.bundles_for_test().await;
        let files = ["1.bundle".to_string()];
        let pack = source.compact(&files).await.expect("compact").pack;
        target.compact(&files).await.expect("compact");
        assert_eq!(source.bundles_for_test().await, bundles);

        let (meta, view) = checkpoint_of(&mut source).await;
        assert!(source.db.bundles().is_pinned_name(&pack));
        let error = source
            .compact(std::slice::from_ref(&pack))
            .await
            .expect_err("pinned");
        assert!(error.to_string().contains("pinned"), "{error}");
        let bytes = stream_bytes(&view, None).await;
        drop(view);
        assert!(!source.db.bundles().is_pinned_name(&pack));

        install(&mut target, &meta, &bytes).await;
        target.sweep_bundle_files().await.expect("sweep");

        assert_eq!(target.bundles_for_test().await, bundles);
        assert_eq!(target.db.bundles().names().expect("names"), ["1.bundle"]);
    }

    /// Opening a db sweeps the bundle files: what a crash left is removed, and files that are not
    /// bundle files are left alone.
    #[test]
    fn opening_a_db_removes_the_bundle_files_that_nothing_needs() {
        use crate::storage::bundle_fs::BundleFs as _;
        let fs = Arc::new(crate::storage::bundle_fs::MemoryFs::new());
        let storage = scratch_storage().with_bundle_fs(fs.clone());
        fs.write_atomic("7.bundle", b"written, never committed")
            .expect("write");
        fs.write_atomic("7.bundle.tmp", b"half").expect("write");
        fs.write_atomic("notes.txt", b"not ours").expect("write");

        let _store = open(&storage);

        assert_eq!(fs.list().expect("list"), ["notes.txt"]);
    }

    /// The sweep needs the last applied index, so a file of an applied entry survives it.
    #[tokio::test]
    async fn the_sweep_keeps_the_files_of_applied_entries() {
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, leader_stamped(vec![event(1, "first")]))])
            .await
            .expect("apply");

        let report = store.sweep_bundle_files().await.expect("sweep");

        assert_eq!(report, SweepReport::default());
        assert_eq!(store.db.bundles().names().expect("names"), ["1.bundle"]);
        assert_eq!(store.read_events().await.expect("read")[0].body, b"first");
    }

    async fn install(
        target: &mut StateMachineStore,
        meta: &SnapshotMeta<NodeId, Node>,
        bytes: &[u8],
    ) {
        let received = target
            .receive_checkpoint(arriving(bytes, false))
            .await
            .expect("receive");
        target
            .install_snapshot(meta, Box::new(CheckpointData::Received(received)))
            .await
            .expect("install");
    }

    const WATCHED_TIMEOUTS: &str = r#"{"heartbeat-interval":"PT0.2S","election-timeout-min":"PT0.7S","election-timeout-max":"PT0.9S"}"#;

    fn timeouts_configured() -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, crate::group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([1; 16]).to_string());
        headers.push(bundle::ES_TOPIC, GroupId::nil().to_string());
        headers.push(bundle::ES_TTL, "null");
        Part::new(
            headers,
            crate::group_config::GroupConfiguredBody::new(
                crate::group_config::RAFT_TIMEOUTS_KEY,
                WATCHED_TIMEOUTS,
            )
            .encode(),
        )
    }

    fn watch_timeouts(store: &mut StateMachineStore) {
        store.watch_raft_timeouts(RaftTimeoutsWatch::new(
            GroupId::nil(),
            crate::node::RaftTimeouts::DEFAULT,
            crate::node::RaftTimeouts::DEFAULT,
            None,
        ));
    }

    fn watched_value(store: &StateMachineStore) -> Option<String> {
        let watch = store.raft_timeouts.as_ref().expect("a watch");
        let watch = watch.lock().expect("lock");
        watch.value().map(str::to_string)
    }

    /// openraft applies through a clone of the store that the node set the watch on.
    #[tokio::test]
    async fn applying_through_a_clone_reaches_the_raft_timeouts_watch() {
        let mut store = open(&scratch_storage());
        watch_timeouts(&mut store);
        store
            .clone()
            .apply([entry(1, leader_stamped(vec![timeouts_configured()]))])
            .await
            .expect("apply");

        assert_eq!(watched_value(&store).as_deref(), Some(WATCHED_TIMEOUTS));
    }

    #[tokio::test]
    async fn installing_a_checkpoint_reaches_the_raft_timeouts_watch() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![timeouts_configured()]))])
            .await
            .expect("apply");
        let mut target = open(&scratch_storage());
        watch_timeouts(&mut target);
        send(&mut source, &mut target).await;

        assert_eq!(watched_value(&target).as_deref(), Some(WATCHED_TIMEOUTS));
    }

    /// A body that no text encoding survives, holding what a reader scanning for a delimiter
    /// would stop at, in a part that carries a `content-length` of its own, which must not be
    /// read as the framing.
    fn binary(n: u8) -> Part<'static> {
        let mut part = event(n, "");
        part.headers.push("content-length", "3");
        part.body = [
            &[0u8, 0xff, 0xfe][..],
            b"\r\n\r\nContent-Length: 9\r\n\r\n",
            &[n; 300],
        ]
        .concat()
        .into();
        part
    }

    /// A checkpoint must carry the **event store**, not the entries it was demuxed from, and
    /// must carry each event exactly: its headers in order, its position, its timestamps and its
    /// body. A member installing raw bundles would have to re-run `apply()` over all of them,
    /// which is the work a checkpoint exists to avoid.
    #[tokio::test]
    async fn a_checkpoint_round_trips_the_event_store() {
        let mut source = open(&scratch_storage());

        // A two-part bundle and a one-part bundle: three events across two log indexes, so the
        // round-trip has to preserve `part` as well as `log_index`.
        let mut expiring = event(3, "third");
        expiring.headers.set(bundle::ES_TTL, "PT5S");
        let responses = source
            .apply([
                entry(1, leader_stamped(vec![binary(1), event(2, "second")])),
                entry(2, leader_stamped(vec![expiring])),
            ])
            .await
            .expect("apply");
        assert_eq!(
            responses
                .iter()
                .flat_map(|r| r.parts.iter().map(|p| p.outcome.clone()))
                .collect::<Vec<_>>(),
            vec![Outcome::Applied, Outcome::Applied, Outcome::Applied],
        );
        let expected = source.read_events().await.expect("read source");
        assert_eq!(expected.len(), 3);
        assert_eq!(expected[2].delete_after, Some(1_005_000));

        // The stream is MIME documents: the header document first, then one per bundle, with the
        // bundle's stored bytes verbatim as its body, each followed by one bookkeeping document
        // per event stored in it, then the end.
        let (_, view) = checkpoint_of(&mut source).await;
        let bytes = stream_bytes(&view, None).await;
        let id = view.lock().unwrap().id();
        let bundles = source.bundles_for_test().await;
        assert_eq!(bundles.len(), 2);
        assert!(bytes.starts_with(b"Content-Length: "));
        let first_bundle = format!(
            "Content-Length: {}\r\nes-meta-checkpoint-id: {id}\r\nes-meta-bundle-log-index: 1\r\n\
             \r\n",
            bundles[0].bytes.len()
        );
        let at = bytes
            .windows(first_bundle.len())
            .position(|w| w == first_bundle.as_bytes())
            .expect("the first bundle's document");
        let after = &bytes[at + first_bundle.len()..];
        assert!(after.starts_with(&bundles[0].bytes));
        let span = expected[0].span;
        assert!(after[bundles[0].bytes.len()..].starts_with(
            format!(
                "Content-Length: 0\r\nes-meta-checkpoint-id: {id}\r\nes-meta-log-index: 1\r\n\
                 es-meta-part: 0\r\nes-meta-part-start: {}\r\nes-meta-body-start: {}\r\n\
                 es-meta-part-end: {}\r\nes-meta-ingested-at: 1000000\r\n\r\n",
                span.start(),
                span.body_start(),
                span.end()
            )
            .as_bytes()
        ));
        assert!(bytes.ends_with(
            format!(
                "Content-Length: 0\r\nes-meta-checkpoint-id: {id}\r\n\
                 es-meta-checkpoint-end-id: {id}\r\nes-meta-checkpoint-bundles: 2\r\n\
                 es-meta-checkpoint-events: 3\r\nes-meta-checkpoint-projection-rows: 0\r\n\r\n"
            )
            .as_bytes()
        ));

        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;

        assert_eq!(target.read_events().await.expect("read target"), expected);
        assert_eq!(target.bundles_for_test().await, bundles);
        assert_eq!(target.staged_checkpoint().await.expect("staged"), None);
        let (last_applied, _) = target.applied_state().await.expect("applied state");
        assert_eq!(
            last_applied.map(|id| id.index),
            Some(2),
            "an installed checkpoint must carry its own last-applied position, or the member \
             replays entries the snapshot already contains"
        );
    }

    /// A view keeps the state that it first read, so a checkpoint is the store as of one moment
    /// even while `apply()` goes on.
    #[tokio::test]
    async fn a_checkpoint_is_the_store_as_its_view_first_read_it() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![event(1, "before")]))])
            .await
            .expect("apply");
        let (meta, view) = checkpoint_of(&mut source).await;
        source
            .apply([entry(2, leader_stamped(vec![event(2, "after")]))])
            .await
            .expect("apply while the view is open");

        let mut target = open(&scratch_storage());
        install(&mut target, &meta, &stream_bytes(&view, None).await).await;

        let rows = target.read_events().await.expect("read target");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"before");
        assert_eq!(meta.last_log_id.map(|id| id.index), Some(1));
    }

    /// Installing a checkpoint replaces the store rather than merging into it.
    ///
    /// A member that installs a snapshot is being told "this is the state at that index",
    /// including which rows are *gone* — a TTL chunk that ran before the checkpoint was taken
    /// removed rows, and merging would resurrect them.
    #[tokio::test]
    async fn installing_a_checkpoint_replaces_what_was_there() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(
                1,
                leader_stamped(vec![event(1, "from the checkpoint")]),
            )])
            .await
            .expect("apply source");

        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, leader_stamped(vec![event(9, "stale local row")]))])
            .await
            .expect("apply target");

        send(&mut source, &mut target).await;

        let rows = target.read_events().await.expect("read target");
        assert_eq!(rows.len(), 1, "the pre-existing row must not survive");
        assert_eq!(rows[0].body, b"from the checkpoint");
    }

    /// A checkpoint install replaces every projection table, so it tells the live feed's
    /// subscribers to read the current rows again.
    #[tokio::test]
    async fn installing_a_checkpoint_announces_that_the_rows_were_replaced() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(
                1,
                leader_stamped(vec![event(1, "from the checkpoint")]),
            )])
            .await
            .expect("apply source");
        let mut target = open(&scratch_storage());
        let mut feed = target.projection_writes();

        send(&mut source, &mut target).await;

        assert_eq!(
            feed.try_recv().expect("an announcement").as_ref(),
            &ProjectionWrite::Replaced
        );
        assert!(feed.try_recv().is_err(), "only one announcement");
    }

    /// One binary event per entry, so that a stream spans several pages.
    pub(crate) async fn many_events(store: &mut StateMachineStore, count: u8) {
        let entries = (1..=count)
            .map(|n| entry(u64::from(n), leader_stamped(vec![binary(n)])))
            .collect::<Vec<_>>();
        store.apply(entries).await.expect("apply");
    }

    /// A connection that drops mid-stream leaves what it delivered staged, and the next one sends
    /// only the rest.
    #[tokio::test]
    async fn a_dropped_stream_resumes_where_it_stopped() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 120).await;
        let expected = source.read_events().await.expect("read source");
        let (meta, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;

        let mut target = open(&scratch_storage());
        let cut = whole.len() * 3 / 5;
        let err = target
            .receive_checkpoint(arriving(&whole[..cut], true))
            .await
            .err()
            .expect("a dropped connection");
        assert!(matches!(err, ReceiveError::Interrupted(_)), "{err}");

        let through = resume_point(&target, &view)
            .await
            .expect("the complete documents were staged");
        assert!(through > (40, 0) && through < (120, 0), "{through:?}");
        assert_eq!(target.read_events().await.expect("read target"), vec![]);

        let rest = stream_bytes(&view, Some(through)).await;
        assert!(
            rest.len() < whole.len() - cut + 4096,
            "the resume sent {} bytes of {}",
            rest.len(),
            whole.len()
        );
        install(&mut target, &meta, &rest).await;
        assert_eq!(target.read_events().await.expect("read target"), expected);
    }

    /// A stream cut just after the first event of a bundle resumes inside that bundle: the next
    /// stream sends the bundle again, with only the events that were not staged.
    #[tokio::test]
    async fn a_stream_cut_inside_a_bundle_resumes_inside_it() {
        let mut source = open(&scratch_storage());
        let entries = (0..30u8)
            .map(|n| {
                let parts = (1..=3).map(|k| binary(n * 3 + k)).collect();
                entry(u64::from(n) + 1, leader_stamped(parts))
            })
            .collect::<Vec<_>>();
        source.apply(entries).await.expect("apply");
        let expected = source.read_events().await.expect("read source");
        let bundles = source.bundles_for_test().await;
        let (meta, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;

        let first_of_20 = b"es-meta-log-index: 20\r\nes-meta-part: 0\r\n";
        let at = whole
            .windows(first_of_20.len())
            .position(|w| w == first_of_20)
            .expect("the first event document of bundle 20");
        let cut = at
            + whole[at..]
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .expect("the end of that document")
            + 4;

        let mut target = open(&scratch_storage());
        let err = target
            .receive_checkpoint(arriving(&whole[..cut], true))
            .await
            .err()
            .expect("a dropped connection");
        assert!(matches!(err, ReceiveError::Interrupted(_)), "{err}");
        let through = resume_point(&target, &view).await;
        assert_eq!(through, Some((20, 0)));

        let rest = stream_bytes(&view, through).await;
        install(&mut target, &meta, &rest).await;
        assert_eq!(target.read_events().await.expect("read target"), expected);
        assert_eq!(target.bundles_for_test().await, bundles);
    }

    fn retention_configured(n: u8, duration: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, crate::group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        headers.push(bundle::ES_TOPIC, GroupId::nil().to_string());
        headers.push(bundle::ES_TTL, "null");
        headers.push(bundle::CONTENT_TYPE, "application/json");
        Part::new(
            headers,
            crate::group_config::GroupConfiguredBody::new(
                crate::group_config::UNSTORED_PART_RETENTION_KEY,
                duration,
            )
            .encode(),
        )
    }

    /// A part that Gate 2 rejects: a projection chunk naming a projection type that does not
    /// exist.
    fn rejectable(n: u8) -> Part<'static> {
        let mut part = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::PROJECTION_ENTRY_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::projection("nonexistent", 10),
        )
        .parts
        .remove(0);
        part.headers
            .set(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        part
    }

    fn leader_stamped_non_atomic(parts: Vec<Part>) -> Vec<u8> {
        let mut bundle = Bundle::new(Headers::new(), parts);
        bundle.headers.push(bundle::ES_ATOMIC, "false");
        bundle.headers.set(bundle::ES_INGESTED_AT, "1000000");
        bundle.headers.set(bundle::ES_GOVERNING_TTL, "null");
        bundle::encode(&bundle)
    }

    /// With the retention for unstored parts set, a checkpoint carries each bundle's unstored
    /// ranges and their deadline, so the receiver shreds the same bytes as the sender when a TTL
    /// chunk passes it: a bundle with a stored event and a rejected part, and a bundle with only
    /// a rejected part.
    #[tokio::test]
    async fn a_checkpoint_carries_the_retention_of_unstored_parts() {
        let mut source = open(&scratch_storage());
        source
            .apply([
                entry(1, leader_stamped(vec![retention_configured(1, "PT10S")])),
                entry(
                    2,
                    leader_stamped_non_atomic(vec![event(2, "kept"), rejectable(3)]),
                ),
                entry(3, leader_stamped_non_atomic(vec![rejectable(4)])),
            ])
            .await
            .expect("apply");
        let bundles = source.bundles_for_test().await;
        assert_eq!(
            bundles
                .iter()
                .map(|b| (b.log_index, b.unstored.is_some()))
                .collect::<Vec<_>>(),
            vec![(1, false), (2, true), (3, true)]
        );

        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;
        assert_eq!(target.bundles_for_test().await, bundles);
        assert_eq!(
            target.read_events().await.expect("read target"),
            source.read_events().await.expect("read source")
        );

        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk.headers.set(bundle::ES_INGESTED_AT, "1010001");
        chunk.headers.set(bundle::ES_GOVERNING_TTL, "null");
        let chunk = bundle::encode(&chunk);
        for store in [&mut source, &mut target] {
            store
                .apply([entry(4, chunk.clone())])
                .await
                .expect("apply the chunk");
        }
        let after = source.bundles_for_test().await;
        assert_eq!(target.bundles_for_test().await, after);
        let at = |index| after.iter().find(|b| b.log_index == index);
        assert!(at(3).is_none(), "bundle 3 stored no event");
        let kept = at(2).expect("bundle 2 still holds its event");
        assert_eq!(kept.unstored, None);
        assert_ne!(
            kept.bytes, bundles[1].bytes,
            "its rejected part is shredded"
        );
    }

    /// A stream of a different checkpoint tells the follower that the one it staged is dead: the
    /// staging goes, and none of it reaches the store. A row that the newer checkpoint no longer
    /// has, such as an evicted one, must not survive from the older one.
    #[tokio::test]
    async fn a_new_checkpoint_discards_the_staging_of_a_dead_one() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 60).await;
        let (_, dead) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&dead, None).await;

        let mut target = open(&scratch_storage());
        target
            .receive_checkpoint(arriving(&whole[..whole.len() / 2], true))
            .await
            .err()
            .expect("a dropped connection");
        assert!(resume_point(&target, &dead).await.is_some());
        drop(dead);

        // Event 1 goes before the next checkpoint is taken.
        let tx = source.db.begin().await.expect("begin");
        tx.execute(Sql::new("DELETE FROM es_events WHERE log_index = 1").expect("checked"))
            .expect("delete");
        tx.commit().expect("commit");
        let expected = source.read_events().await.expect("read source");
        assert_eq!(expected.len(), 59);

        send(&mut source, &mut target).await;
        assert_eq!(target.read_events().await.expect("read target"), expected);
    }

    /// Without its end document a checkpoint is not whole, however much of it arrived, and the
    /// store is left as it was. An end document that disagrees with what arrived is refused too.
    #[tokio::test]
    async fn a_cut_off_stream_never_installs() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 10).await;
        let (_, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;
        let end = whole
            .windows(b"Content-Length: 0\r\n".len())
            .rposition(|w| w == b"Content-Length: 0\r\n")
            .expect("the end document");

        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, leader_stamped(vec![event(9, "kept")]))])
            .await
            .expect("apply target");
        let before = target.read_events().await.expect("read target");

        // Nothing; part of the header document; half; every event but no end document; all but
        // the end document's blank line.
        for cut in [0, 10, whole.len() / 2, end, whole.len() - 2] {
            let err = target
                .receive_checkpoint(arriving(&whole[..cut], false))
                .await
                .err()
                .expect("a stream without its end document");
            assert!(matches!(err, ReceiveError::Interrupted(_)), "{cut}: {err}");
        }

        let miscounted = String::from_utf8(whole[end..].to_vec())
            .expect("the end document is text")
            .replace(
                "es-meta-checkpoint-events: 10",
                "es-meta-checkpoint-events: 11",
            );
        let mut tampered = whole[..end].to_vec();
        tampered.extend_from_slice(miscounted.as_bytes());
        let err = target
            .receive_checkpoint(arriving(&tampered, false))
            .await
            .err()
            .expect("an end document that miscounts");
        assert!(matches!(err, ReceiveError::Malformed(_)), "{err}");

        assert_eq!(target.read_events().await.expect("read target"), before);
        let (last_applied, _) = target.applied_state().await.expect("applied state");
        assert_eq!(last_applied.map(|id| id.index), Some(1));
    }

    /// openraft may decline a checkpoint that it no longer needs; the staging must not outlive
    /// that.
    #[tokio::test]
    async fn a_declined_checkpoint_is_discarded() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 3).await;
        let (_, view) = checkpoint_of(&mut source).await;
        let bytes = stream_bytes(&view, None).await;

        let target = open(&scratch_storage());
        let received = target
            .receive_checkpoint(arriving(&bytes, false))
            .await
            .expect("receive");
        target
            .discard_checkpoint(received.id())
            .await
            .expect("discard");

        assert_eq!(target.staged_checkpoint().await.expect("staged"), None);
        let conn = target.db.read().await.expect("read");
        assert_eq!(
            event_store::count(&conn, event_store::STAGING_TABLE).expect("count"),
            0
        );
    }

    /// Staging that openraft would refuse to install, because this member has applied as far as
    /// the checkpoint reaches, is discarded with its rows, which can hold events evicted since.
    /// Staging that a resume could still complete is kept.
    #[tokio::test]
    async fn stale_staging_is_discarded_and_fresh_staging_is_kept() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 60).await;
        let (meta, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;

        let mut target = open(&scratch_storage());
        target
            .receive_checkpoint(arriving(&whole[..whole.len() / 2], true))
            .await
            .err()
            .expect("a dropped connection");
        let staged = target
            .staged_checkpoint()
            .await
            .expect("staged")
            .expect("the complete documents were staged");
        assert_eq!(staged.last_log_id, meta.last_log_id);

        assert_eq!(
            target.discard_stale_checkpoint().await.expect("discard"),
            None,
            "the target has applied nothing, so a resume could still install it"
        );
        assert_eq!(
            target.staged_checkpoint().await.expect("staged"),
            Some(staged)
        );

        // The target catches up from the log instead, as far as the checkpoint reaches.
        many_events(&mut target, 60).await;
        assert_eq!(
            target.discard_stale_checkpoint().await.expect("discard"),
            Some(staged)
        );
        assert_eq!(target.staged_checkpoint().await.expect("staged"), None);
        let conn = target.db.read().await.expect("read");
        assert_eq!(
            event_store::count(&conn, event_store::STAGING_TABLE).expect("count"),
            0
        );
        drop(conn);
        assert_eq!(
            target.read_events().await.expect("read target").len(),
            60,
            "the store itself is untouched"
        );
    }

    /// Staging written before `Staged::last_log_id` existed cannot say how far its checkpoint
    /// reaches, so it is treated as stale.
    #[tokio::test]
    async fn staging_without_a_last_log_id_is_discarded() {
        let target = open(&scratch_storage());
        let legacy = Staged {
            id: uuid::Uuid::now_v7(),
            through: Some((3, 0)),
            last_log_id: None,
        };
        let tx = target.db.begin().await.expect("begin");
        write_staged(&tx, &legacy).map_err(unbox).expect("write");
        tx.commit().expect("commit");

        let residue = target.residue().await.expect("residue");
        assert!(residue.staging_is_stale());

        let receiving = target.lock_receiving().await;
        assert_eq!(
            target.discard_stale_checkpoint().await.expect("discard"),
            None,
            "a receive or install that holds the staging keeps or discards it itself"
        );
        assert_eq!(
            target.staged_checkpoint().await.expect("staged"),
            Some(legacy)
        );
        drop(receiving);

        assert_eq!(
            target.discard_stale_checkpoint().await.expect("discard"),
            Some(legacy)
        );
        assert_eq!(target.staged_checkpoint().await.expect("staged"), None);
    }

    /// The handshake and the meta table hold `Staged` as JSON, and JSON written before
    /// `last_log_id` existed must still read.
    #[test]
    fn staged_json_without_a_last_log_id_reads_as_none() {
        let id = uuid::Uuid::now_v7();
        let staged: Staged =
            serde_json::from_str(&format!(r#"{{"id":"{id}","through":[3,0]}}"#)).expect("parse");
        assert_eq!(
            staged,
            Staged {
                id,
                through: Some((3, 0)),
                last_log_id: None,
            }
        );
    }

    /// One text event per entry, and a second in the last entry, so that a stream can be edited
    /// as text and holds a bundle of two events.
    async fn text_events(store: &mut StateMachineStore, count: u8) {
        let entries = (1..=count)
            .map(|n| {
                let body = format!("body {n}");
                let mut parts = vec![event(n, &body)];
                if n == count {
                    parts.push(event(n + 100, "another body"));
                }
                entry(u64::from(n), leader_stamped(parts))
            })
            .collect::<Vec<_>>();
        store.apply(entries).await.expect("apply");
    }

    /// Documents that do not make a checkpoint are refused as malformed, which the leader does
    /// not retry, rather than as a cut-off stream, which it would resume.
    #[tokio::test]
    async fn malformed_documents_are_refused() {
        let mut source = open(&scratch_storage());
        text_events(&mut source, 3).await;
        let (_, view) = checkpoint_of(&mut source).await;
        let whole = String::from_utf8(stream_bytes(&view, None).await).expect("text events");
        let id = view.lock().unwrap().id().to_string();
        let other = uuid::Uuid::now_v7().to_string();
        let second = format!("es-meta-checkpoint-id: {id}\r\nes-meta-log-index: 2\r\n");
        let second_es_id = format!("{}: {}\r\n", bundle::ES_ID, uuid::Uuid::from_bytes([2; 16]));
        let cases = [
            (
                "a document of another checkpoint",
                second.clone(),
                second.replace(&id, &other),
            ),
            (
                "an event that is not past the one before in its bundle",
                "es-meta-log-index: 3\r\nes-meta-part: 1\r\n".to_string(),
                "es-meta-log-index: 3\r\nes-meta-part: 0\r\n".to_string(),
            ),
            (
                "an end document naming another checkpoint",
                format!("es-meta-checkpoint-end-id: {id}"),
                format!("es-meta-checkpoint-end-id: {other}"),
            ),
            (
                "an event whose headers in its bundle have no es-id",
                second_es_id.clone(),
                second_es_id.replacen(bundle::ES_ID, "es-xx", 1),
            ),
            (
                "an event whose range lies outside its bundle",
                "es-meta-part-end: ".to_string(),
                "es-meta-part-end: 9".to_string(),
            ),
            (
                "a Content-Length that does not parse",
                "Content-Length: ".to_string(),
                "Content-Length: x".to_string(),
            ),
            (
                "an event whose log index differs from its bundle's",
                second.clone(),
                second.replace("es-meta-log-index: 2", "es-meta-log-index: 3"),
            ),
            (
                "an end document that miscounts the bundles",
                format!("es-meta-checkpoint-end-id: {id}\r\nes-meta-checkpoint-bundles: 3"),
                format!("es-meta-checkpoint-end-id: {id}\r\nes-meta-checkpoint-bundles: 4"),
            ),
            (
                "a bundle that is not past the one before",
                "es-meta-bundle-log-index: 2\r\n".to_string(),
                "es-meta-bundle-log-index: 1\r\n".to_string(),
            ),
            (
                "an event before any bundle",
                "es-meta-bundle-log-index: 1\r\n".to_string(),
                "es-meta-log-index: 1\r\n".to_string(),
            ),
            (
                "a bundle with a deadline for unstored parts but no ranges",
                "es-meta-bundle-log-index: 1\r\n".to_string(),
                "es-meta-bundle-log-index: 1\r\nes-meta-unstored-delete-after: 5\r\n".to_string(),
            ),
            (
                "a bundle with unstored ranges but no deadline",
                "es-meta-bundle-log-index: 1\r\n".to_string(),
                "es-meta-bundle-log-index: 1\r\nes-meta-unstored-ranges: [[0,1]]\r\n".to_string(),
            ),
            (
                "a bundle with an unstored range outside its bytes",
                "es-meta-bundle-log-index: 1\r\n".to_string(),
                "es-meta-bundle-log-index: 1\r\nes-meta-unstored-delete-after: 5\r\n\
                 es-meta-unstored-ranges: [[0,99999]]\r\n"
                    .to_string(),
            ),
            (
                "a bundle with an unstored range that is out of order",
                "es-meta-bundle-log-index: 1\r\n".to_string(),
                "es-meta-bundle-log-index: 1\r\nes-meta-unstored-delete-after: 5\r\n\
                 es-meta-unstored-ranges: [[2,1]]\r\n"
                    .to_string(),
            ),
        ];

        let target = open(&scratch_storage());
        for (case, from, to) in cases {
            assert!(
                whole.contains(&from),
                "{case}: {from:?} is not in the stream"
            );
            let tampered = whole.replacen(&from, &to, 1);
            let err = target
                .receive_checkpoint(arriving(tampered.as_bytes(), false))
                .await
                .err()
                .unwrap_or_else(|| panic!("{case} was accepted"));
            assert!(matches!(err, ReceiveError::Malformed(_)), "{case}: {err}");
        }
    }

    /// A stream that stops moving without closing counts as dropped: what arrived is staged for a
    /// resume, and the receive returns rather than holding the follower's staging forever.
    #[tokio::test]
    async fn a_stalled_stream_is_dropped() {
        let mut source = open(&scratch_storage());
        many_events(&mut source, 20).await;
        let (_, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;

        let target = open(&scratch_storage());
        let stalled = arriving(&whole[..whole.len() / 2], false).chain(futures::stream::pending());
        let err = checkpoint::receive_with_idle(
            &target.db,
            stalled,
            std::time::Duration::from_millis(100),
        )
        .await
        .err()
        .expect("a stalled stream");
        assert!(matches!(err, ReceiveError::Interrupted(_)), "{err}");
        assert!(resume_point(&target, &view).await.is_some());
    }

    fn linking(n: u8, body: &str, key: &str, target: u8) -> Part<'static> {
        let mut part = event(n, body);
        let target = uuid::Uuid::from_bytes([target; 16]).to_string();
        part.headers
            .push(bundle::ES_LINKS, format!(r#"{{"{key}":"{target}"}}"#));
        part
    }

    async fn edges(store: &StateMachineStore) -> Vec<(String, String, String)> {
        let conn = store.db.read().await.expect("read guard");
        let mut out = Vec::new();
        let mut stmt = conn
            .prepare(
                Sql::new(
                    "SELECT link_key, target_id, source_id FROM es_link_edges \
                     ORDER BY target_id, link_key, source_id",
                )
                .expect("checked"),
            )
            .expect("query edges");
        stmt.run_with_row_callback(|row| {
            out.push((
                row.get::<String>(0)?,
                row.get::<String>(1)?,
                row.get::<String>(2)?,
            ));
            Ok(())
        })
        .expect("step edges");
        out
    }

    /// A checkpoint carries no edges, so installing one must rebuild `es_link_edges` to exactly what
    /// `apply()` produced — including leaving out a link whose target arrived later.
    #[tokio::test]
    async fn installing_a_checkpoint_rebuilds_the_same_link_edges() {
        let mut source = open(&scratch_storage());
        source
            .apply([
                // Event 1 links to event 3 before event 3 exists: skipped at apply time.
                entry(1, leader_stamped(vec![linking(1, "early", "next", 3)])),
                entry(
                    2,
                    leader_stamped(vec![event(2, "target"), linking(3, "late", "physical", 2)]),
                ),
                entry(3, leader_stamped(vec![linking(4, "later", "actor", 2)])),
            ])
            .await
            .expect("apply");
        let expected = edges(&source).await;
        assert_eq!(expected.len(), 2);

        let mut target = open(&scratch_storage());
        // A stale edge that the checkpoint does not contain.
        target
            .apply([entry(
                1,
                leader_stamped(vec![event(9, "stale"), linking(8, "stale source", "x", 9)]),
            )])
            .await
            .expect("apply target");
        send(&mut source, &mut target).await;

        assert_eq!(edges(&target).await, expected);
    }

    /// Every `es_events` row of `store`, tombstones included, in position order.
    async fn event_rows(store: &StateMachineStore) -> Vec<event_store::EventRow> {
        let conn = store.db.read().await.expect("read guard");
        event_store::read_page(&conn, event_store::EVENTS_TABLE, None, u64::MAX).expect("rows")
    }

    /// A store whose one event, id `[7; 16]`, has expired into a tombstone.
    async fn store_with_event_tombstone() -> StateMachineStore {
        store_with_event_tombstone_kept_for(Some("PT1M")).await
    }

    /// [`store_with_event_tombstone`], with `tombstone_ttl` as the topic's `tombstoneTtl`.
    async fn store_with_event_tombstone_kept_for(tombstone_ttl: Option<&str>) -> StateMachineStore {
        let mut source = open(&scratch_storage());
        let declare = leader_stamped(vec![
            control(
                uuid::Uuid::nil(),
                crate::group_config::GROUP_CREATED,
                serde_json::json!({}),
            ),
            control(
                uuid::Uuid::from_bytes([100; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": crate::topic::REGISTRY_TYPE,
                    "asProjection": true,
                    "ttl": "PT0S",
                    "tombstoneTtl": "PT0S",
                }),
            ),
            control(
                uuid::Uuid::from_bytes([101; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": "snapshot-test",
                    "ttl": "PT0.01S",
                    "tombstoneTtl": tombstone_ttl,
                }),
            ),
        ]);
        let mut chunk = crate::ttl::chunk_bundle(
            GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk.headers.set(bundle::ES_INGESTED_AT, "1000100");
        chunk.headers.set(bundle::ES_GOVERNING_TTL, "null");
        source
            .apply([
                entry(1, declare),
                entry(2, leader_stamped(vec![event(7, "expires")])),
                entry(3, bundle::encode(&chunk)),
            ])
            .await
            .expect("apply");
        source
    }

    /// An event tombstone is state: a checkpoint carries it, although its bytes are shredded, so
    /// the member that installs it still refuses the expired event's id.
    #[tokio::test]
    async fn event_tombstones_round_trip_through_a_checkpoint() {
        let mut source = store_with_event_tombstone().await;
        let rows = event_rows(&source).await;
        let tombstone = rows.last().expect("the tombstone");
        assert_eq!(tombstone.id, uuid::Uuid::from_bytes([7; 16]).to_string());
        assert_eq!(
            tombstone.deleted_by.as_deref(),
            Some(bundle::ES_TTL_TIME_CHECK)
        );

        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;

        assert_eq!(event_rows(&target).await, rows);
        assert_eq!(
            target.read_events().await.expect("read"),
            source.read_events().await.expect("read")
        );
        let responses = target
            .apply([entry(4, leader_stamped(vec![event(7, "again")]))])
            .await
            .expect("apply");
        assert_eq!(responses[0].parts[0].outcome, Outcome::Duplicate);
    }

    /// A tombstone of a topic whose `tombstoneTtl` is `null` has no deadline, and a checkpoint
    /// carries it like any other.
    #[tokio::test]
    async fn an_event_tombstone_that_never_expires_round_trips_through_a_checkpoint() {
        let mut source = store_with_event_tombstone_kept_for(None).await;
        let rows = event_rows(&source).await;
        let tombstone = rows.last().expect("the tombstone");
        assert!(tombstone.deleted_by.is_some());
        assert_eq!(tombstone.delete_after, None);

        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;

        assert_eq!(event_rows(&target).await, rows);
    }

    /// A tombstone's bytes are shredded, so its document must name its id, topic and kind. A
    /// tombstone document that lacks any of them is refused as malformed.
    #[tokio::test]
    async fn malformed_event_tombstones_are_refused() {
        let mut source = store_with_event_tombstone().await;
        let (_, view) = checkpoint_of(&mut source).await;
        let whole = String::from_utf8(stream_bytes(&view, None).await).expect("text events");
        let tombstone = whole
            .find("es-meta-event-deleted-by")
            .expect("a tombstone document");
        let line_of = |name: &str| {
            let start = whole[..tombstone]
                .rfind(name)
                .unwrap_or_else(|| tombstone + whole[tombstone..].find(name).expect("the header"));
            let end = start + whole[start..].find("\r\n").expect("a line end") + 2;
            whole[start..end].to_string()
        };
        let target = open(&scratch_storage());
        for name in [
            "es-meta-event-id:",
            "es-meta-event-topic:",
            "es-meta-event-kind:",
        ] {
            let tampered = whole.replacen(&line_of(name), "", 1);
            let err = target
                .receive_checkpoint(arriving(tampered.as_bytes(), false))
                .await
                .err()
                .unwrap_or_else(|| panic!("a tombstone without {name} was accepted"));
            assert!(matches!(err, ReceiveError::Malformed(_)), "{name}: {err}");
            assert!(
                err.to_string().contains(name.trim_end_matches(':')),
                "{name}: {err}"
            );
        }
    }

    fn evict_request(n: u8, root: u8) -> Part<'static> {
        crate::evict::request_bundle(
            uuid::Uuid::from_bytes([n; 16]).to_string(),
            &crate::evict::EvictRequestBody::new(
                uuid::Uuid::from_bytes([root; 16]).to_string(),
                "physical",
            ),
        )
        .parts
        .remove(0)
    }

    /// A checkpoint taken mid-purge must carry the ongoing-purges row, or the member that installs
    /// it holds the request without the row: it would never finish that purge as leader, and its
    /// `es_evict_purges` would differ from every other member's.
    #[tokio::test]
    async fn an_ongoing_purge_survives_a_checkpoint_install() {
        let mut source = open(&scratch_storage());
        let responses = source
            .apply([
                entry(1, leader_stamped(vec![event(1, "root")])),
                entry(2, leader_stamped(vec![evict_request(2, 1)])),
            ])
            .await
            .expect("apply");
        assert_eq!(responses[1].parts[0].outcome, Outcome::Applied);
        let expected = source.read_purges().await.expect("read purges");
        assert_eq!(expected.len(), 1);
        assert_eq!((expected[0].log_index, expected[0].part), (2, 0));

        // The target starts with a stale purge of its own, which the install must replace.
        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, leader_stamped(vec![evict_request(9, 8)]))])
            .await
            .expect("apply target");
        send(&mut source, &mut target).await;

        assert_eq!(target.read_purges().await.expect("read purges"), expected);
        assert_eq!(
            target.read_events().await.expect("read target"),
            source.read_events().await.expect("read source")
        );
    }

    /// The group configuration must survive a checkpoint install even when the
    /// `group.configured` event that set it has not: the projection is replicated state of its
    /// own, not something rebuilt from the events the checkpoint carries.
    #[tokio::test]
    async fn the_group_configuration_survives_a_checkpoint_install() {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, crate::group_config::GROUP_CONFIGURED);
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([1; 16]).to_string());
        headers.push(bundle::ES_TOPIC, GroupId::nil().to_string());
        headers.push(bundle::ES_TTL, "null");
        let configured = Part::new(
            headers,
            crate::group_config::GroupConfiguredBody::new("name", "orders").encode(),
        );
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![configured]))])
            .await
            .expect("apply");

        // The event goes, as eviction would take it; its projection stays.
        let tx = source.db.begin().await.expect("begin");
        tx.execute(Sql::new("DELETE FROM es_events").expect("checked"))
            .expect("delete");
        tx.commit().expect("commit");

        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;

        assert_eq!(
            target.read_config().await.expect("read config"),
            BTreeMap::from([
                (
                    crate::group_config::BOOTSTRAPPED_KEY.to_string(),
                    "1".to_string()
                ),
                ("name".to_string(), "orders".to_string()),
            ])
        );
        assert_eq!(target.read_events().await.expect("read events"), vec![]);
    }

    /// The bootstrap fact travels in the checkpoint, so a member that installs one after the
    /// group's first entry refuses a later declaration of the registry, as the source does.
    #[tokio::test]
    async fn the_bootstrap_fact_survives_a_checkpoint_install() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, leader_stamped(vec![event(1, "first")]))])
            .await
            .expect("apply");
        let mut target = open(&scratch_storage());
        send(&mut source, &mut target).await;
        assert_eq!(
            target
                .read_config()
                .await
                .expect("read config")
                .get(crate::group_config::BOOTSTRAPPED_KEY)
                .map(String::as_str),
            Some("1")
        );

        let late = declaring(&[]);
        for store in [&mut source, &mut target] {
            let responses = store.apply([entry(2, late.clone())]).await.expect("apply");
            assert_eq!(
                responses[0].parts[1].outcome,
                Outcome::Rejected(crate::topic::registry_after_first_entry()),
                "{responses:?}"
            );
        }
    }

    /// Reopening an existing store finds its schema, its rows and the last applied log id.
    #[tokio::test]
    async fn reopening_a_store_keeps_its_events() {
        let storage = scratch_storage();
        {
            let mut store = open(&storage);
            store
                .apply([entry(1, leader_stamped(vec![event(1, "durable")]))])
                .await
                .expect("apply");
        }

        // The second open must find the schema rather than recreate it.
        let mut reopened = open(&storage);
        let rows = reopened.read_events().await.expect("read");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"durable");
        let (last_applied, _membership) = reopened.applied_state().await.expect("applied state");
        assert_eq!(last_applied.map(|log_id| log_id.index), Some(1));
    }

    /// A store whose `es.consumers` table exists opens again, and keeps the consumer's position.
    #[tokio::test]
    async fn reopening_a_store_keeps_its_consumer_positions() {
        let consumer = "0193b2f4-0000-7000-8000-00000000c0de";
        let storage = scratch_storage();
        {
            let mut store = open(&storage);
            let mut ack = linking(2, "", crate::bundle::kinds::ACKED_LINK, 1);
            ack.headers
                .set(bundle::ES_EVENT_KIND, crate::bundle::kinds::ACK);
            ack.headers
                .set(bundle::ES_TOPIC, crate::bundle::kinds::ACKS_TOPIC);
            ack.headers.push(bundle::ES_CONSUMER, consumer);
            store
                .apply([
                    entry(1, leader_stamped(vec![event(1, "acked")])),
                    entry(2, leader_stamped(vec![ack])),
                ])
                .await
                .expect("apply");
        }

        let reopened = open(&storage);
        let row = reopened
            .read_projection_row(&ProjectionType::consumers(), consumer)
            .await
            .expect("read")
            .expect("the consumer's row");
        let position: crate::topic::ConsumerPosition =
            serde_json::from_slice(&row.body).expect("position");
        assert_eq!(
            position,
            crate::topic::ConsumerPosition { index: 1, part: 0 }
        );
    }

    /// `PRAGMA foreign_keys` is per connection, so the cascade must hold on the connection a
    /// reopened store makes, not only on the one that created the schema.
    #[tokio::test]
    async fn evicting_a_target_cascades_its_edges_after_a_reopen() {
        let storage = scratch_storage();
        {
            let mut store = open(&storage);
            let mut target = event(2, "target");
            target.headers.set(bundle::ES_TTL, "PT1S");
            store
                .apply([entry(
                    1,
                    leader_stamped(vec![target, linking(3, "source", "physical", 2)]),
                )])
                .await
                .expect("apply");
            assert_eq!(edges(&store).await.len(), 1);
        }

        let mut reopened = open(&storage);
        let mut chunk = crate::ttl::chunk_bundle(
            crate::types::GroupId::nil(),
            crate::ttl::EVENTS_TTL_CHUNK,
            &crate::ttl::TtlChunkBody::events(10),
        );
        chunk.headers.set(bundle::ES_INGESTED_AT, "1001500");
        chunk.headers.set(bundle::ES_GOVERNING_TTL, "null");
        reopened
            .apply([entry(2, bundle::encode(&chunk))])
            .await
            .expect("apply eviction");

        let rows = reopened.read_events().await.expect("read");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"source");
        assert_eq!(edges(&reopened).await, vec![]);
    }

    // --- projection tables in checkpoints ---

    /// A part on the group-topic of [`open`]'s group, the nil group.
    fn control(id: uuid::Uuid, kind: &'static str, body: serde_json::Value) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_ID, id.to_string());
        headers.push(bundle::ES_TOPIC, GroupId::nil().to_string());
        headers.push(bundle::ES_TTL, "null");
        Part::new(headers, body.to_string().into_bytes())
    }

    /// A bootstrap bundle that declares the registry and `widgets`, a projection type with
    /// `consensus: bypass` and a TTL of one minute, whose tombstones are kept forever.
    fn declaring_bypassed_widgets() -> Vec<u8> {
        declaring_bypassed_widgets_with(None)
    }

    /// [`declaring_bypassed_widgets`], with `widgets` declared with `tombstone_ttl`, an ISO 8601
    /// duration, or `None` for `null`.
    fn declaring_bypassed_widgets_with(tombstone_ttl: Option<&str>) -> Vec<u8> {
        leader_stamped(vec![
            control(
                uuid::Uuid::nil(),
                crate::group_config::GROUP_CREATED,
                serde_json::json!({}),
            ),
            control(
                uuid::Uuid::from_bytes([100; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": crate::topic::REGISTRY_TYPE,
                    "asProjection": true,
                    "ttl": "PT0S",
                    "tombstoneTtl": "PT0S",
                }),
            ),
            control(
                uuid::Uuid::from_bytes([101; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": "widgets",
                    "asProjection": true,
                    "ttl": "PT1M",
                    "tombstoneTtl": tombstone_ttl,
                    "consensus": "bypass",
                }),
            ),
        ])
    }

    /// A projection write of `kind` to widget `n`, at `source_index`.
    fn widget_write(kind: &'static str, n: u8, source_index: u64) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind);
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        headers.push(bundle::ES_TOPIC, "widgets");
        headers.push(bundle::ES_SOURCE_INDEX, source_index.to_string());
        if kind == crate::topic::PROJECTION_ENTRY_DELETED {
            headers.push(
                bundle::ES_DELETED_BY,
                uuid::Uuid::from_bytes([9; 16]).to_string(),
            );
        }
        headers.push(bundle::CONTENT_TYPE, "text/plain");
        Part::new(headers, format!("widget {n}").into_bytes())
    }

    /// A bundle of `parts`, stamped at 1 000 000 as the leader stamps a bypassed write.
    fn bypassed_bundle(atomic: bool, parts: Vec<Part<'static>>) -> Bundle<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_INGESTED_AT, "1000000");
        headers.push(bundle::ES_ATOMIC, atomic.to_string());
        Bundle::new(headers, parts)
    }

    fn drain(feed: &mut broadcast::Receiver<Arc<ProjectionWrite>>) -> Vec<ProjectionWrite> {
        let mut out = Vec::new();
        while let Ok(write) = feed.try_recv() {
            out.push((*write).clone());
        }
        out
    }

    fn consensus_header(row: &ProjectionRow) -> Option<String> {
        let headers: Headers = serde_json::from_slice(&row.headers).expect("headers");
        headers.get(bundle::ES_CONSENSUS).map(str::to_string)
    }

    /// The leader stores a bypassed write in one transaction outside the log: each row and
    /// tombstone carries `es-consensus: bypass` and the `delete_after` that the stamp gives,
    /// each write that wins the guard is announced, and the stored rows come back for the push.
    /// The response reports the last applied log index.
    #[tokio::test]
    async fn the_leader_stores_and_announces_a_bypassed_write() {
        use crate::topic::{PROJECTION_ENTRY_DELETED, PROJECTION_ENTRY_UPSERTED};
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, declaring_bypassed_widgets())])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        let mut feed = store.projection_writes();

        let (response, pushed) = store
            .store_bypassed(bypassed_bundle(
                true,
                vec![
                    widget_write(PROJECTION_ENTRY_UPSERTED, 1, 5),
                    widget_write(PROJECTION_ENTRY_DELETED, 2, 5),
                ],
            ))
            .await
            .expect("store");
        assert_eq!(response.index, 1);
        assert_eq!(response.ingested_at, Some(1_000_000));
        assert!(
            response
                .parts
                .iter()
                .all(|p| p.outcome == Outcome::Applied && !p.stored),
            "{response:?}"
        );
        let stored = rows_of(&store, "widgets").await.expect("table");
        assert_eq!(
            pushed,
            stored
                .iter()
                .map(|row| (widgets.clone(), row.clone()))
                .collect::<Vec<_>>()
        );
        let (upserted, tombstone) = (&stored[0], &stored[1]);
        assert_eq!(consensus_header(upserted).as_deref(), Some("bypass"));
        assert_eq!(consensus_header(tombstone).as_deref(), Some("bypass"));
        assert_eq!(upserted.delete_after, Some(1_060_000));
        assert_eq!(upserted.body, b"widget 1");
        assert!(tombstone.deleted_by.is_some());
        assert_eq!(
            drain(&mut feed),
            vec![
                ProjectionWrite::stored(widgets.clone(), upserted.clone(), true),
                ProjectionWrite::stored(widgets.clone(), tombstone.clone(), true),
            ]
        );
        // A write that loses the guard is applied, stores nothing, and is neither announced nor
        // pushed.
        let (response, pushed) = store
            .store_bypassed(bypassed_bundle(
                true,
                vec![widget_write(PROJECTION_ENTRY_UPSERTED, 1, 4)],
            ))
            .await
            .expect("store");
        assert_eq!(response.parts[0].outcome, Outcome::Applied);
        assert_eq!(pushed, vec![]);
        assert_eq!(drain(&mut feed), vec![]);
        assert_eq!(rows_of(&store, "widgets").await.expect("table"), stored);
    }

    /// `es-atomic` governs a bypassed write's rejections as it does a logged entry's: one
    /// rejected part rolls back every part of an atomic bundle, and only itself in a non-atomic
    /// one.
    #[tokio::test]
    async fn a_bypassed_write_follows_es_atomic() {
        use crate::topic::{PROJECTION_ENTRY_DELETED, PROJECTION_ENTRY_UPSERTED};
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, declaring_bypassed_widgets())])
            .await
            .expect("apply");
        let mut feed = store.projection_writes();
        let parts = || {
            let mut no_deleted_by = widget_write(PROJECTION_ENTRY_DELETED, 2, 5);
            no_deleted_by.headers = {
                let mut headers = Headers::new();
                for (name, value) in no_deleted_by.headers.iter() {
                    if name != bundle::ES_DELETED_BY {
                        headers.push(name.to_string(), value.to_string());
                    }
                }
                headers
            };
            vec![widget_write(PROJECTION_ENTRY_UPSERTED, 1, 5), no_deleted_by]
        };

        let (response, pushed) = store
            .store_bypassed(bypassed_bundle(true, parts()))
            .await
            .expect("store");
        assert!(
            response
                .parts
                .iter()
                .all(|p| matches!(p.outcome, Outcome::Rejected(_))),
            "{response:?}"
        );
        assert_eq!(pushed, vec![]);
        assert_eq!(drain(&mut feed), vec![]);
        assert_eq!(rows_of(&store, "widgets").await, Some(vec![]));

        let (response, pushed) = store
            .store_bypassed(bypassed_bundle(false, parts()))
            .await
            .expect("store");
        assert_eq!(response.parts[0].outcome, Outcome::Applied);
        assert!(matches!(response.parts[1].outcome, Outcome::Rejected(_)));
        assert_eq!(pushed.len(), 1);
        assert_eq!(drain(&mut feed).len(), 1);
        assert_eq!(rows_of(&store, "widgets").await.map(|r| r.len()), Some(1));
    }

    /// A follower stores pushed rows as the leader sent them, through the guard, in one
    /// transaction, and announces each row that wins it, a tombstone as a bypassed delete. A row
    /// whose type has no table here stores none of the push.
    #[tokio::test]
    async fn a_follower_stores_a_push_through_the_guard_and_announces_it() {
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, declaring_bypassed_widgets())])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        let mut feed = store.projection_writes();
        let live = |n: u8, source_index: u64| {
            let mut headers = Headers::new();
            crate::storage::projection::mark_bypassed(&mut headers);
            ProjectionRow {
                id: uuid::Uuid::from_bytes([n; 16]).to_string(),
                source_index,
                headers: serde_json::to_vec(&headers).expect("headers"),
                body: format!("widget {n} at {source_index}").into_bytes(),
                delete_after: Some(42),
                deleted_by: None,
                upserted_at: 42,
                upserted_log_index: 1,
                upserted_part: 0,
            }
        };
        let tombstone = ProjectionRow::tombstone(
            uuid::Uuid::from_bytes([2; 16]).to_string(),
            7,
            "deleter",
            None,
            crate::storage::projection::WrittenBy {
                at: 42,
                log_index: 1,
                part: 1,
            },
            true,
        );

        store
            .store_pushed(vec![
                (widgets.clone(), live(1, 5)),
                (widgets.clone(), tombstone.clone()),
            ])
            .await
            .expect("store")
            .expect("stored");
        assert_eq!(
            rows_of(&store, "widgets").await,
            Some(vec![live(1, 5), tombstone.clone()])
        );
        assert_eq!(
            drain(&mut feed),
            vec![
                ProjectionWrite::Upserted {
                    projection_type: widgets.clone(),
                    row: live(1, 5),
                },
                ProjectionWrite::Deleted {
                    projection_type: widgets.clone(),
                    id: tombstone.id.clone(),
                    source_index: 7,
                    deleted_by: "deleter".to_string(),
                    bypassed: true,
                },
            ]
        );

        // A push that loses the guard stores nothing and is not announced.
        store
            .store_pushed(vec![(widgets.clone(), live(1, 5))])
            .await
            .expect("store")
            .expect("stored");
        assert_eq!(drain(&mut feed), vec![]);

        let gadgets = ProjectionType::new("gadgets").expect("name");
        let refused = store
            .store_pushed(vec![(widgets.clone(), live(1, 9)), (gadgets, live(3, 1))])
            .await
            .expect("store")
            .expect_err("gadgets has no table");
        assert!(refused.contains("gadgets"), "{refused}");
        assert_eq!(drain(&mut feed), vec![]);
        assert_eq!(
            rows_of(&store, "widgets").await,
            Some(vec![live(1, 5), tombstone])
        );
    }

    /// When the follower's registry gives the type a tombstone TTL of `0`, a pushed delete that
    /// wins the guard removes the row and keeps no tombstone. It is still announced as a
    /// bypassed delete, and nothing then refuses a stale upsert.
    #[tokio::test]
    async fn a_follower_keeps_no_pushed_tombstone_for_a_type_that_keeps_none() {
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, declaring_bypassed_widgets_with(Some("PT0S")))])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        let live = |source_index: u64| {
            let mut headers = Headers::new();
            crate::storage::projection::mark_bypassed(&mut headers);
            ProjectionRow {
                id: uuid::Uuid::from_bytes([1; 16]).to_string(),
                source_index,
                headers: serde_json::to_vec(&headers).expect("headers"),
                body: format!("widget at {source_index}").into_bytes(),
                delete_after: Some(42),
                deleted_by: None,
                upserted_at: 42,
                upserted_log_index: 1,
                upserted_part: 0,
            }
        };
        let tombstone = ProjectionRow::tombstone(
            uuid::Uuid::from_bytes([1; 16]).to_string(),
            7,
            "deleter",
            None,
            crate::storage::projection::WrittenBy {
                at: 42,
                log_index: 1,
                part: 1,
            },
            true,
        );
        store
            .store_pushed(vec![(widgets.clone(), live(5))])
            .await
            .expect("store")
            .expect("stored");
        let mut feed = store.projection_writes();

        store
            .store_pushed(vec![(widgets.clone(), tombstone.clone())])
            .await
            .expect("store")
            .expect("stored");
        assert_eq!(rows_of(&store, "widgets").await, Some(vec![]));
        assert_eq!(
            drain(&mut feed),
            vec![ProjectionWrite::Deleted {
                projection_type: widgets.clone(),
                id: tombstone.id.clone(),
                source_index: 7,
                deleted_by: "deleter".to_string(),
                bypassed: true,
            }]
        );

        store
            .store_pushed(vec![(widgets.clone(), live(6))])
            .await
            .expect("store")
            .expect("stored");
        assert_eq!(rows_of(&store, "widgets").await, Some(vec![live(6)]));
    }

    /// A bootstrap bundle that declares the registry, and `projection_types` after it.
    fn declaring(projection_types: &[&str]) -> Vec<u8> {
        let mut parts = vec![
            control(
                uuid::Uuid::nil(),
                crate::group_config::GROUP_CREATED,
                serde_json::json!({}),
            ),
            control(
                uuid::Uuid::from_bytes([100; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": crate::topic::REGISTRY_TYPE,
                    "asProjection": true,
                    "ttl": "PT0S",
                    "tombstoneTtl": "PT0S",
                }),
            ),
        ];
        for (n, name) in projection_types.iter().enumerate() {
            parts.push(control(
                uuid::Uuid::from_bytes([101 + n as u8; 16]),
                crate::topic::TOPIC_CREATED,
                serde_json::json!({
                    "name": name,
                    "asProjection": true,
                    "ttl": "PT1M",
                    "tombstoneTtl": null,
                }),
            ));
        }
        leader_stamped(parts)
    }

    /// A `topic.changed` of `name`, with `recalculate_existing`.
    fn recalculating(n: u8, name: &str, recalculate_existing: serde_json::Value) -> Part<'static> {
        control(
            uuid::Uuid::from_bytes([n; 16]),
            crate::topic::TOPIC_CHANGED,
            serde_json::json!({
                "name": name,
                "ttl": "PT1S",
                "recalculateExisting": recalculate_existing,
            }),
        )
    }

    /// An upsert of row `n` of `widgets`.
    fn upserted_widget(n: u8) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(
            bundle::ES_EVENT_KIND,
            crate::topic::PROJECTION_ENTRY_UPSERTED,
        );
        headers.push(bundle::ES_ID, uuid::Uuid::from_bytes([n; 16]).to_string());
        headers.push(bundle::ES_TOPIC, "widgets");
        headers.push(bundle::ES_SOURCE_INDEX, "1");
        Part::new(headers, b"{}".to_vec())
    }

    /// A checkpoint taken mid-recalculation must carry the `es_ttl_recalcs` row with its cursor,
    /// as it carries an ongoing purge: otherwise the member that installs it would never finish
    /// the recalculation as leader, and its table would differ from every other member's.
    #[tokio::test]
    async fn an_ongoing_ttl_recalculation_survives_a_checkpoint_install() {
        let chunk = |log_index: u64| {
            let mut bundle = crate::ttl::recalc_chunk_bundle(
                GroupId::nil(),
                &crate::ttl::TtlRecalcChunkBody {
                    recalc_log_index: log_index,
                    recalc_part: 0,
                    max_rows: 1,
                },
            );
            bundle.headers.set(bundle::ES_INGESTED_AT, "1000000");
            bundle.headers.set(bundle::ES_GOVERNING_TTL, "null");
            bundle::encode(&bundle)
        };
        let mut source = open(&scratch_storage());
        let responses = source
            .apply([
                entry(1, declaring(&["widgets"])),
                entry(
                    2,
                    leader_stamped(vec![upserted_widget(1), upserted_widget(2)]),
                ),
                entry(
                    3,
                    leader_stamped(vec![recalculating(
                        3,
                        "widgets",
                        serde_json::json!({ "mode": "absolute", "deleteAfter": 5 }),
                    )]),
                ),
                entry(4, chunk(3)),
                // An events topic too, whose cursor is a position.
                entry(5, leader_stamped(vec![event(20, "a"), event(21, "b")])),
                entry(
                    6,
                    leader_stamped(vec![recalculating(
                        6,
                        "snapshot-test",
                        serde_json::json!({ "mode": "absolute", "deleteAfter": 5 }),
                    )]),
                ),
                entry(7, chunk(6)),
            ])
            .await
            .expect("apply");
        assert_eq!(responses[2].parts[0].outcome, Outcome::Applied);
        assert_eq!(responses[5].parts[0].outcome, Outcome::Applied);
        let expected = source.read_recalcs().await.expect("read recalcs");
        let positions: Vec<_> = expected.iter().map(|r| (r.log_index, r.part)).collect();
        assert_eq!(positions, vec![(3, 0), (6, 0)]);
        assert_eq!(
            expected[0].cursor,
            crate::storage::event_store::RecalcCursor::Projection(Some(
                uuid::Uuid::from_bytes([1; 16]).to_string()
            )),
            "the first chunk moved the projection cursor"
        );
        assert_eq!(
            expected[1].cursor,
            crate::storage::event_store::RecalcCursor::Events(Some((5, 0))),
            "the first chunk moved the events cursor"
        );

        // The target starts with a recalculation of its own, which the install must replace.
        let mut target = open(&scratch_storage());
        target
            .apply([
                entry(1, declaring(&["gadgets"])),
                entry(
                    2,
                    leader_stamped(vec![recalculating(
                        9,
                        "gadgets",
                        serde_json::json!({ "mode": "relative" }),
                    )]),
                ),
            ])
            .await
            .expect("apply target");
        send(&mut source, &mut target).await;

        assert_eq!(target.read_recalcs().await.expect("read recalcs"), expected);
    }

    /// Widget `n`, a tombstone when `n` is 5.
    fn widget(n: u8, delete_after: Option<i64>) -> ProjectionRow {
        let mut headers = Headers::new();
        headers.push(bundle::CONTENT_TYPE, "application/json");
        headers.push("x-widget", n.to_string());
        ProjectionRow {
            id: uuid::Uuid::from_bytes([n; 16]).to_string(),
            source_index: u64::from(n) * 10,
            headers: serde_json::to_vec(&headers).expect("headers"),
            body: format!("{{\"widget\":{n}}}").into_bytes(),
            delete_after,
            deleted_by: (n == 5).then(|| uuid::Uuid::from_bytes([n; 16]).to_string()),
            upserted_at: i64::from(n) * 1_000,
            upserted_log_index: u64::from(n) * 10,
            upserted_part: u32::from(n),
        }
    }

    /// Writes rows straight into a projection table, as a projection write would.
    async fn put_rows(store: &StateMachineStore, projection_type: &ProjectionType, count: u8) {
        let tx = store.db.begin().await.expect("begin");
        for n in 1..=count {
            let delete_after = (n % 2 == 0).then_some(2_000_000 + i64::from(n));
            projection::put_row(&tx, projection_type, widget(n, delete_after)).expect("put");
        }
        tx.commit().expect("commit");
    }

    async fn rows_of(store: &StateMachineStore, name: &str) -> Option<Vec<ProjectionRow>> {
        store
            .read_projection_rows(&ProjectionType::new_or_reserved(name).expect("name"))
            .await
            .expect("read rows")
    }

    /// A page of a type that the registry does not list is empty, not an error, so that a row
    /// subscription to a type that this member does not know yet can send its empty snapshot
    /// (ADR 0017). A listed type whose table is missing is an error.
    #[tokio::test]
    async fn a_page_of_an_unlisted_type_is_empty_and_of_a_listed_type_without_a_table_an_error() {
        let mut store = open(&scratch_storage());
        let unknown = ProjectionType::new("gadgets").expect("name");
        assert_eq!(
            store
                .read_projection_page(&unknown, None, 10)
                .await
                .expect("read page"),
            Vec::new()
        );

        store
            .apply([entry(1, declaring(&["widgets"]))])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        let tx = store.db.begin().await.expect("begin");
        tx.execute(Sql::new(format!("DROP TABLE {}", widgets.table())).expect("sql"))
            .expect("drop");
        tx.commit().expect("commit");
        let error = store
            .read_projection_page(&widgets, None, 10)
            .await
            .expect_err("a listed type without a table");
        assert!(error.to_string().contains("no table"), "{error}");
        assert_eq!(
            store
                .read_projection_page(&unknown, None, 10)
                .await
                .expect("read page"),
            Vec::new()
        );
    }

    /// A checkpoint carries every table that the registry lists, the registry's own included,
    /// with each row's headers, body, source index, `delete_after` and tombstone. Installing it drops the
    /// projection tables that the target's registry listed and the checkpoint does not.
    #[tokio::test]
    async fn projection_tables_round_trip_through_a_checkpoint() {
        let mut source = open(&scratch_storage());
        let responses = source
            .apply([
                entry(1, declaring(&["widgets", "empty"])),
                entry(2, leader_stamped(vec![event(7, "auto-creates a row")])),
            ])
            .await
            .expect("apply");
        assert!(
            responses
                .iter()
                .flat_map(|r| &r.parts)
                .all(|p| p.outcome == Outcome::Applied),
            "{responses:?}"
        );
        let widgets = ProjectionType::new("widgets").expect("name");
        put_rows(&source, &widgets, 5).await;
        assert_eq!(
            source.projection_types().await.expect("types"),
            vec![
                ProjectionType::new("empty").expect("name"),
                ProjectionType::registry(),
                widgets.clone(),
            ]
        );

        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, declaring(&["stale"]))])
            .await
            .expect("apply target");
        assert!(rows_of(&target, "stale").await.is_some());

        send(&mut source, &mut target).await;

        for name in [crate::topic::REGISTRY_TYPE, "widgets", "empty"] {
            assert_eq!(
                rows_of(&target, name).await,
                rows_of(&source, name).await,
                "{name}"
            );
        }
        assert_eq!(rows_of(&target, "widgets").await.map(|r| r.len()), Some(5));
        assert!(rows_of(&target, "widgets").await.expect("widgets")[4]
            .deleted_by
            .is_some());
        assert_eq!(rows_of(&target, "empty").await, Some(vec![]));
        assert_eq!(rows_of(&target, "stale").await, None);
        assert_eq!(
            target.lookup_topic("snapshot-test").await.expect("lookup"),
            source.lookup_topic("snapshot-test").await.expect("lookup"),
        );
        assert_eq!(
            target
                .lookup_topic("widgets")
                .await
                .expect("lookup")
                .map(|entry| entry.ttl),
            Some(Some(std::time::Duration::from_millis(60_000)))
        );
        assert_eq!(target.staged_checkpoint().await.expect("staged"), None);
    }

    /// Writes consumer `n`'s position row, as `apply()` does for an ack.
    async fn put_consumer(store: &StateMachineStore, n: u8) {
        let consumers = ProjectionType::consumers();
        let tx = store.db.begin().await.expect("begin");
        projection::create_table(&tx, &consumers).expect("create");
        projection::put_row(&tx, &consumers, widget(n, None)).expect("put");
        tx.commit().expect("commit");
    }

    /// A checkpoint carries `es.consumers`, so a member that catches up from one keeps the
    /// consumers' positions, and installing it replaces the target's rows. A checkpoint without
    /// the table drops the target's.
    #[tokio::test]
    async fn consumer_positions_round_trip_through_a_checkpoint() {
        let consumers = crate::topic::CONSUMERS_TYPE;
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, declaring(&[]))])
            .await
            .expect("apply");
        put_consumer(&source, 1).await;
        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, declaring(&[]))])
            .await
            .expect("apply target");
        put_consumer(&target, 2).await;

        send(&mut source, &mut target).await;

        let rows = rows_of(&target, consumers).await;
        assert_eq!(rows, rows_of(&source, consumers).await);
        assert_eq!(rows.map(|rows| rows.len()), Some(1));

        let mut bare = open(&scratch_storage());
        bare.apply([entry(1, declaring(&[]))])
            .await
            .expect("apply bare");
        let mut target = open(&scratch_storage());
        target
            .apply([entry(1, declaring(&[]))])
            .await
            .expect("apply target");
        put_consumer(&target, 2).await;
        send(&mut bare, &mut target).await;
        assert_eq!(rows_of(&target, consumers).await, None);
    }

    /// `es.consumers` has no registry row, so a page of it before any ack is empty, not an error.
    #[tokio::test]
    async fn a_page_of_the_consumer_positions_before_any_ack_is_empty() {
        let mut store = open(&scratch_storage());
        store
            .apply([entry(1, declaring(&[]))])
            .await
            .expect("apply");
        assert_eq!(
            store
                .read_projection_page(&ProjectionType::consumers(), None, 10)
                .await
                .expect("read page"),
            Vec::new()
        );
    }

    /// The receiver refuses projection rows that do not match the header and end documents: a row
    /// of an unlisted type, a wrong end count, a missing row document, and a header or end
    /// document that lacks `projection_types` or a row count.
    #[tokio::test]
    async fn malformed_projection_rows_are_refused() {
        let mut source = open(&scratch_storage());
        source
            .apply([entry(1, declaring(&["widgets"]))])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        put_rows(&source, &widgets, 3).await;
        let (_, view) = checkpoint_of(&mut source).await;
        let whole = String::from_utf8(stream_bytes(&view, None).await).expect("text rows");

        let row = "es-meta-projection-type: widgets";
        let unlisted = whole.replacen(row, "es-meta-projection-type: gadgets", 1);

        let count = "es-meta-checkpoint-projection-rows: ";
        let at = whole.rfind(count).expect("an end document") + count.len();
        let digits = whole[at..]
            .find(|c: char| !c.is_ascii_digit())
            .expect("a line end");
        let rows: u64 = whole[at..at + digits].parse().expect("a count");
        let miscounted = format!("{}{}{}", &whole[..at], rows + 1, &whole[at + digits..]);

        let framing = "Content-Length: ";
        let row_at = whole.find(row).expect("a row document");
        let start = whole[..row_at].rfind(framing).expect("its framing");
        let end = row_at + whole[row_at..].find(framing).expect("a later document");
        let dropped = format!("{}{}", &whole[..start], &whole[end..]);

        // Each edit keeps its document's length, so the framing still parses.
        let no_types = whole.replacen("\"projection_types\"", "\"projection_typez\"", 1);
        let renamed = "es-meta-checkpoint-projection-xxxx";
        let no_header_count = whole.replacen(count.trim_end_matches(": "), renamed, 1);
        let end_at = whole.rfind(count).expect("an end document");
        let no_end_count = format!(
            "{}{}{}",
            &whole[..end_at],
            renamed,
            &whole[end_at + renamed.len()..]
        );

        for (case, tampered) in [
            ("a row of an unlisted type", unlisted),
            ("an end document with another row count", miscounted),
            ("a missing row document", dropped),
            ("a header document without projection_types", no_types),
            ("a header document without a row count", no_header_count),
            ("an end document without a row count", no_end_count),
        ] {
            // A fresh target per case: a failed receive leaves rows staged, and a later stream of
            // the same checkpoint would resume from them.
            let target = open(&scratch_storage());
            let err = target
                .receive_checkpoint(arriving(tampered.as_bytes(), false))
                .await
                .err()
                .unwrap_or_else(|| panic!("{case} was accepted"));
            assert!(matches!(err, ReceiveError::Malformed(_)), "{case}: {err}");
        }
    }

    /// A stream cut off among the projection rows resumes after the staged events and sends every
    /// row again; the rows that were already staged are replaced, not counted twice.
    #[tokio::test]
    async fn a_resumed_stream_sends_the_projection_rows_again() {
        let mut source = open(&scratch_storage());
        source
            .apply([
                entry(1, declaring(&["widgets"])),
                entry(2, leader_stamped(vec![event(7, "an event")])),
            ])
            .await
            .expect("apply");
        let widgets = ProjectionType::new("widgets").expect("name");
        put_rows(&source, &widgets, 80).await;
        let (meta, view) = checkpoint_of(&mut source).await;
        let whole = stream_bytes(&view, None).await;

        let marker = b"es-meta-projection-type: widgets";
        let rows_at: Vec<usize> = whole
            .windows(marker.len())
            .enumerate()
            .filter(|(_, w)| *w == marker)
            .map(|(at, _)| at)
            .collect();
        assert_eq!(rows_at.len(), 80);
        let cut = rows_at[40];

        let mut target = open(&scratch_storage());
        let err = target
            .receive_checkpoint(arriving(&whole[..cut], true))
            .await
            .err()
            .expect("a dropped connection");
        assert!(matches!(err, ReceiveError::Interrupted(_)), "{err}");

        let through = resume_point(&target, &view).await;
        assert!(through.is_some(), "the events were staged");
        install(&mut target, &meta, &stream_bytes(&view, through).await).await;
        assert_eq!(
            rows_of(&target, "widgets").await,
            rows_of(&source, "widgets").await
        );
        assert_eq!(
            target.read_events().await.expect("read target"),
            source.read_events().await.expect("read source")
        );
    }
}
