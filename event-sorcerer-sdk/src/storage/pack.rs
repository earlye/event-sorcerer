//! Pack files: the surviving bytes of many bundles in one file, written by `compact()`
//! (`docs/adr/0032-compact-packs-survivors-across-bundles.md`).
//!
//! A pack file, `<uuid>.pack`, holds nothing but segments of bundle bytes, one after another. The
//! member-local table `es_bundle_locator` says which bytes of which bundle each segment is. A
//! packed bundle is rebuilt on read: each segment at its offset in the original bundle, and
//! [`SHRED_BYTE`] everywhere else. `es_events` offsets therefore mean the same on every member,
//! whether or not it compacted.
//!
//! The dead bytes that a compaction leaves out are found in the resolved bytes themselves, as
//! long runs of [`SHRED_BYTE`]. Leaving such a run out loses nothing, even when it was real
//! content, because a read fills the gap with the same byte.
//!
//! A purge of a packed bundle records its ranges in `es_pending_scrub` as offsets into the pack,
//! and the sweep overwrites them there, so it needs no locator row to find them.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use eaux_sql_builder::{col, val};
use turso_core::LimboError;
use uuid::Uuid;

use crate::storage::archive;
use crate::storage::bundle_files::{self, fs_error};
use crate::storage::event_store::{
    self, Ranges, BUNDLE_LEN, ES_BUNDLE_LOCATOR, FILE, FILE_OFFSET, LOG_INDEX, SEGMENT_LEN,
    SEGMENT_START, SHRED_BYTE,
};
use crate::storage::turso_db::{Conn, Handle, SqlExt};

/// The suffix of a pack file's name.
const SUFFIX: &str = ".pack";

/// The shortest run of [`SHRED_BYTE`] that a compaction leaves out. A shorter run stays in the
/// pack, because a locator row for the segment after it would cost more than the run saves.
const MIN_GAP: usize = 64;

/// A new pack file name. No name is used twice, so a pin or a pending scrub that names a pack
/// can never reach a later one.
fn new_pack_name() -> String {
    format!("{}{SUFFIX}", Uuid::now_v7())
}

/// Is `name` a pack file name, `<hyphenated lowercase uuid>.pack`?
pub fn is_pack_name(name: &str) -> bool {
    name.strip_suffix(SUFFIX).is_some_and(|stem| {
        Uuid::try_parse(stem).is_ok_and(|uuid| uuid.hyphenated().to_string() == stem)
    })
}

/// Why `compact` would not take one of the files it was given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactRefusal {
    /// The db refers to no such file. The text says more. A file that the db does refer to and
    /// that is not there is [`CompactError::Storage`] instead.
    Missing(String),
    /// A checkpoint is streaming from it.
    Pinned,
    /// It is a bundle whose bytes are in the archive.
    Archived,
}

/// Why a `compact` changed nothing.
#[derive(Debug)]
pub enum CompactError {
    /// The list of files is empty.
    NoFiles,
    /// A name is neither `<log_index>.bundle` nor `<uuid>.pack`.
    InvalidName { file: String },
    /// One of the files cannot be compacted now.
    Refused {
        file: String,
        reason: CompactRefusal,
    },
    /// The db or the file system failed.
    Storage(anyhow::Error),
}

impl std::fmt::Display for CompactError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoFiles => f.write_str("no files were named"),
            Self::InvalidName { file } => write!(
                f,
                "{file:?} is not a bundle file name (<log_index>.bundle) or a pack file name \
                 (<uuid>.pack)"
            ),
            Self::Refused { file, reason } => match reason {
                CompactRefusal::Missing(why) => write!(f, "cannot compact {file}: {why}"),
                CompactRefusal::Pinned => {
                    write!(f, "{file} is pinned by a checkpoint that is streaming it")
                }
                CompactRefusal::Archived => write!(f, "{file} is archived"),
            },
            Self::Storage(e) => write!(f, "storage: {e:#}"),
        }
    }
}

impl std::error::Error for CompactError {}

impl From<LimboError> for CompactError {
    fn from(e: LimboError) -> Self {
        Self::Storage(e.into())
    }
}

/// What one [`compact`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactReport {
    /// The new pack file.
    pub pack: String,
    /// The log indexes of the bundles that it holds.
    pub bundles: Vec<u64>,
}

/// One segment of a packed bundle: `len` bytes from `start` of the bundle, at `offset` of the
/// pack.
#[derive(Clone, Copy, Debug)]
struct Segment {
    start: usize,
    len: usize,
    offset: usize,
}

/// Where a packed bundle's bytes are: its locator rows.
#[derive(Debug)]
pub(crate) struct Packed {
    log_index: u64,
    pub(crate) file: String,
    pub(crate) bundle_len: usize,
    segments: Vec<Segment>,
}

impl Packed {
    /// The part of `start..end` of the bundle that `segment` holds, as a range of the bundle.
    fn overlap(segment: &Segment, start: usize, end: usize) -> Option<(usize, usize)> {
        let from = start.max(segment.start);
        let to = end.min(segment.start + segment.len);
        (from < to).then_some((from, to))
    }

    /// Ranges of the bundle as ranges of the pack file. Bytes in a gap have none.
    pub(crate) fn map(&self, ranges: &[(usize, usize)]) -> Ranges {
        let mut out = Vec::new();
        for &(start, end) in ranges {
            for segment in &self.segments {
                if let Some((from, to)) = Self::overlap(segment, start, end) {
                    let base = segment.offset + from - segment.start;
                    out.push((base, base + to - from));
                }
            }
        }
        out
    }

    /// Bytes `start..end` of the bundle, with every pending scrub applied.
    pub(crate) fn read(
        &self,
        conn: &Conn,
        start: usize,
        end: usize,
    ) -> Result<Vec<u8>, LimboError> {
        let (log_index, file) = (self.log_index, self.file.as_str());
        if start > end || end > self.bundle_len {
            return Err(LimboError::ConversionError(format!(
                "range {start}..{end} is outside bundle {log_index}, of {} bytes",
                self.bundle_len
            )));
        }
        let mut out = vec![SHRED_BYTE; end - start];
        let pending = archive::pending_ranges(conn, log_index, file)?;
        for segment in &self.segments {
            let Some((from, to)) = Self::overlap(segment, start, end) else {
                continue;
            };
            let at = segment.offset + from - segment.start;
            let mut bytes = conn
                .bundles()
                .read_name_range(file, at as u64, (to - from) as u64)
                .map_err(|e| fs_error(format!("reading bundle {log_index} from {file}"), e))?;
            for &(scrub_from, scrub_to) in &pending {
                let scrub_from = scrub_from.max(at);
                let scrub_to = scrub_to.min(at + bytes.len());
                if scrub_from < scrub_to {
                    bytes[scrub_from - at..scrub_to - at].fill(SHRED_BYTE);
                }
            }
            out[from - start..to - start].copy_from_slice(&bytes);
        }
        Ok(out)
    }
}

/// The locator rows of the bundle at `log_index`, if it is packed.
pub(crate) fn packed(conn: &Conn, log_index: u64) -> Result<Option<Packed>, LimboError> {
    let mut found: Option<Packed> = None;
    conn.select([FILE, SEGMENT_START, SEGMENT_LEN, FILE_OFFSET, BUNDLE_LEN])
        .from(ES_BUNDLE_LOCATOR)
        .where_(col(LOG_INDEX).eq(val(log_index as i64)))
        .order_by([SEGMENT_START])
        .query(|row| {
            let file = row.get::<String>(0)?;
            let segment = Segment {
                start: row.get::<i64>(1)? as usize,
                len: row.get::<i64>(2)? as usize,
                offset: row.get::<i64>(3)? as usize,
            };
            let bundle_len = row.get::<i64>(4)? as usize;
            let packed = found.get_or_insert_with(|| Packed {
                log_index,
                file: file.clone(),
                bundle_len,
                segments: Vec::new(),
            });
            if packed.file != file || packed.bundle_len != bundle_len {
                return Err(LimboError::InternalError(format!(
                    "the locator rows of bundle {log_index} disagree on its file or length"
                )));
            }
            packed.segments.push(segment);
            Ok(())
        })?;
    Ok(found)
}

/// Each locator row's `(log_index, file)`.
pub(crate) fn locations(conn: &Conn) -> Result<Vec<(u64, String)>, LimboError> {
    let mut out = Vec::new();
    conn.select([LOG_INDEX, FILE])
        .from(ES_BUNDLE_LOCATOR)
        .query(|row| {
            out.push((row.get::<i64>(0)? as u64, row.get::<String>(1)?));
            Ok(())
        })?;
    Ok(out)
}

/// The log index of each locator row that names `file`: one for each segment in it.
fn bundles_of_pack(conn: &Conn, file: &str) -> Result<Vec<u64>, LimboError> {
    let mut out = Vec::new();
    conn.select([LOG_INDEX])
        .from(ES_BUNDLE_LOCATOR)
        .where_(col(FILE).eq(val(file)))
        .query(|row| {
            out.push(row.get::<i64>(0)? as u64);
            Ok(())
        })?;
    Ok(out)
}

/// The name of every pack file that a locator row refers to.
pub(crate) fn pack_names(conn: &Conn) -> Result<BTreeSet<String>, LimboError> {
    Ok(locations(conn)?.into_iter().map(|(_, file)| file).collect())
}

fn delete_rows(conn: &Conn, log_index: u64) -> Result<(), LimboError> {
    conn.delete()
        .from(ES_BUNDLE_LOCATOR)
        .where_(col(LOG_INDEX).eq(val(log_index as i64)))
        .execute()
}

/// Take the bundle at `log_index` out of its pack, if it is in one: record every one of its bytes
/// there for the sweep to overwrite, and remove its locator rows. In the caller's transaction,
/// with no file access, so it is safe inside `apply()`.
pub(crate) fn retire(conn: &Conn, log_index: u64) -> Result<(), LimboError> {
    let Some(packed) = packed(conn, log_index)? else {
        return Ok(());
    };
    let ranges = packed.map(&[(0, packed.bundle_len)]);
    archive::insert_pending(conn, log_index, &packed.file, &ranges)?;
    delete_rows(conn, log_index)
}

/// [`retire`] the bundle at `log_index` if its `es_bundles` row is gone.
pub(crate) fn forget_if_deleted(conn: &Conn, log_index: u64) -> Result<(), LimboError> {
    if event_store::bundle_exists(conn, log_index)? {
        return Ok(());
    }
    retire(conn, log_index)
}

/// Forget every locator row. A checkpoint install replaces every bundle with a hot file.
pub(crate) fn clear(conn: &Conn) -> Result<(), LimboError> {
    conn.delete().from(ES_BUNDLE_LOCATOR).execute()
}

/// The `(start, end)` of the parts of `bytes` that a compaction keeps: everything but the runs of
/// at least [`MIN_GAP`] [`SHRED_BYTE`]s.
fn survivors(bytes: &[u8]) -> Ranges {
    let mut out = Vec::new();
    let mut kept_from = 0;
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != SHRED_BYTE {
            at += 1;
            continue;
        }
        let run = bytes[at..]
            .iter()
            .take_while(|byte| **byte == SHRED_BYTE)
            .count();
        if run >= MIN_GAP {
            if kept_from < at {
                out.push((kept_from, at));
            }
            kept_from = at + run;
        }
        at += run;
    }
    if kept_from < bytes.len() {
        out.push((kept_from, bytes.len()));
    }
    out
}

fn refused(file: &str, reason: CompactRefusal) -> CompactError {
    CompactError::Refused {
        file: file.to_string(),
        reason,
    }
}

/// The log indexes of the bundles that `file` holds, once it has passed every check.
fn bundles_in(conn: &Conn, file: &str) -> Result<Vec<u64>, CompactError> {
    let missing = |why: String| refused(file, CompactRefusal::Missing(why));
    // Only the two canonical forms reach the file system, so no name can leave the directory.
    let bundle = bundle_files::parse_file_name(file)
        .filter(|log_index| bundle_files::file_name(*log_index) == file);
    let indexes = if let Some(log_index) = bundle {
        if !event_store::bundle_exists(conn, log_index)? {
            return Err(missing(format!("there is no bundle {log_index}")));
        }
        if archive::archived_file(conn, log_index)?.is_some() {
            return Err(refused(file, CompactRefusal::Archived));
        }
        if let Some(packed) = packed(conn, log_index)? {
            return Err(missing(format!(
                "bundle {log_index} is packed in {}; name that file",
                packed.file
            )));
        }
        vec![log_index]
    } else if is_pack_name(file) {
        let indexes = bundles_of_pack(conn, file)?;
        if indexes.is_empty() {
            return Err(missing("no bundle is stored in it".to_string()));
        }
        indexes
    } else {
        return Err(CompactError::InvalidName {
            file: file.to_string(),
        });
    };
    if conn.bundles().is_pinned_name(file) {
        return Err(refused(file, CompactRefusal::Pinned));
    }
    match conn.bundles().len_name(file) {
        Ok(_) => Ok(indexes),
        // The db refers to the file, so its absence is damage and not a mistake of the caller.
        Err(e) => Err(fs_error(format!("looking for {file}, which the db refers to"), e).into()),
    }
}

/// The database and new-file half of [`compact`], inside its transaction.
fn pack_into(conn: &Conn, files: &[&str]) -> Result<CompactReport, CompactError> {
    let mut bundles = BTreeSet::new();
    for file in files {
        bundles.extend(bundles_in(conn, file)?);
    }

    let mut out = Vec::new();
    let mut located: BTreeMap<u64, (usize, Vec<Segment>)> = BTreeMap::new();
    for &log_index in &bundles {
        let bytes = event_store::resolve_bundle_bytes(conn, log_index)?
            .ok_or_else(|| LimboError::InternalError(format!("bundle {log_index} has no row")))?;
        let mut segments = Vec::new();
        for (start, end) in survivors(&bytes) {
            segments.push(Segment {
                start,
                len: end - start,
                offset: out.len(),
            });
            out.extend_from_slice(&bytes[start..end]);
        }
        // A bundle with no survivor still needs a row, which records where it is and how long.
        if segments.is_empty() {
            segments.push(Segment {
                start: 0,
                len: 0,
                offset: out.len(),
            });
        }
        located.insert(log_index, (bytes.len(), segments));
    }

    let pack = new_pack_name();
    conn.bundles()
        .write_name(&pack, &out)
        .map_err(|e| fs_error(format!("writing {pack}"), e))?;

    for (log_index, (bundle_len, segments)) in located {
        delete_rows(conn, log_index)?;
        for segment in segments {
            conn.insert_into(ES_BUNDLE_LOCATOR)
                .columns([
                    LOG_INDEX,
                    SEGMENT_START,
                    SEGMENT_LEN,
                    FILE,
                    FILE_OFFSET,
                    BUNDLE_LEN,
                ])
                .values([
                    val(log_index as i64),
                    val(segment.start as i64),
                    val(segment.len as i64),
                    val(pack.as_str()),
                    val(segment.offset as i64),
                    val(bundle_len as i64),
                ])
                .execute()?;
        }
    }
    Ok(CompactReport {
        pack,
        bundles: bundles.into_iter().collect(),
    })
}

/// Write the surviving bytes of the bundles in `files`, which are bundle files and pack files,
/// into one new pack file, point the locator rows at it, and remove `files`. A name given twice
/// counts once. Either every file is compacted or, on an error, nothing changes.
///
/// Survivors are the bytes that are not in a run of at least [`MIN_GAP`] [`SHRED_BYTE`]s. Such a
/// run is what an applied purge leaves, but one that was real content is left out too, and reads
/// back the same. No clock is read: an event or an unstored part whose deadline has passed stays
/// until the TTL chunk that purges it has applied. Nothing replicated changes.
///
/// The db is held from the first read to the commit, as a sweep holds it, so that no `apply()`,
/// purge, checkpoint or sweep changes a bundle in between. The pack is durable under its final
/// name before the commit. `files` are removed afterwards, with the db held again. A crash at any
/// point leaves only files that no row needs, which the sweep removes.
pub async fn compact(db: &Handle, files: &[String]) -> Result<CompactReport, CompactError> {
    if files.is_empty() {
        return Err(CompactError::NoFiles);
    }
    let mut seen = HashSet::new();
    let files: Vec<&str> = files
        .iter()
        .map(String::as_str)
        .filter(|file| seen.insert(*file))
        .collect();
    let tx = db.begin().await?;
    let report = pack_into(&tx, &files)?;
    tx.commit()?;
    remove_compacted(db, &files).await;
    Ok(report)
}

/// Remove those of `files`, the inputs of a committed compaction, that the rows as they are now
/// do not need. The db is held, so that no checkpoint install or `apply()` can write a file of
/// the same name between the decision and the unlink: either may have run since the commit, and
/// given a bundle a hot file again. A failure is logged and leaves the file for the sweep.
async fn remove_compacted(db: &Handle, files: &[&str]) {
    let conn = match db.read().await {
        Ok(conn) => conn,
        Err(e) => {
            tracing::warn!(error = %e, "could not remove compacted files");
            return;
        }
    };
    for file in files {
        let needed = match bundle_files::parse_file_name(file) {
            Some(log_index) => needs_hot_file(&conn, log_index),
            None => bundles_of_pack(&conn, file).map(|bundles| !bundles.is_empty()),
        };
        // A pinned file is not removed either; the sweep removes it after the release.
        let removed = needed
            .map_err(anyhow::Error::from)
            .and_then(|needed| match needed {
                true => Ok(false),
                false => Ok(conn.bundles().unlink_name(file)?),
            });
        if let Err(e) = removed {
            tracing::warn!(file, error = %e, "could not remove a compacted file");
        }
    }
}

/// Is the bundle at `log_index` one whose bytes are in its hot file?
fn needs_hot_file(conn: &Conn, log_index: u64) -> Result<bool, LimboError> {
    Ok(event_store::bundle_exists(conn, log_index)?
        && archive::archived_file(conn, log_index)?.is_none()
        && packed(conn, log_index)?.is_none())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::bundle::PartSpan;
    use crate::storage::archive::ArchiveSettings;
    use crate::storage::event_store::{
        chunk, insert, insert_bundle, shred, BundleRow, EventRow, Unstored, BUNDLES_TABLE,
        PENDING_SCRUB_TABLE,
    };
    use crate::storage::turso_db::{self, scratch_storage, Storage};

    const NOW: i64 = 10_000_000;
    /// Long enough that a compaction leaves a shredded one out.
    const BODY: usize = 200;

    fn open_with(storage: &Storage) -> Handle {
        let (db, _) = turso_db::open(
            storage,
            event_store::TABLES,
            &event_store::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        db.handle("test")
    }

    fn open() -> Handle {
        open_with(&scratch_storage())
    }

    fn body(letter: u8) -> Vec<u8> {
        vec![letter; BODY]
    }

    /// The bundle at `log_index`: an envelope byte, then one event for each of `letters`, then
    /// an envelope byte.
    async fn put(db: &Handle, log_index: u64, letters: &[u8]) -> Vec<u8> {
        let tx = db.begin().await.expect("begin");
        let mut bytes = b"<".to_vec();
        for (part, letter) in letters.iter().enumerate() {
            let start = bytes.len();
            bytes.extend_from_slice(&body(*letter));
            let event = EventRow {
                id: (*letter as char).to_string(),
                log_index,
                part: part as u32,
                topic: "t".to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                span: PartSpan::new(start, start, bytes.len()).expect("span"),
                ingested_at: 0,
                delete_after: None,
                deleted_by: None,
            };
            insert(&tx, event).expect("insert");
        }
        bytes.push(b'>');
        let row = BundleRow {
            log_index,
            bytes: bytes.clone(),
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, row).expect("insert bundle");
        tx.commit().expect("commit");
        bytes
    }

    /// Purges the `nth` event of the bundle at `log_index`, as `put` laid it out.
    async fn purge(db: &Handle, log_index: u64, nth: usize) {
        let tx = db.begin().await.expect("begin");
        let start = 1 + nth * BODY;
        shred(&tx, log_index, &[(start, start + BODY)]).expect("shred");
        tx.commit().expect("commit");
    }

    fn purged(mut bytes: Vec<u8>, nth: usize) -> Vec<u8> {
        let start = 1 + nth * BODY;
        bytes[start..start + BODY].fill(SHRED_BYTE);
        bytes
    }

    async fn resolve(db: &Handle, log_index: u64) -> Vec<u8> {
        let conn = db.read().await.expect("read");
        event_store::resolve_bundle_bytes(&conn, log_index)
            .expect("resolve")
            .expect("a row")
    }

    async fn event_body(db: &Handle, id: &str) -> Vec<u8> {
        let conn = db.read().await.expect("read");
        event_store::read_by_id(&conn, id)
            .expect("read")
            .expect("stored")
            .body
    }

    async fn sweep(db: &Handle) {
        let tx = db.begin().await.expect("begin");
        archive::sweep_pending(&tx).expect("sweep");
        archive::collect_orphans(&tx, Some(100)).expect("collect");
        tx.commit().expect("commit");
    }

    async fn compact_now(db: &Handle, files: &[&str]) -> Result<CompactReport, CompactError> {
        let files: Vec<String> = files.iter().map(|file| file.to_string()).collect();
        compact(db, &files).await
    }

    fn names(db: &Handle) -> Vec<String> {
        let mut names = db.bundles().names().expect("names");
        names.sort();
        names
    }

    fn whole_file(db: &Handle, name: &str) -> Vec<u8> {
        let len = db.bundles().len_name(name).expect("len");
        db.bundles().read_name_range(name, 0, len).expect("read")
    }

    #[test]
    fn only_long_runs_of_the_shred_byte_are_left_out() {
        let mut bytes = b"ab".to_vec();
        bytes.extend_from_slice(&[SHRED_BYTE; MIN_GAP - 1]);
        bytes.push(b'c');
        let kept = bytes.len();
        bytes.extend_from_slice(&[SHRED_BYTE; MIN_GAP]);
        bytes.push(b'd');

        assert_eq!(
            survivors(&bytes),
            [(0, kept), (bytes.len() - 1, bytes.len())]
        );
        assert!(survivors(&[SHRED_BYTE; MIN_GAP]).is_empty());
    }

    #[test]
    fn only_the_canonical_form_is_a_pack_name() {
        assert!(is_pack_name(&new_pack_name()));
        for name in [
            "x.pack",
            "../0193e8a0-0000-7000-8000-000000000000.pack",
            "0193E8A0-0000-7000-8000-000000000000.pack",
            "0193e8a0000070008000000000000000.pack",
            "0193e8a0-0000-7000-8000-000000000000.pack.tmp",
        ] {
            assert!(!is_pack_name(name), "{name}");
        }
    }

    #[tokio::test]
    async fn bundle_files_become_one_pack_and_read_as_before() {
        let db = open();
        let one = put(&db, 1, b"ab").await;
        let two = put(&db, 2, b"c").await;

        let report = compact_now(&db, &["2.bundle", "1.bundle", "2.bundle"])
            .await
            .expect("compact");

        assert_eq!(report.bundles, [1, 2]);
        assert_eq!(names(&db), std::slice::from_ref(&report.pack));
        assert_eq!(resolve(&db, 1).await, one);
        assert_eq!(resolve(&db, 2).await, two);
        assert_eq!(event_body(&db, "b").await, body(b'b'));
        sweep(&db).await;
        assert_eq!(names(&db), [report.pack]);
    }

    /// A purge of packed bytes hides them at once and reaches the pack at the next sweep, and
    /// compacting the pack then frees their space.
    #[tokio::test]
    async fn a_purge_after_compaction_reaches_the_pack_and_compacting_again_reclaims_it() {
        let db = open();
        let one = put(&db, 1, b"ab").await;
        let two = put(&db, 2, b"c").await;
        let first = compact_now(&db, &["1.bundle", "2.bundle"])
            .await
            .expect("compact")
            .pack;
        let full = whole_file(&db, &first).len();

        purge(&db, 1, 0).await;

        assert_eq!(resolve(&db, 1).await, purged(one.clone(), 0));
        assert_eq!(resolve(&db, 2).await, two);
        assert!(whole_file(&db, &first).contains(&b'a'));
        sweep(&db).await;
        assert!(!whole_file(&db, &first).contains(&b'a'));

        let second = compact_now(&db, &[&first]).await.expect("compact").pack;

        assert_eq!(names(&db), std::slice::from_ref(&second));
        assert_eq!(whole_file(&db, &second).len(), full - BODY);
        assert_eq!(resolve(&db, 1).await, purged(one, 0));
        assert_eq!(resolve(&db, 2).await, two);
        assert_eq!(event_body(&db, "b").await, body(b'b'));
    }

    #[tokio::test]
    async fn deleting_a_packed_bundle_overwrites_its_bytes_and_then_drops_the_pack() {
        let db = open();
        put(&db, 1, b"a").await;
        let two = put(&db, 2, b"c").await;
        let pack = compact_now(&db, &["1.bundle", "2.bundle"])
            .await
            .expect("compact")
            .pack;
        let delete = |log_index: u64| {
            let db = &db;
            async move {
                let tx = db.begin().await.expect("begin");
                tx.delete()
                    .from(event_store::ES_BUNDLES)
                    .where_(col(LOG_INDEX).eq(val(log_index as i64)))
                    .execute()
                    .expect("delete the row");
                forget_if_deleted(&tx, log_index).expect("forget");
                tx.commit().expect("commit");
            }
        };

        delete(1).await;
        sweep(&db).await;

        assert!(!whole_file(&db, &pack).contains(&b'a'));
        assert_eq!(resolve(&db, 2).await, two);

        delete(2).await;
        sweep(&db).await;

        assert!(names(&db).is_empty());
    }

    #[tokio::test]
    async fn one_bad_file_leaves_everything_as_it_was() {
        let db = open();
        let one = put(&db, 1, b"a").await;
        put(&db, 2, b"b").await;
        put(&db, 3, b"c").await;
        let tx = db.begin().await.expect("begin");
        archive::mark_archived_for_test(&tx, 2, "archive-2-2.bundles").expect("mark");
        tx.commit().expect("commit");
        let pin = db.bundles().pin([3]);
        let before = names(&db);
        let unknown = new_pack_name();

        for (file, expected) in [
            ("9.bundle", "there is no bundle 9"),
            (unknown.as_str(), "no bundle is stored in it"),
            ("2.bundle", "archived"),
            ("3.bundle", "pinned"),
            ("../1.bundle", "not a bundle file name"),
            ("01.bundle", "not a bundle file name"),
        ] {
            let error = compact_now(&db, &["1.bundle", file])
                .await
                .expect_err(file)
                .to_string();
            assert!(error.contains(expected), "{file}: {error}");
            assert!(error.contains(file), "{file}: {error}");
            assert_eq!(names(&db), before, "{file}");
            let conn = db.read().await.expect("read");
            assert!(packed(&conn, 1).expect("locator").is_none(), "{file}");
        }
        assert!(matches!(
            compact_now(&db, &[]).await,
            Err(CompactError::NoFiles)
        ));
        assert_eq!(resolve(&db, 1).await, one);
        drop(pin);
    }

    /// A checkpoint install that runs between the commit and the removal gives a bundle a hot
    /// file of the name that was compacted, and the removal must keep it.
    #[tokio::test]
    async fn removing_compacted_files_keeps_a_file_written_since_the_commit() {
        let db = open();
        put(&db, 1, b"a").await;
        put(&db, 2, b"b").await;
        compact_now(&db, &["1.bundle", "2.bundle"])
            .await
            .expect("compact");
        let tx = db.begin().await.expect("begin");
        let row = BundleRow {
            log_index: 1,
            bytes: b"installed".to_vec(),
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, row).expect("insert bundle");
        tx.commit().expect("commit");
        db.bundles().write(2, b"left behind").expect("write");

        remove_compacted(&db, &["1.bundle", "2.bundle"]).await;

        assert_eq!(resolve(&db, 1).await, b"installed");
        assert!(!names(&db).contains(&"2.bundle".to_string()));
    }

    #[tokio::test]
    async fn a_file_that_the_db_refers_to_and_is_gone_is_a_storage_error() {
        let db = open();
        put(&db, 1, b"a").await;
        put(&db, 2, b"b").await;
        let pack = compact_now(&db, &["2.bundle"]).await.expect("compact").pack;
        for file in ["1.bundle", pack.as_str()] {
            db.bundles().unlink_name(file).expect("unlink");
            let error = compact_now(&db, &[file]).await.expect_err(file);
            assert!(matches!(error, CompactError::Storage(_)), "{file}: {error}");
        }
    }

    /// Purges of a bundle whose segments start past zero, both in the bundle and in the pack.
    #[tokio::test]
    async fn a_purge_of_a_later_segment_reaches_the_right_bytes_of_the_pack() {
        let db = open();
        let one = put(&db, 1, b"a").await;
        let two = put(&db, 2, b"bcde").await;
        purge(&db, 2, 1).await;
        let pack = compact_now(&db, &["1.bundle", "2.bundle"])
            .await
            .expect("compact")
            .pack;
        {
            let conn = db.read().await.expect("read");
            let segments = packed(&conn, 2).expect("locator").expect("packed").segments;
            assert_eq!(segments.len(), 2);
            assert!(segments[1].start > 0 && segments[1].offset > 0);
        }
        let before = whole_file(&db, &pack);

        purge(&db, 2, 2).await;

        let expected = purged(purged(two, 1), 2);
        assert_eq!(resolve(&db, 2).await, expected);
        assert_eq!(event_body(&db, "e").await, body(b'e'));
        sweep(&db).await;
        let scrubbed: Vec<u8> = before
            .iter()
            .map(|&byte| if byte == b'd' { SHRED_BYTE } else { byte })
            .collect();
        assert_eq!(whole_file(&db, &pack), scrubbed);
        assert_eq!(resolve(&db, 1).await, one);
        assert_eq!(resolve(&db, 2).await, expected);
    }

    #[tokio::test]
    async fn a_pinned_pack_is_not_overwritten_until_it_is_released() {
        let db = open();
        let one = put(&db, 1, b"a").await;
        let pack = compact_now(&db, &["1.bundle"]).await.expect("compact").pack;
        let before = whole_file(&db, &pack);
        let pin = db.bundles().pin_names([pack.clone()]);

        purge(&db, 1, 0).await;
        sweep(&db).await;

        assert_eq!(whole_file(&db, &pack), before);
        {
            let conn = db.read().await.expect("read");
            let pending = archive::read_pending_scrub(&conn, None, None).expect("report");
            assert!(pending
                .rows
                .iter()
                .all(|row| row.pinned && row.file == pack));
        }
        assert_eq!(resolve(&db, 1).await, purged(one, 0));
        drop(pin);
        sweep(&db).await;
        assert!(!whole_file(&db, &pack).contains(&b'a'));
    }

    #[tokio::test]
    async fn a_fully_shredded_bundle_is_packed_as_nothing_and_keeps_its_length() {
        let db = open();
        let tx = db.begin().await.expect("begin");
        let row = BundleRow {
            log_index: 1,
            bytes: body(SHRED_BYTE),
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, row).expect("insert bundle");
        tx.commit().expect("commit");

        let first = compact_now(&db, &["1.bundle"]).await.expect("compact").pack;
        let second = compact_now(&db, &[&first]).await.expect("compact").pack;

        assert!(whole_file(&db, &second).is_empty());
        assert_eq!(resolve(&db, 1).await, body(SHRED_BYTE));
    }

    #[tokio::test]
    async fn a_pack_and_a_bundle_file_compact_together_and_a_packed_bundle_is_not_named() {
        let db = open();
        let one = put(&db, 1, b"a").await;
        let two = put(&db, 2, b"b").await;
        let first = compact_now(&db, &["1.bundle"]).await.expect("compact").pack;

        let error = compact_now(&db, &["1.bundle"]).await.expect_err("packed");
        assert!(error.to_string().contains("is packed in"), "{error}");

        let report = compact_now(&db, &[&first, "2.bundle"])
            .await
            .expect("compact");

        assert_eq!(report.bundles, [1, 2]);
        assert_eq!(names(&db), std::slice::from_ref(&report.pack));
        assert_eq!(resolve(&db, 1).await, one);
        assert_eq!(resolve(&db, 2).await, two);
    }

    /// A deadline that has passed drops nothing by itself: only the applied TTL chunk does.
    #[tokio::test]
    async fn expired_bytes_are_kept_until_the_ttl_chunk_has_applied() {
        let db = open();
        // A live event, an event past its deadline, and an unstored part past its deadline.
        let bytes = [body(b'a'), body(b'b'), body(b'u')].concat();
        let tx = db.begin().await.expect("begin");
        for (part, id, delete_after) in [(0, "a", None), (1, "b", Some(5))] {
            let start = part as usize * BODY;
            let event = EventRow {
                id: id.to_string(),
                log_index: 1,
                part,
                topic: "t".to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                span: PartSpan::new(start, start, start + BODY).expect("span"),
                ingested_at: 0,
                delete_after,
                deleted_by: None,
            };
            insert(&tx, event).expect("insert");
        }
        let row = BundleRow {
            log_index: 1,
            bytes: bytes.clone(),
            unstored: Some(Unstored {
                delete_after: 5,
                ranges: vec![(2 * BODY, 3 * BODY)],
            }),
        };
        insert_bundle(&tx, BUNDLES_TABLE, row).expect("insert bundle");
        tx.commit().expect("commit");

        let first = compact_now(&db, &["1.bundle"]).await.expect("compact").pack;

        assert_eq!(whole_file(&db, &first), bytes);
        assert_eq!(resolve(&db, 1).await, bytes);

        let tx = db.begin().await.expect("begin");
        chunk(&tx, 10, 10, 99, |_| Ok(Some(Duration::from_secs(3600)))).expect("chunk");
        tx.commit().expect("commit");
        let second = compact_now(&db, &[&first]).await.expect("compact").pack;

        assert_eq!(whole_file(&db, &second), body(b'a'));
        let mut expected = bytes;
        expected[BODY..].fill(SHRED_BYTE);
        assert_eq!(resolve(&db, 1).await, expected);
    }

    #[tokio::test]
    async fn the_sweep_removes_leftover_packs_and_keeps_those_in_use() {
        let db = open();
        put(&db, 1, b"a").await;
        put(&db, 2, b"b").await;
        let pack = compact_now(&db, &["1.bundle"]).await.expect("compact").pack;
        db.bundles()
            .write_name(&new_pack_name(), b"never committed")
            .expect("write");
        db.bundles()
            .write_name(&format!("{}.tmp", new_pack_name()), b"half")
            .expect("write");
        // The hot file that a crash between the commit and the unlink would leave.
        db.bundles().write(1, b"left behind").expect("write");

        sweep(&db).await;

        let mut expected = vec!["2.bundle".to_string(), pack];
        expected.sort();
        assert_eq!(names(&db), expected);
    }

    /// A replayed entry writes a hot file again, and that file is then the bundle's only copy.
    #[tokio::test]
    async fn writing_a_packed_bundle_again_takes_it_out_of_its_pack() {
        let db = open();
        put(&db, 1, b"a").await;
        compact_now(&db, &["1.bundle"]).await.expect("compact");

        let tx = db.begin().await.expect("begin");
        let row = BundleRow {
            log_index: 1,
            bytes: b"again".to_vec(),
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, row).expect("insert bundle");
        tx.commit().expect("commit");
        sweep(&db).await;

        assert_eq!(names(&db), ["1.bundle"]);
        assert_eq!(resolve(&db, 1).await, b"again");
        let conn = db.read().await.expect("read");
        assert_eq!(
            event_store::count(&conn, PENDING_SCRUB_TABLE).expect("count"),
            0
        );
    }

    #[tokio::test]
    async fn archiving_a_packed_bundle_moves_it_and_drops_its_locator_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let settings =
            ArchiveSettings::new(dir.path()).archive_after(Some(Duration::from_secs(60)));
        let db = open_with(&scratch_storage().with_archive(settings));
        let one = put(&db, 1, b"ab").await;
        purge(&db, 1, 0).await;
        compact_now(&db, &["1.bundle"]).await.expect("compact");

        let report = archive::run(&db, NOW, 10).await.expect("archive");
        sweep(&db).await;

        assert_eq!(report.archived, [1]);
        assert_eq!(resolve(&db, 1).await, purged(one, 0));
        assert!(names(&db).is_empty());
        let conn = db.read().await.expect("read");
        assert!(packed(&conn, 1).expect("locator").is_none());
    }
}
