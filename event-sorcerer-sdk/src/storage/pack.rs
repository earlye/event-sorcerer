//! Pack files: the surviving bytes of many bundles in one file, written by `compact()`
//! (`docs/adr/0031-compact-packs-survivors-across-bundles.md`).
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
    self, shred_bytes, Ranges, BUNDLE_LEN, ES_BUNDLE_LOCATOR, FILE, FILE_OFFSET, LOG_INDEX,
    SEGMENT_LEN, SEGMENT_START, SHRED_BYTE,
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
pub fn parse_pack_name(name: &str) -> bool {
    name.strip_suffix(SUFFIX).is_some_and(|stem| {
        Uuid::try_parse(stem).is_ok_and(|uuid| uuid.hyphenated().to_string() == stem)
    })
}

/// Why `compact` would not take one of the files it was given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactRefusal {
    /// The store has no such file in use. The text says more.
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
                CompactRefusal::Missing(why) => write!(f, "{file} is missing: {why}"),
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
            found
                .get_or_insert_with(|| Packed {
                    log_index,
                    file,
                    bundle_len,
                    segments: Vec::new(),
                })
                .segments
                .push(segment);
            Ok(())
        })?;
    Ok(found)
}

/// Each locator row's `(log_index, file)`.
fn locations(conn: &Conn) -> Result<Vec<(u64, String)>, LimboError> {
    let mut out = Vec::new();
    conn.select([LOG_INDEX, FILE])
        .from(ES_BUNDLE_LOCATOR)
        .query(|row| {
            out.push((row.get::<i64>(0)? as u64, row.get::<String>(1)?));
            Ok(())
        })?;
    Ok(out)
}

/// The log index of every packed bundle.
pub(crate) fn packed_log_indexes(conn: &Conn) -> Result<HashSet<u64>, LimboError> {
    Ok(locations(conn)?
        .into_iter()
        .map(|(log_index, _)| log_index)
        .collect())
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
    } else if parse_pack_name(file) {
        let indexes: Vec<u64> = locations(conn)?
            .into_iter()
            .filter(|(_, name)| name == file)
            .map(|(log_index, _)| log_index)
            .collect();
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
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err(missing("the file is not there".to_string()))
        }
        Err(e) => Err(fs_error(format!("looking for {file}"), e).into()),
    }
}

/// The database and new-file half of [`compact`], inside its transaction.
fn pack_into(conn: &Conn, files: &[&str], now_ms: i64) -> Result<CompactReport, CompactError> {
    let mut bundles = BTreeSet::new();
    for file in files {
        bundles.extend(bundles_in(conn, file)?);
    }

    let mut out = Vec::new();
    let mut located: BTreeMap<u64, (usize, Vec<Segment>)> = BTreeMap::new();
    for &log_index in &bundles {
        let row = event_store::read_bundle(conn, log_index)?
            .ok_or_else(|| LimboError::InternalError(format!("bundle {log_index} has no row")))?;
        let mut bytes = row.bytes;
        // Unstored parts whose time has passed are dead, although the TTL chunk that records
        // their purge may not have applied yet.
        if let Some(unstored) = row
            .unstored
            .filter(|unstored| unstored.delete_after < now_ms)
        {
            shred_bytes(&mut bytes, &unstored.ranges);
        }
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
/// Survivors are the bytes that no purge has shredded and that are not unstored parts past their
/// deadline at `now_ms`, this member's wall clock. Nothing replicated changes.
///
/// The db is held for the whole step, as a sweep holds it, so that no `apply()`, purge,
/// checkpoint or sweep runs between the reads and the commit. The pack is durable under its final
/// name before the commit, and `files` are removed after it. A crash at any point leaves files
/// that the locator rows do not need, which the sweep removes.
pub async fn compact(
    db: &Handle,
    files: &[String],
    now_ms: i64,
) -> Result<CompactReport, CompactError> {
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
    let report = pack_into(&tx, &files, now_ms)?;
    tx.commit()?;
    for file in files {
        // A checkpoint that opened since the commit pins every bundle's file name, and the sweep
        // removes such a file after the release.
        if let Err(e) = db.bundles().unlink_name(file) {
            tracing::warn!(file, error = %e, "could not remove a compacted file");
        }
    }
    Ok(report)
}
