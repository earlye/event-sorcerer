//! The archive: the cold tier of bundle storage, a member-local copy of bundle bodies that have
//! left their hot files or pack files (`docs/adr/0027-archived-bundle-bodies-are-member-local.md`,
//! `docs/adr/0029-hot-bundle-bytes-live-in-files.md`).
//!
//! An archive step packs the whole body of an eligible bundle out of its hot file or pack file
//! and into an append-only file. It then unlinks a hot file, and records a pack file's copy to be
//! overwritten. It moves bytes and never rows: `es_events` is
//! untouched, and nothing
//! replicated records which file holds a body. Which bundles are archived, when, and where the
//! files live differ from member to member. `apply()` therefore never
//! reads an archived body, and nothing in this module is apply-visible state.
//!
//! # File format
//!
//! One file per run, named `archive-<first_log_index>-<last_log_index>.bundles`, with
//! a `-<n>` suffix before the extension when that name is taken. All integers are little-endian
//! `u64`.
//!
//! ```text
//! record*                 log_index, length, then `length` bytes: the bundle's stored bytes
//! footer entry*           log_index, offset of that log index's record, in log index order
//! count                   the number of records
//! magic                   the eight bytes "ESARCH01"
//! ```
//!
//! `length` is the byte length of the whole stored bundle, which spans every part. The footer is how a reader finds a record
//! without scanning the file.
//!
//! # Purges of archived bodies
//!
//! Event rows of an archived bundle can still be purged: a chain purge deletes a never-TTL
//! event, and a TTL recalculation can give one a deadline. The purge's transaction cannot touch
//! a file, so it writes the ranges to `es_pending_scrub`, a member-local table that holds the
//! purges of hot files and pack files too. A read of the bytes applies those ranges before it returns them, so a
//! purged range is unreadable through the store from the moment the purge commits.
//! [`sweep_shreds`] then overwrites the
//! ranges in the file with [`SHRED_BYTE`] in place, syncs it, and removes the rows. The file
//! holds the old bytes until that sweep runs. This is the same guarantee as a
//! [`SHRED_BYTE`] overwrite in the db, which leaves old bytes in the WAL. The difference is that
//! the old bytes stay in the file for as long as the interval between sweeps. [`run`] sweeps before it archives.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use eaux_sql_builder::turso;
use eaux_sql_builder::{col, int_literal, not, not_exists, val, Detached, Ident};
use serde::{Serialize, Serializer};
use turso_core::LimboError;

use crate::bundle::duration;
use crate::storage::bundle_files::{self, fs_error};
use crate::storage::bundle_fs::TEMP_SUFFIX;
use crate::storage::event_store::{
    self, shred_bytes, Ranges, BUNDLE, DELETED_BY, DELETE_AFTER, ES_ARCHIVE_INDEX, ES_BUNDLES,
    ES_EVENTS, ES_EVICT_PURGES, ES_LINK_EDGES, ES_PENDING_SCRUB, EVENT, EVENT_KIND, FILE, ID,
    INGESTED_AT, LINK, LOG_INDEX, PURGE, RANGE_END, RANGE_START, REQUEST_ID, SOURCE_ID, TARGET_ID,
    UNSTORED_DELETE_AFTER,
};
use crate::storage::pack;
use crate::storage::turso_db::{Conn, Handle, SqlExt};

/// The last eight bytes of an archive file.
const MAGIC: &[u8; 8] = b"ESARCH01";

/// The bytes of a record that come before the bundle's: `log_index` and `length`.
const RECORD_HEADER: u64 = 16;

/// How many bundles one run archives, at most.
pub const DEFAULT_MAX_BUNDLES: u64 = 64;

/// How many rows one page of pending scrubs holds when the caller gives no length.
pub const DEFAULT_PENDING_SCRUB_LENGTH: u64 = 50;

/// The engine's own row number, which breaks ties in the ordering of `es_pending_scrub` rows: the
/// table has no primary key and can hold the same range twice.
const ROWID: Ident = Ident::from_static("rowid");

/// What a member's `es_pending_scrub` holds: totals over the whole table, and one page of rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PendingScrub {
    /// How many rows the table holds.
    pub total_rows: u64,
    /// The sum of `end - start` over every row. Overlapping rows each add their own length.
    pub bytes_owed: u64,
    /// The page, oldest log index first.
    pub rows: Vec<PendingScrubRow>,
    /// Pass this as `after` to read the next page. `None` when no row follows this page, and when
    /// the page is empty.
    pub next: Option<PendingScrubCursor>,
}

/// One range that a purge has recorded and the sweep has not yet overwritten.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PendingScrubRow {
    pub log_index: u64,
    /// The hot file, pack file or archive file whose bytes are to be overwritten.
    pub file: String,
    /// The first byte of the range, counted from the start of the bundle's stored bytes, or, in a
    /// pack file, from the start of the file.
    pub start: u64,
    /// The byte after the last byte of the range.
    pub end: u64,
    /// A pin on the hot file or pack file is making the sweep skip this row. `false` does not mean
    /// that the next sweep will remove the row; the sweep also keeps a row when it cannot
    /// overwrite the file.
    pub pinned: bool,
}

/// The position of a row in the order that `EventSorcererNode::pending_scrub` pages through. It
/// stays usable after the sweep has deleted the row. Its text form is `<log_index>:<rowid>`, which
/// callers should treat as opaque.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingScrubCursor {
    log_index: i64,
    rowid: i64,
}

impl fmt::Display for PendingScrubCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.log_index, self.rowid)
    }
}

/// A string that is not the text form of a [`PendingScrubCursor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BadPendingScrubCursor(String);

impl fmt::Display for BadPendingScrubCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not a pending-scrub cursor: {:?}", self.0)
    }
}

impl std::error::Error for BadPendingScrubCursor {}

impl FromStr for PendingScrubCursor {
    type Err = BadPendingScrubCursor;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.split_once(':')
            .and_then(|(log_index, rowid)| {
                Some(Self {
                    log_index: log_index.parse().ok()?,
                    rowid: rowid.parse().ok()?,
                })
            })
            .ok_or_else(|| BadPendingScrubCursor(s.to_string()))
    }
}

impl Serialize for PendingScrubCursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// A member's archive: where its files live and when it archives.
///
/// A member-local storage setting, not group configuration. Different members of one group may
/// have different values, or no archive at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveSettings {
    /// The directory that holds the archive files. It must exist; the SDK makes no directories.
    pub dir: PathBuf,
    /// How long after the leader stamped a bundle's events (`es-ingested-at`) it may be archived,
    /// once it is eligible, measured on this member's clock. `None` means
    /// the member archives nothing, and is the default. A member with `None` can still read
    /// bodies that an earlier run archived.
    pub archive_after: Option<Duration>,
}

impl ArchiveSettings {
    /// An archive in `dir` that is off: it reads archived bodies and archives none.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            archive_after: None,
        }
    }

    /// This archive with `archive_after` set.
    pub fn archive_after(mut self, archive_after: Option<Duration>) -> Self {
        self.archive_after = archive_after;
        self
    }

    /// This archive with `archive_after` parsed from an ISO 8601 duration such as `P30D`, or the
    /// text `null` for off (`docs/adr/0026-durations-are-iso-8601-and-never-is-null.md`).
    pub fn archive_after_text(self, text: &str) -> Result<Self, duration::DurationError> {
        Ok(self.archive_after(duration::parse_nullable(text)?))
    }
}

/// What one [`run`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ArchiveReport {
    /// The log indexes whose bodies moved to `file`.
    pub archived: Vec<u64>,
    /// The file that holds them, when any moved.
    pub file: Option<String>,
    /// Pending purges of archived bodies that the sweep at the start of the run wrote to files.
    pub swept: u64,
}

/// What one sweep of the bundle files did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Pending purges (`es_pending_scrub` ranges) that the sweep overwrote in files.
    pub scrubbed: u64,
    /// Bundle files that nothing needed and the sweep removed ([`collect_orphans`]).
    pub removed: u64,
}

fn archive_error(what: impl std::fmt::Display, e: io::Error) -> LimboError {
    LimboError::InternalError(format!("archive: {what}: {e}"))
}

/// The name of an archive file for a run over `first..=last`. `attempt` 0 is the plain name;
/// later attempts add a suffix, for when the plain name is already taken.
fn file_name(first: u64, last: u64, attempt: u32) -> String {
    match attempt {
        0 => format!("archive-{first}-{last}.bundles"),
        n => format!("archive-{first}-{last}-{n}.bundles"),
    }
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

/// Write `records`, `(log_index, bytes)` in ascending log index order, as one archive file in
/// `dir`, and return its name. The file is written under a temporary name, synced, linked into
/// place, and the directory is synced, so a file with its final name is complete. A name that
/// is already taken is never replaced: the file gets the next free name instead.
fn write_file(dir: &Path, records: &[(u64, &[u8])]) -> io::Result<String> {
    let (Some(first), Some(last)) = (records.first(), records.last()) else {
        return Err(io::Error::other(
            "an archive file needs at least one record",
        ));
    };
    let mut out = Vec::new();
    let mut footer = Vec::new();
    for (log_index, bytes) in records {
        footer.push((*log_index, out.len() as u64));
        out.extend_from_slice(&log_index.to_le_bytes());
        out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    for (log_index, offset) in &footer {
        out.extend_from_slice(&log_index.to_le_bytes());
        out.extend_from_slice(&offset.to_le_bytes());
    }
    out.extend_from_slice(&(footer.len() as u64).to_le_bytes());
    out.extend_from_slice(MAGIC);

    let tmp = dir.join(format!("{}.tmp", file_name(first.0, last.0, 0)));
    let mut file = File::create(&tmp)?;
    file.write_all(&out)?;
    file.sync_all()?;
    drop(file);
    let mut attempt = 0;
    let name = loop {
        let name = file_name(first.0, last.0, attempt);
        match std::fs::hard_link(&tmp, dir.join(&name)) {
            Ok(()) => break name,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => attempt += 1,
            Err(e) => {
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
        }
    };
    std::fs::remove_file(&tmp)?;
    File::open(dir)?.sync_all()?;
    Ok(name)
}

/// The footer of an open archive file: `(log_index, offset)` per record.
fn read_footer(file: &mut File) -> io::Result<Vec<(u64, u64)>> {
    let bad = |why: &str| io::Error::new(io::ErrorKind::InvalidData, why.to_string());
    let len = file.metadata()?.len();
    if len < 16 {
        return Err(bad("shorter than a trailer"));
    }
    let mut trailer = [0u8; 16];
    file.seek(SeekFrom::Start(len - 16))?;
    file.read_exact(&mut trailer)?;
    if &trailer[8..] != MAGIC {
        return Err(bad("no archive magic at the end"));
    }
    let count = u64_at(&trailer, 0);
    let footer_len = count
        .checked_mul(16)
        .filter(|footer_len| footer_len + 16 <= len)
        .ok_or_else(|| bad("footer larger than the file"))?;
    let mut footer = vec![0u8; footer_len as usize];
    file.seek(SeekFrom::Start(len - 16 - footer_len))?;
    file.read_exact(&mut footer)?;
    Ok((0..count as usize)
        .map(|i| (u64_at(&footer, i * 16), u64_at(&footer, i * 16 + 8)))
        .collect())
}

/// Where the record for `log_index` starts in `file`, and how long its bytes are.
fn locate(file: &mut File, log_index: u64) -> io::Result<Option<(u64, u64)>> {
    let Some((_, offset)) = read_footer(file)?
        .into_iter()
        .find(|(candidate, _)| *candidate == log_index)
    else {
        return Ok(None);
    };
    let mut header = [0u8; RECORD_HEADER as usize];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut header)?;
    if u64_at(&header, 0) != log_index {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("the footer places log index {log_index} at an offset that holds another"),
        ));
    }
    let length = u64_at(&header, 8);
    let file_len = file.metadata()?.len();
    if RECORD_HEADER
        .checked_add(length)
        .and_then(|record| offset.checked_add(record))
        .is_none_or(|end| end > file_len)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("the record for log index {log_index} runs past the end of the file"),
        ));
    }
    Ok(Some((offset, length)))
}

/// The stored bytes of `log_index` as written to `dir/file`, with no purge applied.
fn read_record(dir: &Path, file: &str, log_index: u64) -> io::Result<Vec<u8>> {
    let mut file = File::open(dir.join(file))?;
    let (offset, length) = locate(&mut file, log_index)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no record for log index {log_index}"),
        )
    })?;
    let mut bytes = vec![0u8; length as usize];
    file.seek(SeekFrom::Start(offset + RECORD_HEADER))?;
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// Overwrite `ranges` of the record for `log_index` in `dir/file` with [`SHRED_BYTE`](event_store::SHRED_BYTE),
/// and sync. A record that the file does not hold has nothing to overwrite.
fn shred_record(
    dir: &Path,
    file: &str,
    log_index: u64,
    ranges: &[(usize, usize)],
) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(file))?;
    let Some((offset, length)) = locate(&mut file, log_index)? else {
        return Ok(());
    };
    for &(start, end) in ranges {
        let end = (end as u64).min(length);
        let start = start as u64;
        if start >= end {
            continue;
        }
        file.seek(SeekFrom::Start(offset + RECORD_HEADER + start))?;
        file.write_all(&vec![event_store::SHRED_BYTE; (end - start) as usize])?;
    }
    file.sync_all()
}

/// Overwrite the whole record for `log_index`.
fn shred_whole_record(dir: &Path, file: &str, log_index: u64) -> io::Result<()> {
    let mut handle = File::open(dir.join(file))?;
    let Some((_, length)) = locate(&mut handle, log_index)? else {
        return Ok(());
    };
    drop(handle);
    shred_record(dir, file, log_index, &[(0, length as usize)])
}

/// The archive file that holds the body of the bundle at `log_index`, if it is archived.
pub fn archived_file(conn: &Conn, log_index: u64) -> Result<Option<String>, LimboError> {
    let mut found = None;
    conn.select([FILE])
        .from(ES_ARCHIVE_INDEX)
        .where_(col(LOG_INDEX).eq(val(log_index as i64)))
        .query(|row| {
            found = Some(row.get::<String>(0)?);
            Ok(())
        })?;
    Ok(found)
}

/// The log index of every archived bundle.
fn archived_log_indexes(conn: &Conn) -> Result<HashSet<u64>, LimboError> {
    let mut out = HashSet::new();
    conn.select([LOG_INDEX])
        .from(ES_ARCHIVE_INDEX)
        .query(|row| {
            out.insert(row.get::<i64>(0)? as u64);
            Ok(())
        })?;
    Ok(out)
}

/// The pending scrubs of the bundle at `log_index` in `file`: a hot file's name
/// ([`bundle_files::file_name`]) or an archive file's.
pub(crate) fn pending_ranges(
    conn: &Conn,
    log_index: u64,
    file: &str,
) -> Result<Ranges, LimboError> {
    let mut out = Vec::new();
    conn.select([RANGE_START, RANGE_END])
        .from(ES_PENDING_SCRUB)
        .where_(
            col(LOG_INDEX)
                .eq(val(log_index as i64))
                .and(col(FILE).eq(val(file))),
        )
        .query(|row| {
            out.push((row.get::<i64>(0)? as usize, row.get::<i64>(1)? as usize));
            Ok(())
        })?;
    Ok(out)
}

/// The stored bytes of the archived bundle at `log_index`, from the archive file, with every
/// pending purge applied. An error if the bundle is not archived, if this member has no archive,
/// or if the file is missing or unreadable.
pub fn read_archived(conn: &Conn, log_index: u64) -> Result<Vec<u8>, LimboError> {
    let Some(file) = archived_file(conn, log_index)? else {
        return Err(LimboError::InternalError(format!(
            "bundle {log_index} is not archived"
        )));
    };
    let Some(settings) = conn.archive() else {
        return Err(LimboError::InternalError(format!(
            "bundle {log_index} is archived in {file}, but this member has no archive directory"
        )));
    };
    let mut bytes = read_record(&settings.dir, &file, log_index)
        .map_err(|e| archive_error(format!("reading bundle {log_index} from {file}"), e))?;
    let pending = pending_ranges(conn, log_index, &file)?;
    shred_bytes(&mut bytes, &pending);
    Ok(bytes)
}

/// Record the purge of `ranges` of the bundle at `log_index`, against the file that holds its
/// bytes: the archive file if it is archived, its pack file if it is compacted, and otherwise its
/// hot file. In the caller's
/// transaction, with no file access, so it is safe inside `apply()`.
pub fn record_shreds(
    conn: &Conn,
    log_index: u64,
    ranges: &[(usize, usize)],
) -> Result<(), LimboError> {
    if let Some(file) = archived_file(conn, log_index)? {
        return insert_pending(conn, log_index, &file, ranges);
    }
    // A pack's ranges are recorded as offsets into the pack, so that the sweep does not need the
    // locator rows, which a deleted bundle no longer has.
    if let Some(packed) = pack::packed(conn, log_index)? {
        return insert_pending(conn, log_index, &packed.file, &packed.map(ranges));
    }
    insert_pending(conn, log_index, &bundle_files::file_name(log_index), ranges)
}

/// Add `ranges` of `file`, in that file's own coordinates, to `es_pending_scrub`.
pub(crate) fn insert_pending(
    conn: &Conn,
    log_index: u64,
    file: &str,
    ranges: &[(usize, usize)],
) -> Result<(), LimboError> {
    for &(start, end) in ranges {
        conn.insert_into(ES_PENDING_SCRUB)
            .columns([LOG_INDEX, FILE, RANGE_START, RANGE_END])
            .values([
                val(log_index as i64),
                val(file),
                val(start as i64),
                val(end as i64),
            ])
            .execute()?;
    }
    Ok(())
}

/// Is `file` the hot file of the bundle at `log_index`?
fn is_hot_file(file: &str, log_index: u64) -> bool {
    bundle_files::parse_file_name(file) == Some(log_index)
}

/// `(log_index, start, end)` of an `es_pending_scrub` row, or an error that names the log index
/// when a number is negative or the range ends before it starts.
fn checked_range(log_index: i64, start: i64, end: i64) -> Result<(u64, u64, u64), LimboError> {
    match (
        u64::try_from(log_index),
        u64::try_from(start),
        u64::try_from(end),
    ) {
        (Ok(log_index), Ok(start), Ok(end)) if start <= end => Ok((log_index, start, end)),
        _ => Err(LimboError::InternalError(format!(
            "es_pending_scrub: invalid row at log index {log_index}: range {start}..{end}"
        ))),
    }
}

/// The totals of `es_pending_scrub`, and at most `length` of its rows (by default
/// [`DEFAULT_PENDING_SCRUB_LENGTH`]) after `after`, ordered by log index and then rowid. It
/// changes nothing. A row with a negative number, or a range that ends before it starts, is an
/// error.
///
/// The totals and the page are separate statements. The caller's `conn` must keep the table from
/// changing between them, as the guard of [`Handle::read`] does.
pub(crate) fn read_pending_scrub(
    conn: &Conn,
    after: Option<PendingScrubCursor>,
    length: Option<u64>,
) -> Result<PendingScrub, LimboError> {
    let mut total_rows = 0;
    let mut bytes_owed = 0u64;
    conn.select([LOG_INDEX, RANGE_START, RANGE_END])
        .from(ES_PENDING_SCRUB)
        .query(|row| {
            let (_, start, end) =
                checked_range(row.get::<i64>(0)?, row.get::<i64>(1)?, row.get::<i64>(2)?)?;
            total_rows += 1;
            bytes_owed = bytes_owed.saturating_add(end - start);
            Ok(())
        })?;

    let length = length.unwrap_or(DEFAULT_PENDING_SCRUB_LENGTH);
    let past_cursor = after.map(|after| {
        col(LOG_INDEX).gt(val(after.log_index)).or(col(LOG_INDEX)
            .eq(val(after.log_index))
            .and(col(ROWID).gt(val(after.rowid))))
    });
    // One row more than the page, to learn whether another page follows.
    let limit = i64::try_from(length.saturating_add(1)).unwrap_or(i64::MAX);
    let mut found = Vec::new();
    turso::select(Detached, [ROWID, LOG_INDEX, FILE, RANGE_START, RANGE_END])
        .from(ES_PENDING_SCRUB)
        .where_opt(past_cursor)
        .order_by([col(LOG_INDEX), col(ROWID)])
        .limit(val(limit))
        .prepare(conn)?
        .query(|row| {
            let cursor = PendingScrubCursor {
                rowid: row.get::<i64>(0)?,
                log_index: row.get::<i64>(1)?,
            };
            let (log_index, start, end) =
                checked_range(cursor.log_index, row.get::<i64>(3)?, row.get::<i64>(4)?)?;
            let file = row.get::<String>(2)?;
            let pinned = (is_hot_file(&file, log_index) || pack::is_pack_name(&file))
                && conn.bundles().is_pinned_name(&file);
            found.push((
                cursor,
                PendingScrubRow {
                    log_index,
                    file,
                    start,
                    end,
                    pinned,
                },
            ));
            Ok(())
        })?;

    let next = if found.len() as u64 > length {
        found.pop();
        found.last().map(|(cursor, _)| *cursor)
    } else {
        None
    };
    Ok(PendingScrub {
        total_rows,
        bytes_owed,
        rows: found.into_iter().map(|(_, row)| row).collect(),
        next,
    })
}

/// Forget the pending scrubs of hot files and pack files. A checkpoint install writes new hot
/// files, and a scrub recorded against an old file of the same log index must not reach the new
/// one. The old packs are no longer referred to, so [`collect_orphans`] removes them whole.
pub fn clear_hot_pending(conn: &Conn) -> Result<(), LimboError> {
    let mut hot = Vec::new();
    conn.select([LOG_INDEX, FILE])
        .from(ES_PENDING_SCRUB)
        .query(|row| {
            let log_index = row.get::<i64>(0)? as u64;
            let file = row.get::<String>(1)?;
            if is_hot_file(&file, log_index) || pack::is_pack_name(&file) {
                hot.push((log_index, file));
            }
            Ok(())
        })?;
    for (log_index, file) in hot {
        conn.delete()
            .from(ES_PENDING_SCRUB)
            .where_(
                col(LOG_INDEX)
                    .eq(val(log_index as i64))
                    .and(col(FILE).eq(val(file.as_str()))),
            )
            .execute()?;
    }
    Ok(())
}

/// Forget the archive entry of the bundle at `log_index` if its `es_bundles` row is gone. Pending
/// purges stay, so that [`sweep_shreds`] can still overwrite the file.
pub fn forget_if_deleted(conn: &Conn, log_index: u64) -> Result<(), LimboError> {
    conn.delete()
        .from(ES_ARCHIVE_INDEX)
        .where_(
            col(LOG_INDEX).eq(val(log_index as i64)).and(not_exists(
                turso::select(Detached, [int_literal(1)])
                    .from(ES_BUNDLES)
                    .where_(col(LOG_INDEX).eq(val(log_index as i64))),
            )),
        )
        .execute()
}

/// Forget every archive entry. A checkpoint install replaces `es_bundles` with hot rows.
pub fn clear_index(conn: &Conn) -> Result<(), LimboError> {
    conn.delete().from(ES_ARCHIVE_INDEX).execute()
}

/// Is the bundle `BUNDLE` eligible for archiving: not archived, no retained unstored parts, no
/// live TTL'd event, every event applied at or before `cutoff`, and no event that `apply()`
/// still has to read?
///
/// The last condition is the progress events of a chain purge that has not finished.
/// `recorded_total` in `demux` sums their bodies from earlier entries when the final chunk
/// applies, which is the one place that `apply()` reads a body outside its own entry. Such a
/// bundle stays hot until the purge completes.
fn eligible(cutoff: i64) -> eaux_sql_builder::Expr {
    not_exists(
        turso::select(Detached, [int_literal(1)])
            .from(ES_ARCHIVE_INDEX)
            .where_(col(LOG_INDEX).eq(BUNDLE.col(LOG_INDEX))),
    )
    .and(BUNDLE.col(UNSTORED_DELETE_AFTER).is_null())
    .and(not_exists(
        turso::select(Detached, [int_literal(1)])
            .from(ES_EVENTS.alias(EVENT))
            .where_(
                EVENT.col(LOG_INDEX).eq(BUNDLE.col(LOG_INDEX)).and(
                    EVENT
                        .col(DELETED_BY)
                        .is_null()
                        .and(not(EVENT.col(DELETE_AFTER).is_null()))
                        .or(EVENT.col(INGESTED_AT).gt(val(cutoff))),
                ),
            ),
    ))
    .and(not_exists(
        turso::select(Detached, [int_literal(1)])
            .from(ES_EVENTS.alias(EVENT))
            .join(
                ES_LINK_EDGES.alias(LINK),
                LINK.col(SOURCE_ID).eq(EVENT.col(ID)),
            )
            .join(
                ES_EVICT_PURGES.alias(PURGE),
                PURGE.col(REQUEST_ID).eq(LINK.col(TARGET_ID)),
            )
            .where_(
                EVENT.col(LOG_INDEX).eq(BUNDLE.col(LOG_INDEX)).and(
                    EVENT
                        .col(EVENT_KIND)
                        .eq(val(crate::evict::EVENTS_EVICT_PROGRESS)),
                ),
            ),
    ))
}

/// The eligible bundles at or below `cutoff`, at most `limit`, with their hot bytes (from their
/// files, with every pending scrub applied), in log index order.
fn candidates(conn: &Conn, cutoff: i64, limit: u64) -> Result<Vec<(u64, Vec<u8>)>, LimboError> {
    let mut log_indexes = Vec::new();
    turso::select(Detached, [BUNDLE.col(LOG_INDEX)])
        .from(ES_BUNDLES.alias(BUNDLE))
        .where_(eligible(cutoff))
        .order_by([BUNDLE.col(LOG_INDEX)])
        .limit(val(i64::try_from(limit).unwrap_or(i64::MAX)))
        .prepare(conn)?
        .query(|row| {
            log_indexes.push(row.get::<i64>(0)? as u64);
            Ok(())
        })?;
    let mut out = Vec::with_capacity(log_indexes.len());
    for log_index in log_indexes {
        let bytes = event_store::resolve_bundle_bytes(conn, log_index)?.ok_or_else(|| {
            LimboError::InternalError(format!("bundle {log_index} vanished while being read"))
        })?;
        out.push((log_index, bytes));
    }
    Ok(out)
}

/// Is `bytes` still the hot body of an eligible bundle at `log_index`?
fn still_eligible(
    conn: &Conn,
    log_index: u64,
    cutoff: i64,
    bytes: &[u8],
) -> Result<bool, LimboError> {
    let mut eligible_now = false;
    turso::select(Detached, [BUNDLE.col(LOG_INDEX)])
        .from(ES_BUNDLES.alias(BUNDLE))
        .where_(
            BUNDLE
                .col(LOG_INDEX)
                .eq(val(log_index as i64))
                .and(eligible(cutoff)),
        )
        .prepare(conn)?
        .query(|_row| {
            eligible_now = true;
            Ok(())
        })?;
    Ok(eligible_now
        && event_store::resolve_bundle_bytes(conn, log_index)?.is_some_and(|now| now == bytes))
}

/// One archive step: move the bodies of eligible bundles into a new archive file.
///
/// Does nothing unless the member's `archive_after` is set. A bundle is eligible when its body is
/// hot, no live TTL'd event remains in it (every event is never-TTL or a tombstone, and purged
/// events have no row), it keeps no unstored parts, and every event in it was applied at least
/// `archive_after` before `now_ms` (the event's leader-stamped `es-ingested-at`). At most
/// `max_bundles` move per run, oldest first.
///
/// The step reads the candidates, writes and syncs the file with no lock held, and then, in one
/// transaction, checks each candidate again and records it in `es_archive_index`. After the
/// commit it unlinks the archived bundles' hot files. A candidate whose bytes or eligibility
/// changed in between (a purge
/// shredded part of it) stays hot, and its record in the file is overwritten. A crash before the
/// transaction leaves a file that nothing refers to, which holds a copy of bodies that are still
/// in the db.
///
/// `now_ms` is this member's wall clock. Nothing here is replicated or apply-visible.
pub async fn run(db: &Handle, now_ms: i64, max_bundles: u64) -> anyhow::Result<ArchiveReport> {
    let Some(settings) = db.archive().cloned() else {
        return Ok(ArchiveReport::default());
    };
    let Some(after) = settings.archive_after else {
        return Ok(ArchiveReport::default());
    };
    let swept = sweep_shreds(db).await?;
    let cutoff = now_ms.saturating_sub(duration::as_millis_i64(after));
    let found = {
        let conn = db.read().await?;
        candidates(&conn, cutoff, max_bundles)?
    };
    if found.is_empty() {
        return Ok(ArchiveReport {
            swept,
            ..ArchiveReport::default()
        });
    }
    let records: Vec<(u64, &[u8])> = found
        .iter()
        .map(|(log_index, bytes)| (*log_index, bytes.as_slice()))
        .collect();
    let file = write_file(&settings.dir, &records)
        .map_err(|e| anyhow::anyhow!("writing the archive file: {e}"))?;

    let committed = move_into(db, &file, cutoff, &found).await;
    let archived = match committed {
        Ok(archived) => archived,
        Err(e) => {
            // The commit may have become durable before the error was reported, so the file
            // can be the only holder of these bodies. Leave it in place.
            return Err(e);
        }
    };
    // The archive file holds these bodies now. A hot file that a checkpoint is streaming stays
    // until a later sweep ([`collect_orphans`]) finds it released; so does one that a crash or an
    // error leaves here.
    for log_index in &archived {
        if let Err(e) = db.bundles().unlink(*log_index) {
            tracing::warn!(log_index, error = %e, "could not remove the hot file of an archived bundle");
        }
    }
    let skipped: Vec<u64> = found
        .iter()
        .map(|(log_index, _)| *log_index)
        .filter(|log_index| !archived.contains(log_index))
        .collect();
    let removed = archived.is_empty()
        && match std::fs::remove_file(settings.dir.join(&file)) {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(file, error = %e, "could not remove an archive file that holds no archived body");
                false
            }
        };
    if !removed {
        for log_index in skipped {
            shred_skipped(&settings.dir, &file, log_index);
        }
    }
    Ok(ArchiveReport {
        file: (!archived.is_empty()).then_some(file),
        archived,
        swept,
    })
}

/// Overwrite the record of a bundle that stayed hot. The move is already committed, so a failure
/// is logged and does not fail the run.
fn shred_skipped(dir: &Path, file: &str, log_index: u64) {
    if let Err(e) = shred_whole_record(dir, file, log_index) {
        tracing::warn!(file, log_index, error = %e, "could not overwrite a skipped archive record");
    }
}

/// The transaction half of [`run`]: returns the log indexes that moved.
async fn move_into(
    db: &Handle,
    file: &str,
    cutoff: i64,
    found: &[(u64, Vec<u8>)],
) -> anyhow::Result<Vec<u64>> {
    let tx = db.begin().await?;
    let mut archived = Vec::new();
    for (log_index, bytes) in found {
        if !still_eligible(&tx, *log_index, cutoff, bytes)? {
            continue;
        }
        tx.insert_into(ES_ARCHIVE_INDEX)
            .columns([LOG_INDEX, FILE])
            .values([val(*log_index as i64), val(file)])
            .execute()?;
        // A compacted bundle's copy in its pack is dead from here on.
        pack::retire(&tx, *log_index)?;
        archived.push(*log_index);
    }
    tx.commit()?;
    Ok(archived)
}

/// Overwrite, in the hot, pack and archive files, every range that a purge has recorded in
/// `es_pending_scrub`, and remove the rows. Returns how many ranges it wrote.
///
/// This is the one sweep for both tiers, run in a transaction of its own
/// ([`sweep_shreds`]) and when a db is opened, which replays whatever a crash left. It is
/// eventual and best-effort (ADR 0029): a purge is made after sensitive data has already leaked,
/// so it matters that the sweep runs promptly and not that it is atomic with the purge. Scrubbing
/// a range again changes nothing.
///
/// - A hot or pack file that a checkpoint is streaming is skipped, and its rows stay for the
///   next sweep.
/// - A hot or pack file that is missing counts as done: its bytes are gone. One that cannot be written is
///   logged and its rows stay.
/// - An archive file that is missing counts as done unless a bundle is still indexed to it: then
///   the rows stay, so that the purge still reaches the file if the directory is restored. A
///   member with no archive directory leaves its archive rows alone.
pub(crate) fn sweep_pending(conn: &Conn) -> Result<u64, LimboError> {
    let mut pending: BTreeMap<(u64, String), Ranges> = BTreeMap::new();
    conn.select([LOG_INDEX, FILE, RANGE_START, RANGE_END])
        .from(ES_PENDING_SCRUB)
        .query(|row| {
            pending
                .entry((row.get::<i64>(0)? as u64, row.get::<String>(1)?))
                .or_default()
                .push((row.get::<i64>(2)? as usize, row.get::<i64>(3)? as usize));
            Ok(())
        })?;
    let mut written = 0;
    let mut done = Vec::new();
    for ((log_index, file), ranges) in &pending {
        if is_hot_file(file, *log_index) || pack::is_pack_name(file) {
            if conn.bundles().is_pinned_name(file) {
                continue;
            }
            match conn.bundles().scrub_name(file, ranges) {
                Ok(()) => {
                    written += ranges.len() as u64;
                    done.push((*log_index, file.clone()));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    done.push((*log_index, file.clone()));
                }
                Err(e) => {
                    tracing::warn!(
                        file,
                        log_index,
                        error = %e,
                        "could not overwrite purged ranges of a bundle file; keeping its pending purge"
                    );
                }
            }
            continue;
        }
        let Some(settings) = conn.archive() else {
            continue;
        };
        match shred_record(&settings.dir, file, *log_index, ranges) {
            Ok(()) => {
                written += ranges.len() as u64;
                done.push((*log_index, file.clone()));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if archived_file(conn, *log_index)?.as_deref() == Some(file.as_str()) {
                    tracing::warn!(
                        file,
                        log_index,
                        "archive file is missing; keeping its pending purge"
                    );
                } else {
                    done.push((*log_index, file.clone()));
                }
            }
            Err(e) => {
                return Err(archive_error(
                    format!("overwriting purged ranges of bundle {log_index} in {file}"),
                    e,
                ))
            }
        }
    }
    for (log_index, file) in &done {
        let ranges = &pending[&(*log_index, file.clone())];
        for &(start, end) in ranges {
            conn.delete()
                .from(ES_PENDING_SCRUB)
                .where_(
                    col(LOG_INDEX)
                        .eq(val(*log_index as i64))
                        .and(col(FILE).eq(val(file.as_str())))
                        .and(col(RANGE_START).eq(val(start as i64)))
                        .and(col(RANGE_END).eq(val(end as i64))),
                )
                .execute()?;
        }
    }
    Ok(written)
}

/// [`sweep_pending`] in a transaction of its own. Run it on a schedule, and whenever an operator
/// needs a purge to have reached the files; [`run`] runs it first.
pub async fn sweep_shreds(db: &Handle) -> anyhow::Result<u64> {
    let tx = db.begin().await?;
    let written = sweep_pending(&tx)?;
    tx.commit()?;
    Ok(written)
}

/// Remove the bundle files that nothing needs, and return how many it removed:
///
/// - the incomplete write of a crash (a `.tmp` file);
/// - a file whose log index is above `last_applied`, the last log index this member applied, or
///   any file when it has applied none: its entry has not committed, and `apply()` writes the file
///   again when it does;
/// - a file of a bundle that has no `es_bundles` row, because a purge deleted the row and left the
///   file for this sweep;
/// - a file of a bundle that is archived, whose archive step committed before it could unlink;
/// - a hot file of a bundle that is compacted, likewise;
/// - a pack file that no locator row refers to: its bundles were purged, archived or compacted
///   again, or the compaction that wrote it did not commit.
///
/// A file that a checkpoint is streaming is skipped, and the next sweep finds it again. Files
/// that are not bundle files are left alone. It must run in a transaction (or a read) that holds
/// the db: an `apply()` writes a file and then commits its row, and a sweep that ran between the
/// two would take the file for an orphan.
pub fn collect_orphans(conn: &Conn, last_applied: Option<u64>) -> Result<u64, LimboError> {
    let names = conn
        .bundles()
        .names()
        .map_err(|e| fs_error("listing the bundle files", e))?;
    // Three reads for the whole sweep, so that its cost under the db lock does not grow with a
    // query per file.
    let with_row: HashSet<u64> = event_store::bundle_log_indexes(conn)?.into_iter().collect();
    let archived = archived_log_indexes(conn)?;
    let (packed, packs_in_use): (HashSet<u64>, HashSet<String>) =
        pack::locations(conn)?.into_iter().unzip();
    let mut removed = 0;
    for name in names {
        let orphan = match bundle_files::parse_file_name(&name) {
            Some(log_index) => {
                last_applied.is_none_or(|last| log_index > last)
                    || !with_row.contains(&log_index)
                    || archived.contains(&log_index)
                    || packed.contains(&log_index)
            }
            None if pack::is_pack_name(&name) => !packs_in_use.contains(&name),
            None => name.strip_suffix(TEMP_SUFFIX).is_some_and(|stem| {
                bundle_files::parse_file_name(stem).is_some() || pack::is_pack_name(stem)
            }),
        };
        if !orphan {
            continue;
        }
        match conn.bundles().unlink_name(&name) {
            Ok(true) => removed += 1,
            Ok(false) => {}
            Err(e) => tracing::warn!(name, error = %e, "could not remove an orphaned bundle file"),
        }
    }
    Ok(removed)
}

/// Mark the bundle at `log_index` as archived in `file`, without writing the file. For tests of
/// code that must not read an archived body.
#[cfg(test)]
pub(crate) fn mark_archived_for_test(
    conn: &Conn,
    log_index: u64,
    file: &str,
) -> Result<(), LimboError> {
    conn.insert_into(ES_ARCHIVE_INDEX)
        .columns([LOG_INDEX, FILE])
        .values([val(log_index as i64), val(file)])
        .execute()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::PartSpan;
    use crate::storage::event_store::{
        chunk, insert, insert_bundle, insert_links, insert_purge, read_all, read_bundles,
        resolve_bundle_bytes, shred, BundleRow, EventRow, OngoingPurge, BUNDLES_TABLE,
        EVENTS_TABLE, PENDING_SCRUB_TABLE, SHRED_BYTE, STAGING_BUNDLES_TABLE,
    };
    use crate::storage::turso_db::{self, scratch_storage};

    const NOW: i64 = 10_000_000;
    const AFTER: Duration = Duration::from_secs(60);
    /// Applied long enough ago to be past `AFTER`.
    const OLD: i64 = NOW - 120_000;

    fn open(archive_after: Option<Duration>) -> (Handle, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = scratch_storage()
            .with_archive(ArchiveSettings::new(dir.path()).archive_after(archive_after));
        let (db, _) = turso_db::open(
            &storage,
            event_store::TABLES,
            &event_store::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        (db.handle("test"), dir)
    }

    fn body_of(id: &str) -> Vec<u8> {
        format!("secret-{id}").into_bytes()
    }

    /// An event `id` stored alone in the bundle at `log_index`, whose bytes are its body.
    async fn put(
        db: &Handle,
        log_index: u64,
        id: &str,
        kind: &str,
        ingested_at: i64,
        delete_after: Option<i64>,
    ) {
        let bytes = body_of(id);
        let tx = db.begin().await.expect("begin");
        let event = EventRow {
            id: id.to_string(),
            log_index,
            part: 0,
            topic: "t".to_string(),
            event_kind: kind.to_string(),
            headers: b"[]".to_vec(),
            span: PartSpan::new(0, 0, bytes.len()).expect("span"),
            ingested_at,
            delete_after,
            deleted_by: None,
        };
        insert(&tx, event).expect("insert");
        let bundle = BundleRow {
            log_index,
            bytes,
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, bundle).expect("insert bundle");
        tx.commit().expect("commit");
    }

    /// One bundle at `log_index` that holds several events, `(id, ingested_at, delete_after)`,
    /// with each event's body at its own offset in the bundle's bytes.
    async fn put_bundle(db: &Handle, log_index: u64, events: &[(&str, i64, Option<i64>)]) {
        let mut bytes = Vec::new();
        let tx = db.begin().await.expect("begin");
        for (part, (id, ingested_at, delete_after)) in events.iter().enumerate() {
            let body = body_of(id);
            let start = bytes.len();
            bytes.extend_from_slice(&body);
            let event = EventRow {
                id: id.to_string(),
                log_index,
                part: part as u32,
                topic: "t".to_string(),
                event_kind: "k".to_string(),
                headers: b"[]".to_vec(),
                span: PartSpan::new(start, start, bytes.len()).expect("span"),
                ingested_at: *ingested_at,
                delete_after: *delete_after,
                deleted_by: None,
            };
            insert(&tx, event).expect("insert");
        }
        let bundle = BundleRow {
            log_index,
            bytes,
            unstored: None,
        };
        insert_bundle(&tx, BUNDLES_TABLE, bundle).expect("insert bundle");
        tx.commit().expect("commit");
    }

    async fn put_old(db: &Handle, log_index: u64, id: &str) {
        put(db, log_index, id, "k", OLD, None).await;
    }

    async fn archived(db: &Handle) -> Vec<u64> {
        let conn = db.read().await.expect("read");
        let mut out = Vec::new();
        conn.select([LOG_INDEX])
            .from(ES_ARCHIVE_INDEX)
            .order_by([LOG_INDEX])
            .query(|row| {
                out.push(row.get::<i64>(0)? as u64);
                Ok(())
            })
            .expect("index");
        out
    }

    async fn run_now(db: &Handle) -> ArchiveReport {
        run(db, NOW, DEFAULT_MAX_BUNDLES).await.expect("run")
    }

    fn file_bytes(dir: &tempfile::TempDir, name: &str) -> Vec<u8> {
        std::fs::read(dir.path().join(name)).expect("read archive file")
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn a_file_round_trips_its_records_through_the_footer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let name =
            write_file(dir.path(), &[(3, b"three"), (7, b""), (9, b"nine-nine")]).expect("write");

        assert_eq!(name, "archive-3-9.bundles");
        assert_eq!(read_record(dir.path(), &name, 3).expect("3"), b"three");
        assert_eq!(read_record(dir.path(), &name, 7).expect("7"), b"");
        assert_eq!(read_record(dir.path(), &name, 9).expect("9"), b"nine-nine");
        let err = read_record(dir.path(), &name, 8).expect_err("absent");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(!dir.path().join(format!("{name}.tmp")).exists());
    }

    #[test]
    fn a_truncated_file_is_an_error_and_not_a_wrong_body() {
        let dir = tempfile::tempdir().expect("tempdir");
        let name = write_file(dir.path(), &[(1, b"one")]).expect("write");
        let path = dir.path().join(&name);
        let mut bytes = std::fs::read(&path).expect("read");
        bytes.truncate(bytes.len() - 3);
        std::fs::write(&path, bytes).expect("truncate");

        assert!(read_record(dir.path(), &name, 1).is_err());
    }

    #[tokio::test]
    async fn a_bundle_is_judged_as_a_whole_and_its_events_resolve_from_the_archive() {
        let (db, _dir) = open(Some(AFTER));
        // Bundle 1 holds a live TTL'd event, bundle 2 a young event: both stay hot.
        put_bundle(&db, 1, &[("a", OLD, None), ("b", OLD, Some(NOW + 1))]).await;
        put_bundle(&db, 2, &[("c", OLD, None), ("d", NOW - 1_000, None)]).await;
        put_bundle(
            &db,
            3,
            &[("e", OLD, None), ("f", OLD, None), ("g", OLD, None)],
        )
        .await;
        let before = {
            let conn = db.read().await.expect("read");
            read_all(&conn).expect("read all")
        };

        let report = run_now(&db).await;

        assert_eq!(report.archived, vec![3]);
        let conn = db.read().await.expect("read");
        assert!(hot_row_bytes(&conn, 1).is_some());
        assert!(hot_row_bytes(&conn, 2).is_some());
        assert_eq!(hot_row_bytes(&conn, 3), None);
        assert_eq!(read_all(&conn).expect("read all"), before);
        for id in ["e", "f", "g"] {
            let row = event_store::read_by_id(&conn, id)
                .expect("read")
                .expect("row");
            assert_eq!(row.body, body_of(id), "{id}");
        }
    }

    #[tokio::test]
    async fn a_file_left_by_a_crash_before_the_transaction_is_harmless() {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        // The crash: the file was written, and the transaction never ran.
        let orphan = write_file(dir.path(), &[(1, &body_of("a"))]).expect("write");
        {
            let conn = db.read().await.expect("read");
            assert_eq!(hot_row_bytes(&conn, 1), Some(body_of("a")));
        }
        assert!(archived(&db).await.is_empty());

        let report = run_now(&db).await;

        assert_eq!(report.archived, vec![1]);
        assert_ne!(report.file.as_deref(), Some(orphan.as_str()));
        assert!(dir.path().join(&orphan).exists());
        let conn = db.read().await.expect("read");
        assert_eq!(
            resolve_bundle_bytes(&conn, 1).expect("resolve"),
            Some(body_of("a"))
        );
    }

    #[test]
    fn a_taken_file_name_is_never_replaced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let first = write_file(dir.path(), &[(1, b"one"), (5, b"five")]).expect("write");
        let second = write_file(dir.path(), &[(1, b"uno"), (5, b"cinco")]).expect("write");

        assert_eq!(first, "archive-1-5.bundles");
        assert_eq!(second, "archive-1-5-1.bundles");
        assert_eq!(read_record(dir.path(), &first, 1).expect("read"), b"one");
        assert_eq!(read_record(dir.path(), &second, 1).expect("read"), b"uno");
        assert!(!dir.path().join("archive-1-5.bundles.tmp").exists());
    }

    #[test]
    fn a_record_length_that_runs_past_the_file_is_an_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let name = write_file(dir.path(), &[(1, b"one")]).expect("write");
        let path = dir.path().join(&name);
        let mut bytes = std::fs::read(&path).expect("read");
        bytes[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        std::fs::write(&path, bytes).expect("corrupt");

        let err = read_record(dir.path(), &name, 1).expect_err("must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn archive_after_is_an_iso_duration_and_null_is_off() {
        let settings = ArchiveSettings::new("d");
        assert_eq!(settings.archive_after, None);
        assert_eq!(
            settings
                .clone()
                .archive_after_text("P30D")
                .expect("duration")
                .archive_after,
            Some(Duration::from_secs(30 * 24 * 3600))
        );
        assert_eq!(
            settings
                .clone()
                .archive_after_text("null")
                .expect("null")
                .archive_after,
            None
        );
        assert!(settings.archive_after_text("30 days").is_err());
    }

    #[tokio::test]
    async fn an_eligible_body_moves_to_a_file_and_resolves_to_the_same_bytes() {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 4, "a").await;
        put_old(&db, 9, "b").await;
        let before = {
            let conn = db.read().await.expect("read");
            read_all(&conn).expect("read all")
        };

        let report = run_now(&db).await;

        assert_eq!(report.archived, vec![4, 9]);
        assert_eq!(report.file.as_deref(), Some("archive-4-9.bundles"));
        assert_eq!(archived(&db).await, vec![4, 9]);
        let conn = db.read().await.expect("read");
        assert_eq!(hot_row_bytes(&conn, 4), None);
        assert_eq!(
            resolve_bundle_bytes(&conn, 4).expect("resolve"),
            Some(body_of("a"))
        );
        // The rows are untouched and read back with the same bodies, through resolution.
        assert_eq!(read_all(&conn).expect("read all"), before);
        let rows = read_bundles(&conn, BUNDLES_TABLE, 0, u64::MAX).expect("bundles");
        assert_eq!(rows[0].bytes, body_of("a"));
        assert_eq!(rows[1].bytes, body_of("b"));
        assert!(contains(
            &file_bytes(&dir, "archive-4-9.bundles"),
            b"secret-a"
        ));
    }

    /// `Some(bytes)` of the hot file, or `None` when there is none.
    fn hot_row_bytes(conn: &Conn, log_index: u64) -> Option<Vec<u8>> {
        conn.bundles().read(log_index).ok()
    }

    #[tokio::test]
    async fn a_member_with_archive_after_unset_archives_nothing() {
        let (db, _dir) = open(None);
        put_old(&db, 1, "a").await;

        let report = run_now(&db).await;

        assert_eq!(report, ArchiveReport::default());
        assert_eq!(archived(&db).await, Vec::<u64>::new());
    }

    #[tokio::test]
    async fn a_member_with_no_archive_archives_nothing() {
        let (db, _) = turso_db::open(
            &scratch_storage(),
            event_store::TABLES,
            &event_store::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        let db = db.handle("test");
        put_old(&db, 1, "a").await;

        assert_eq!(run_now(&db).await, ArchiveReport::default());
    }

    #[tokio::test]
    async fn the_grace_period_counts_from_when_the_bundle_was_applied() {
        let (db, _dir) = open(Some(AFTER));
        put(&db, 1, "young", "k", NOW - 59_999, None).await;
        put(&db, 2, "exact", "k", NOW - 60_000, None).await;

        let report = run_now(&db).await;

        assert_eq!(report.archived, vec![2]);
    }

    #[tokio::test]
    async fn a_bundle_with_a_live_ttl_event_stays_hot_until_it_is_a_tombstone() {
        let (db, _dir) = open(Some(AFTER));
        put(&db, 1, "ttl", "k", OLD, Some(NOW + 1)).await;
        put_old(&db, 2, "never").await;

        assert_eq!(run_now(&db).await.archived, vec![2]);

        // The TTL passes and a chunk tombstones the event: the bundle is eligible, with the
        // event's range shredded before it is copied.
        let tx = db.begin().await.expect("begin");
        chunk(&tx, NOW + 2, 10, 99, |_| {
            Ok(Some(Duration::from_secs(3600)))
        })
        .expect("chunk");
        tx.commit().expect("commit");
        let report = run_now(&db).await;
        assert_eq!(report.archived, vec![1]);
        let conn = db.read().await.expect("read");
        let bytes = resolve_bundle_bytes(&conn, 1)
            .expect("resolve")
            .expect("row");
        assert!(bytes.iter().all(|&b| b == SHRED_BYTE), "{bytes:?}");
    }

    #[tokio::test]
    async fn a_bundle_that_keeps_unstored_parts_stays_hot() {
        let (db, _dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        let tx = db.begin().await.expect("begin");
        tx.update(ES_BUNDLES)
            .set(UNSTORED_DELETE_AFTER, val(NOW + 1))
            .set(event_store::UNSTORED_RANGES, val("[[0,1]]"))
            .execute()
            .expect("update");
        tx.commit().expect("commit");

        assert_eq!(run_now(&db).await.archived, Vec::<u64>::new());
    }

    /// `recorded_total` in `demux` reads these bodies when the purge's last chunk applies, so
    /// they stay hot while the purge is ongoing.
    #[tokio::test]
    async fn a_progress_event_of_an_ongoing_purge_stays_hot_until_the_purge_ends() {
        let (db, _dir) = open(Some(AFTER));
        put_old(&db, 1, "request").await;
        put(
            &db,
            2,
            "progress",
            crate::evict::EVENTS_EVICT_PROGRESS,
            OLD,
            None,
        )
        .await;
        let tx = db.begin().await.expect("begin");
        insert_links(
            &tx,
            "progress",
            &[(crate::evict::TALLY_LINK.to_string(), "request".to_string())],
        )
        .expect("link");
        insert_purge(
            &tx,
            &OngoingPurge {
                log_index: 1,
                part: 0,
                request_id: "request".to_string(),
                start_of_chain: "root".to_string(),
                link_key: "physical".to_string(),
            },
        )
        .expect("purge");
        tx.commit().expect("commit");

        assert_eq!(run_now(&db).await.archived, vec![1]);

        let tx = db.begin().await.expect("begin");
        event_store::delete_purge(&tx, 1, 0).expect("delete purge");
        tx.commit().expect("commit");
        assert_eq!(run_now(&db).await.archived, vec![2]);
    }

    #[tokio::test]
    async fn a_missing_file_is_an_error_to_the_reader_and_never_a_missing_body() {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        let report = run_now(&db).await;
        std::fs::remove_file(dir.path().join(report.file.expect("file"))).expect("remove");

        let conn = db.read().await.expect("read");
        let err = resolve_bundle_bytes(&conn, 1).expect_err("the file is gone");
        assert!(err.to_string().contains("archive-1-1.bundles"), "{err}");
        assert!(read_all(&conn).is_err());
        assert!(event_store::read_by_id(&conn, "a").is_err());
        assert!(read_bundles(&conn, BUNDLES_TABLE, 0, u64::MAX).is_err());
    }

    #[tokio::test]
    async fn a_reader_with_no_archive_directory_errors_on_an_archived_body() {
        // A member whose storage names no archive, with a bundle that is archived elsewhere.
        let (other, _) = turso_db::open(
            &scratch_storage(),
            event_store::TABLES,
            &event_store::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        let other = other.handle("test");
        let tx = other.begin().await.expect("begin");
        put_marker(&tx);
        tx.commit().expect("commit");

        let conn = other.read().await.expect("read");
        let err = resolve_bundle_bytes(&conn, 1).expect_err("no directory");
        assert!(err.to_string().contains("no archive directory"), "{err}");
    }

    fn put_marker(conn: &Conn) {
        conn.insert_into(ES_BUNDLES)
            .columns([LOG_INDEX])
            .values([val(1)])
            .execute()
            .expect("bundle");
        mark_archived_for_test(conn, 1, "elsewhere.bundles").expect("mark");
    }

    /// A TTL recalculation can give a never-TTL event a deadline after its body is archived. The
    /// expiry shreds it without reading the file; the read is shredded at once and the file is
    /// overwritten by the sweep.
    #[tokio::test]
    async fn a_purge_of_an_archived_event_is_unreadable_at_once_and_shredded_in_the_file_by_the_sweep(
    ) {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        put_old(&db, 2, "b").await;
        let name = run_now(&db).await.file.expect("file");
        let tx = db.begin().await.expect("begin");
        tx.update(event_store::ES_EVENTS)
            .set(event_store::DELETE_AFTER, val(5))
            .where_(col(event_store::ID).eq(val("a")))
            .execute()
            .expect("recalculate");
        chunk(&tx, 10, 10, 99, |_| Ok(Some(Duration::from_secs(3600)))).expect("chunk");
        tx.commit().expect("commit");

        {
            let conn = db.read().await.expect("read");
            let a = resolve_bundle_bytes(&conn, 1)
                .expect("resolve")
                .expect("row");
            assert!(a.iter().all(|&b| b == SHRED_BYTE), "{a:?}");
            assert_eq!(
                resolve_bundle_bytes(&conn, 2).expect("resolve"),
                Some(body_of("b"))
            );
        }
        // Until the sweep, the file still holds the old bytes.
        assert!(contains(&file_bytes(&dir, &name), b"secret-a"));

        assert_eq!(sweep_shreds(&db).await.expect("sweep"), 1);

        let file = file_bytes(&dir, &name);
        assert!(!contains(&file, b"secret-a"));
        assert!(contains(&file, b"secret-b"));
        assert_eq!(sweep_shreds(&db).await.expect("sweep again"), 0);
        let conn = db.read().await.expect("read");
        assert_eq!(pending_ranges(&conn, 1, &name).expect("pending"), vec![]);
    }

    /// A purge that empties an archived bundle deletes its row, and its index entry with it. The
    /// purge is still written to the file.
    #[tokio::test]
    async fn a_purge_that_deletes_an_archived_bundle_row_leaves_its_shred_for_the_sweep() {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        let name = run_now(&db).await.file.expect("file");
        let tx = db.begin().await.expect("begin");
        tx.update(event_store::ES_EVENTS)
            .set(event_store::DELETE_AFTER, val(5))
            .execute()
            .expect("recalculate");
        chunk(&tx, 10, 10, 99, |_| Ok(Some(Duration::ZERO))).expect("chunk");
        tx.commit().expect("commit");

        assert_eq!(archived(&db).await, Vec::<u64>::new());
        assert_eq!(
            event_store::count(&db.read().await.expect("read"), EVENTS_TABLE).expect("count"),
            0
        );
        assert!(contains(&file_bytes(&dir, &name), b"secret-a"));

        assert_eq!(sweep_shreds(&db).await.expect("sweep"), 1);

        assert!(!contains(&file_bytes(&dir, &name), b"secret-a"));
    }

    #[tokio::test]
    async fn shredding_a_bundle_with_no_row_still_fails() {
        let (db, _dir) = open(Some(AFTER));
        let tx = db.begin().await.expect("begin");

        let err = shred(&tx, 5, &[(0, 1)]).expect_err("no row");

        assert!(err.to_string().contains("has no es_bundles row"), "{err}");
    }

    /// A purge that lands between the read and the transaction must not leave its bytes, shredded
    /// in the db, intact in an archive that the index points at.
    #[tokio::test]
    async fn a_bundle_that_changed_after_the_read_is_skipped_and_overwritten_in_the_file() {
        let (db, dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        put_old(&db, 2, "b").await;
        let found = {
            let conn = db.read().await.expect("read");
            candidates(&conn, NOW - 60_000, 10).expect("candidates")
        };
        let records: Vec<(u64, &[u8])> = found.iter().map(|(i, b)| (*i, b.as_slice())).collect();
        let name = write_file(dir.path(), &records).expect("write");
        let tx = db.begin().await.expect("begin");
        shred(&tx, 1, &[(0, 3)]).expect("shred");
        tx.commit().expect("commit");

        let moved = move_into(&db, &name, NOW - 60_000, &found)
            .await
            .expect("move");
        shred_whole_record(dir.path(), &name, 1).expect("overwrite");

        assert_eq!(moved, vec![2]);
        let file = file_bytes(&dir, &name);
        assert!(!contains(&file, b"secret-a"));
        assert!(contains(&file, b"secret-b"));
        let conn = db.read().await.expect("read");
        assert!(hot_row_bytes(&conn, 1).is_some());
    }

    #[tokio::test]
    async fn a_checkpoint_install_forgets_the_archive_index() {
        let (db, _dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        run_now(&db).await;
        let tx = db.begin().await.expect("begin");

        event_store::replace_all_from_staging(&tx).expect("install an empty checkpoint");
        tx.commit().expect("commit");

        assert_eq!(archived(&db).await, Vec::<u64>::new());
    }

    /// A purge of a hot bundle is unreadable the moment it commits, and the file still holds the
    /// bytes until a sweep overwrites them. A crash in between leaves the recorded range, and
    /// the sweep that a restart runs (`sweep_pending`) finishes the job.
    #[tokio::test]
    async fn a_purge_of_a_hot_bundle_is_unreadable_at_once_and_scrubbed_by_the_sweep() {
        let (db, _dir) = open(None);
        put_old(&db, 1, "a").await;
        put_old(&db, 2, "b").await;
        purge_event_a(&db).await;

        {
            let conn = db.read().await.expect("read");
            let a = resolve_bundle_bytes(&conn, 1)
                .expect("resolve")
                .expect("row");
            assert!(a.iter().all(|&b| b == SHRED_BYTE), "{a:?}");
            assert_eq!(
                resolve_bundle_bytes(&conn, 2).expect("resolve"),
                Some(body_of("b"))
            );
            assert!(contains(
                &conn.bundles().read(1).expect("file"),
                b"secret-a"
            ));
            assert_eq!(
                event_store::count(&conn, PENDING_SCRUB_TABLE).expect("count"),
                1
            );
        }

        // The restart after the crash.
        assert_eq!(sweep_now(&db).await, 1);

        let conn = db.read().await.expect("read");
        assert!(!contains(
            &conn.bundles().read(1).expect("file"),
            b"secret-a"
        ));
        assert_eq!(
            conn.bundles().read(2).expect("file"),
            body_of("b"),
            "a bundle that was not purged is untouched"
        );
        assert_eq!(
            event_store::count(&conn, PENDING_SCRUB_TABLE).expect("count"),
            0
        );
        drop(conn);
        assert_eq!(sweep_now(&db).await, 0, "scrubbing again changes nothing");
    }

    /// Gives event `a` a deadline and runs the chunk that tombstones it, which purges its range.
    async fn purge_event_a(db: &Handle) {
        let tx = db.begin().await.expect("begin");
        tx.update(event_store::ES_EVENTS)
            .set(event_store::DELETE_AFTER, val(5))
            .where_(col(event_store::ID).eq(val("a")))
            .execute()
            .expect("recalculate");
        chunk(&tx, 10, 10, 99, |_| Ok(Some(Duration::from_secs(3600)))).expect("chunk");
        tx.commit().expect("commit");
    }

    async fn sweep_now(db: &Handle) -> u64 {
        let tx = db.begin().await.expect("begin");
        let written = sweep_pending(&tx).expect("sweep");
        tx.commit().expect("commit");
        written
    }

    async fn collect_now(db: &Handle, last_applied: Option<u64>) -> u64 {
        let tx = db.begin().await.expect("begin");
        let removed = collect_orphans(&tx, last_applied).expect("collect");
        tx.commit().expect("commit");
        removed
    }

    /// A checkpoint that is streaming a bundle pins it. Until the pin is released, the sweep
    /// neither overwrites the bundle's file nor unlinks it, and it leaves the recorded range for
    /// a later sweep.
    #[tokio::test]
    async fn a_pinned_bundle_keeps_its_file_and_its_pending_scrub_until_it_is_released() {
        let (db, _dir) = open(None);
        put_old(&db, 1, "a").await;
        let pin = db.bundles().pin([1]);
        purge_event_a(&db).await;

        assert_eq!(sweep_now(&db).await, 0);
        {
            let conn = db.read().await.expect("read");
            assert!(contains(
                &conn.bundles().read(1).expect("file"),
                b"secret-a"
            ));
            assert_eq!(
                event_store::count(&conn, PENDING_SCRUB_TABLE).expect("count"),
                1
            );
        }
        drop(pin);
        assert_eq!(sweep_now(&db).await, 1);
        {
            let conn = db.read().await.expect("read");
            assert!(!contains(
                &conn.bundles().read(1).expect("file"),
                b"secret-a"
            ));
        }

        // The same for the unlink of a bundle whose row is gone.
        let tx = db.begin().await.expect("begin");
        tx.delete()
            .from(ES_BUNDLES)
            .where_(col(LOG_INDEX).eq(val(1)))
            .execute()
            .expect("delete the row");
        tx.commit().expect("commit");
        let pin = db.bundles().pin([1]);
        assert_eq!(collect_now(&db, Some(5)).await, 0);
        assert_eq!(db.bundles().names().expect("names"), ["1.bundle"]);
        drop(pin);
        assert_eq!(collect_now(&db, Some(5)).await, 1);
        assert!(db.bundles().names().expect("names").is_empty());
    }

    #[tokio::test]
    async fn the_sweep_removes_only_the_files_that_nothing_needs() {
        let fs = std::sync::Arc::new(crate::storage::bundle_fs::MemoryFs::new());
        let storage = scratch_storage().with_bundle_fs(fs.clone());
        let (db, _) = turso_db::open(
            &storage,
            event_store::TABLES,
            &event_store::init_statements(),
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        let db = db.handle("test");
        put_old(&db, 1, "kept").await;
        put_old(&db, 2, "purged").await;
        let tx = db.begin().await.expect("begin");
        tx.delete()
            .from(ES_BUNDLES)
            .where_(col(LOG_INDEX).eq(val(2)))
            .execute()
            .expect("a purge deleted the row");
        tx.commit().expect("commit");
        use crate::storage::bundle_fs::BundleFs as _;
        // A file with no row, a file above the last applied index, a write that a crash left
        // incomplete, and a file that is not ours.
        fs.write_atomic("3.bundle", b"no row").expect("write");
        fs.write_atomic("9.bundle", b"not applied yet")
            .expect("write");
        fs.write_atomic("4.bundle.tmp", b"half").expect("write");
        fs.write_atomic("notes.txt", b"not ours").expect("write");

        assert_eq!(collect_now(&db, Some(5)).await, 4);

        let mut names = fs.list().expect("list");
        names.sort();
        assert_eq!(names, ["1.bundle", "notes.txt"]);
        assert_eq!(
            collect_now(&db, None).await,
            1,
            "a member that has applied nothing needs no bundle file"
        );
    }

    #[tokio::test]
    async fn a_hot_file_left_behind_by_an_archive_step_is_collected() {
        let (db, _dir) = open(Some(AFTER));
        put_old(&db, 1, "a").await;
        run_now(&db).await;
        // The crash after the commit and before the unlink, or a pin that deferred it.
        db.bundles().write(1, b"left behind").expect("write");

        assert_eq!(collect_now(&db, Some(5)).await, 1);

        let conn = db.read().await.expect("read");
        assert_eq!(hot_row_bytes(&conn, 1), None);
        assert_eq!(
            resolve_bundle_bytes(&conn, 1).expect("resolve"),
            Some(body_of("a"))
        );
    }

    /// A checkpoint install writes the staged bundles as hot files. A purge that an old file of the
    /// same log index had recorded must not overwrite the new file.
    #[tokio::test]
    async fn a_checkpoint_install_writes_fresh_files_and_forgets_old_hot_scrubs() {
        let (db, _dir) = open(None);
        put_old(&db, 1, "a").await;
        let tx = db.begin().await.expect("begin");
        shred(&tx, 1, &[(0, 3)]).expect("purge the old file");
        insert_bundle(
            &tx,
            STAGING_BUNDLES_TABLE,
            BundleRow {
                log_index: 1,
                bytes: body_of("a"),
                unstored: None,
            },
        )
        .expect("stage");

        event_store::replace_all_from_staging(&tx).expect("install");
        tx.commit().expect("commit");

        assert_eq!(sweep_now(&db).await, 0);
        let conn = db.read().await.expect("read");
        assert_eq!(conn.bundles().read(1).expect("file"), body_of("a"));
        assert!(event_store::bundle_exists(&conn, 1).expect("row"));
        assert_eq!(
            event_store::count(&conn, PENDING_SCRUB_TABLE).expect("count"),
            0
        );
    }

    async fn record(db: &Handle, log_index: u64, ranges: &[(usize, usize)]) {
        let tx = db.begin().await.expect("begin");
        record_shreds(&tx, log_index, ranges).expect("record");
        tx.commit().expect("commit");
    }

    /// [`record`], against an archive file: the bundle is indexed to one while the ranges are
    /// recorded.
    async fn record_archived(db: &Handle, log_index: u64, ranges: &[(usize, usize)]) {
        let tx = db.begin().await.expect("begin");
        tx.insert_into(ES_ARCHIVE_INDEX)
            .columns([LOG_INDEX, FILE])
            .values([val(log_index as i64), val("archive-1-9.bundles")])
            .execute()
            .expect("index");
        record_shreds(&tx, log_index, ranges).expect("record");
        tx.delete()
            .from(ES_ARCHIVE_INDEX)
            .where_(col(LOG_INDEX).eq(val(log_index as i64)))
            .execute()
            .expect("unindex");
        tx.commit().expect("commit");
    }

    async fn page(
        db: &Handle,
        after: Option<PendingScrubCursor>,
        length: Option<u64>,
    ) -> PendingScrub {
        let conn = db.read().await.expect("read");
        read_pending_scrub(&conn, after, length).expect("pending scrub")
    }

    /// `(log_index, start)` of each row of `page`.
    fn positions(page: &PendingScrub) -> Vec<(u64, u64)> {
        page.rows
            .iter()
            .map(|row| (row.log_index, row.start))
            .collect()
    }

    #[tokio::test]
    async fn an_empty_table_owes_nothing() {
        let (db, _dir) = open(None);
        assert_eq!(
            page(&db, None, None).await,
            PendingScrub {
                total_rows: 0,
                bytes_owed: 0,
                rows: Vec::new(),
                next: None,
            }
        );
    }

    /// Totals cover the whole table whatever the page holds. Pages run oldest log index first, and
    /// a row recorded twice is two rows. A page that ends between two rows of one log index is
    /// followed by the rest of them.
    #[tokio::test]
    async fn pages_of_pending_scrubs_cover_every_row_once_under_whole_table_totals() {
        let (db, _dir) = open(None);
        record(&db, 3, &[(0, 1)]).await;
        record_archived(&db, 2, &[(5, 9)]).await;
        record(&db, 2, &[(0, 2), (0, 2)]).await;
        record(&db, 1, &[(10, 17)]).await;

        let mut after = None;
        let mut seen = Vec::new();
        for expected_len in [2, 2, 1] {
            let got = page(&db, after, Some(2)).await;
            assert_eq!((got.total_rows, got.bytes_owed), (5, 16));
            assert_eq!(got.rows.len(), expected_len);
            seen.extend(positions(&got));
            after = got.next;
        }
        assert_eq!(after, None);
        assert_eq!(seen, [(1, 10), (2, 5), (2, 0), (2, 0), (3, 0)]);

        let none = page(&db, None, Some(0)).await;
        assert_eq!((none.total_rows, none.rows.len(), none.next), (5, 0, None));
        let all = page(&db, None, Some(u64::MAX)).await;
        assert_eq!((all.rows.len(), all.next), (5, None));
    }

    /// The sweep deletes rows between pages. The cursor still finds the next row, even when the
    /// row it marks is gone, and no row is skipped.
    #[tokio::test]
    async fn a_delete_between_pages_skips_no_row() {
        let (db, _dir) = open(None);
        for log_index in 1..=6 {
            record(&db, log_index, &[(0, 1)]).await;
        }
        let first = page(&db, None, Some(2)).await;
        assert_eq!(positions(&first), [(1, 0), (2, 0)]);
        let next = first.next.expect("more rows");

        let tx = db.begin().await.expect("begin");
        tx.delete()
            .from(ES_PENDING_SCRUB)
            .where_(col(LOG_INDEX).le(val(3)))
            .execute()
            .expect("delete");
        tx.commit().expect("commit");

        let second = page(&db, Some(next), Some(2)).await;
        assert_eq!(second.total_rows, 3);
        assert_eq!(positions(&second), [(4, 0), (5, 0)]);
    }

    #[tokio::test]
    async fn a_page_holds_fifty_rows_by_default() {
        let (db, _dir) = open(None);
        let ranges: Vec<(usize, usize)> = (0..51).map(|i| (i, i + 1)).collect();
        record(&db, 1, &ranges).await;

        let first = page(&db, None, None).await;
        assert_eq!(first.rows.len(), 50);
        let rest = page(&db, first.next, None).await;
        assert_eq!(positions(&rest), [(1, 50)]);
        assert_eq!(rest.next, None);
    }

    /// Only a row in the hot file of a pinned bundle is reported as deferred by a pin.
    #[tokio::test]
    async fn only_hot_rows_of_a_pinned_bundle_are_pinned() {
        let (db, _dir) = open(None);
        record(&db, 1, &[(0, 1)]).await;
        record_archived(&db, 1, &[(1, 2)]).await;
        record(&db, 2, &[(0, 1)]).await;
        let flags = |got: PendingScrub| got.rows.iter().map(|row| row.pinned).collect::<Vec<_>>();

        let pin = db.bundles().pin([1]);
        assert_eq!(flags(page(&db, None, None).await), [true, false, false]);
        drop(pin);
        assert_eq!(flags(page(&db, None, None).await), [false, false, false]);
    }

    /// The totals read every row, so a bad row is an error even when the page holds no rows.
    #[tokio::test]
    async fn a_bad_row_is_an_error_that_names_its_log_index() {
        for (start, end) in [(5i64, 4i64), (-1, 4)] {
            let (db, _dir) = open(None);
            // The page reads only this row, so only the totals can reject the bad one.
            record(&db, 1, &[(0, 1)]).await;
            let tx = db.begin().await.expect("begin");
            tx.insert_into(ES_PENDING_SCRUB)
                .columns([LOG_INDEX, FILE, RANGE_START, RANGE_END])
                .values([
                    val(7),
                    val(bundle_files::file_name(7)),
                    val(start),
                    val(end),
                ])
                .execute()
                .expect("insert");
            tx.commit().expect("commit");

            let conn = db.read().await.expect("read");
            let error = read_pending_scrub(&conn, None, Some(0)).expect_err("bad row");
            assert!(error.to_string().contains("log index 7:"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_report_serializes_with_its_cursor_as_a_string() {
        let (db, _dir) = open(None);
        record(&db, 1, &[(0, 2), (3, 7)]).await;

        let got = serde_json::to_value(page(&db, None, Some(1)).await).expect("serialize");
        let next = got["next"].as_str().expect("next is a string").to_string();
        assert_eq!(
            got,
            serde_json::json!({
                "total_rows": 2,
                "bytes_owed": 6,
                "rows": [{
                    "log_index": 1,
                    "file": bundle_files::file_name(1),
                    "start": 0,
                    "end": 2,
                    "pinned": false,
                }],
                "next": next,
            })
        );

        let after = next.parse().expect("cursor");
        let rest = page(&db, Some(after), Some(1)).await;
        assert_eq!(positions(&rest), [(1, 3)]);
        assert_eq!(rest.next, None);
    }

    #[test]
    fn a_cursor_reads_back_from_its_text() {
        let cursor = PendingScrubCursor {
            log_index: 7,
            rowid: 12,
        };
        assert_eq!(cursor.to_string().parse(), Ok(cursor));
        for bad in ["", "7", "7:", ":12", "a:1", "7:12:3"] {
            assert!(bad.parse::<PendingScrubCursor>().is_err(), "{bad:?}");
        }
    }
}
