//! The hot tier of bundle storage: one file per bundle, named by log index
//! (`docs/adr/0029-hot-bundle-bytes-live-in-files.md`).
//!
//! A [`BundleStore`] is a group's [`BundleFs`] and the in-memory pin counts of its files. It is
//! per member and never replicated, like the archive of ADR 0027.
//!
//! # Pins
//!
//! A checkpoint streams bundle bytes from files while `apply()` and the sweeps keep running. It
//! pins the files of its snapshot, bundle files and pack files ([`BundleStore::pin_names`]), and
//! releases them when it ends ([`PinGuard`]). A pinned file is neither unlinked nor scrubbed, so the stream never
//! sees a file vanish or a live event's range overwritten; the sweep that skips it picks it up
//! after the release. The counts are in memory because a pin matters only while a stream runs and
//! a crash ends every stream, so a stored count could only go stale.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use turso_core::LimboError;

use crate::storage::bundle_fs::{BundleFs, MemoryFs};
use crate::storage::event_store::SHRED_BYTE;

/// The suffix of a hot bundle file's name.
const SUFFIX: &str = ".bundle";

/// The name of the hot file that holds the bundle at `log_index`.
pub fn file_name(log_index: u64) -> String {
    format!("{log_index}{SUFFIX}")
}

/// The log index a hot file name carries, if it is one.
pub fn parse_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(SUFFIX)?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// A storage error for `what`.
pub fn fs_error(what: impl std::fmt::Display, e: io::Error) -> LimboError {
    LimboError::InternalError(format!("bundle file: {what}: {e}"))
}

/// A group's hot bundle files and their pins.
pub struct BundleStore {
    fs: Arc<dyn BundleFs>,
    /// Pin counts by file name.
    pins: Mutex<HashMap<String, u32>>,
}

impl BundleStore {
    pub fn new(fs: Arc<dyn BundleFs>) -> Self {
        Self {
            fs,
            pins: Mutex::new(HashMap::new()),
        }
    }

    /// A store whose files are in memory, for a member whose db is too.
    pub fn in_memory() -> Self {
        Self::new(Arc::new(MemoryFs::new()))
    }

    fn pins(&self) -> std::sync::MutexGuard<'_, HashMap<String, u32>> {
        self.pins.lock().expect("a pin map is never left locked")
    }

    /// Write the bundle at `log_index`: the bytes are durable, under their final name, when this
    /// returns. A file already at that name is replaced, so writing the same entry again (a
    /// replay after a crash that lost the transaction) is harmless.
    pub fn write(&self, log_index: u64, bytes: &[u8]) -> Result<(), LimboError> {
        self.fs
            .write_atomic(&file_name(log_index), bytes)
            .map_err(|e| fs_error(format!("writing bundle {log_index}"), e))
    }

    /// The whole file of the bundle at `log_index`.
    pub fn read(&self, log_index: u64) -> Result<Vec<u8>, LimboError> {
        self.fs
            .read(&file_name(log_index))
            .map_err(|e| fs_error(format!("reading bundle {log_index}"), e))
    }

    /// Bytes `start..end` of the bundle at `log_index`.
    pub fn read_range(
        &self,
        log_index: u64,
        start: usize,
        end: usize,
    ) -> Result<Vec<u8>, LimboError> {
        self.fs
            .read_range(
                &file_name(log_index),
                start as u64,
                end.saturating_sub(start) as u64,
            )
            .map_err(|e| fs_error(format!("reading bundle {log_index} ({start}..{end})"), e))
    }

    /// Overwrite `ranges` of the bundle at `log_index` with [`SHRED_BYTE`], clamped to the file.
    /// [`io::ErrorKind::NotFound`] if there is no file. Scrubbing a range again changes nothing.
    pub fn scrub(&self, log_index: u64, ranges: &[(usize, usize)]) -> io::Result<()> {
        self.scrub_name(&file_name(log_index), ranges)
    }

    /// [`Self::scrub`] for the file `name`, such as a pack file.
    pub fn scrub_name(&self, name: &str, ranges: &[(usize, usize)]) -> io::Result<()> {
        let len = self.fs.len(name)?;
        for &(start, end) in ranges {
            let end = (end as u64).min(len);
            let start = start as u64;
            if start < end {
                self.fs
                    .write_range(name, start, &vec![SHRED_BYTE; (end - start) as usize])?;
            }
        }
        Ok(())
    }

    /// Write the file `name`, durable under that name when this returns.
    pub fn write_name(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.fs.write_atomic(name, bytes)
    }

    /// `len` bytes from `start` of the file `name`.
    pub fn read_name_range(&self, name: &str, start: u64, len: u64) -> io::Result<Vec<u8>> {
        self.fs.read_range(name, start, len)
    }

    /// The length of the file `name`.
    pub fn len_name(&self, name: &str) -> io::Result<u64> {
        self.fs.len(name)
    }

    /// The names of every file in the store, including incomplete writes.
    pub fn names(&self) -> io::Result<Vec<String>> {
        self.fs.list()
    }

    /// Remove the file `name`, whatever it is, unless it is pinned. Returns whether the file is
    /// gone: a file that was already missing counts, a pinned file does not.
    pub fn unlink_name(&self, name: &str) -> io::Result<bool> {
        let pins = self.pins();
        if pins.contains_key(name) {
            return Ok(false);
        }
        match self.fs.unlink(name) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(e) => Err(e),
        }
    }

    /// Remove the file of the bundle at `log_index` unless it is pinned; see [`Self::unlink_name`].
    pub fn unlink(&self, log_index: u64) -> io::Result<bool> {
        self.unlink_name(&file_name(log_index))
    }

    /// Is some checkpoint streaming the bundle at `log_index`?
    pub fn is_pinned(&self, log_index: u64) -> bool {
        self.is_pinned_name(&file_name(log_index))
    }

    /// Is some checkpoint streaming from the file `name`?
    pub fn is_pinned_name(&self, name: &str) -> bool {
        self.pins().contains_key(name)
    }

    /// Pin the hot file of each of `log_indexes` until the returned guard drops.
    pub fn pin(self: &Arc<Self>, log_indexes: impl IntoIterator<Item = u64>) -> PinGuard {
        self.pin_names(log_indexes.into_iter().map(file_name))
    }

    /// Pin each of the files `names` until the returned guard drops.
    pub fn pin_names(self: &Arc<Self>, names: impl IntoIterator<Item = String>) -> PinGuard {
        let names: Vec<String> = names.into_iter().collect();
        let mut pins = self.pins();
        for name in &names {
            *pins.entry(name.clone()).or_insert(0) += 1;
        }
        drop(pins);
        PinGuard {
            store: self.clone(),
            names,
        }
    }
}

impl std::fmt::Debug for BundleStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BundleStore").finish_non_exhaustive()
    }
}

/// Pins held by one checkpoint stream, released when it drops.
#[derive(Debug)]
pub struct PinGuard {
    store: Arc<BundleStore>,
    names: Vec<String>,
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let mut pins = self.store.pins();
        for name in &self.names {
            if let Some(count) = pins.get_mut(name) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(name);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Arc<BundleStore> {
        Arc::new(BundleStore::in_memory())
    }

    #[test]
    fn a_file_is_named_by_its_log_index() {
        assert_eq!(file_name(42), "42.bundle");
        assert_eq!(parse_file_name("42.bundle"), Some(42));
        assert_eq!(parse_file_name("42.bundle.tmp"), None);
        assert_eq!(parse_file_name("archive-1-2.bundles"), None);
        assert_eq!(parse_file_name(".bundle"), None);
        assert_eq!(parse_file_name("-1.bundle"), None);
    }

    #[test]
    fn writing_an_entry_again_replaces_its_file() {
        let store = store();
        store.write(7, b"first").expect("write");
        store.write(7, b"first").expect("replay");
        assert_eq!(store.read(7).expect("read"), b"first");
        assert_eq!(store.names().expect("names"), ["7.bundle"]);
    }

    #[test]
    fn scrubbing_a_range_is_idempotent_and_clamped() {
        let store = store();
        store.write(1, b"abcdefgh").expect("write");
        store.scrub(1, &[(2, 4), (6, 100)]).expect("scrub");
        store.scrub(1, &[(2, 4), (6, 100)]).expect("scrub again");
        assert_eq!(store.read(1).expect("read"), b"abUUefUU");
    }

    #[test]
    fn a_pin_defers_the_unlink_until_it_is_released() {
        let store = store();
        store.write(3, b"bytes").expect("write");
        store.write(4, b"bytes").expect("write");
        let first = store.pin([3]);
        let second = store.pin([3]);
        assert!(store.is_pinned(3));
        assert!(!store.is_pinned(4));

        assert!(!store.unlink(3).expect("pinned"), "a pinned file stays");
        assert!(store.unlink(4).expect("unpinned"));

        drop(first);
        assert!(store.is_pinned(3), "a second pin still holds it");
        assert!(!store.unlink(3).expect("pinned"));
        drop(second);
        assert!(!store.is_pinned(3));
        assert!(store.unlink(3).expect("released"));
        assert!(store.names().expect("names").is_empty());
    }

    #[test]
    fn unlinking_a_missing_file_counts_as_done() {
        assert!(store().unlink(9).expect("missing"));
    }
}
