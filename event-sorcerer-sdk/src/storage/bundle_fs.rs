//! The `fs` of a group's storage: the operations that hot bundle files need and `turso_core::IO`
//! does not offer (`docs/adr/0028-hot-bundle-bytes-live-in-files.md`).
//!
//! It is a flat namespace of files, so a name never holds a separator. Like the group db's `io`
//! and `name`, it is per member and never replicated: members may keep their bundle files on
//! different media.
//!
//! The SDK makes no directories. [`PosixFs`] is given one that exists, as [`ArchiveSettings`]
//! is.
//!
//! [`ArchiveSettings`]: crate::storage::ArchiveSettings

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::PathBuf;
use std::sync::Mutex;

/// The suffix of the name under which [`BundleFs::write_atomic`] writes a file before it renames
/// it into place. A file that still has it after a crash is an incomplete write.
pub const TEMP_SUFFIX: &str = ".tmp";

/// A flat directory of files, with the operations that bundle storage needs.
pub trait BundleFs: Send + Sync {
    /// Write `bytes` as the file `name`, so that a reader and a crash see either the old file
    /// (or none) or the whole new one. [`PosixFs`] writes `name` plus [`TEMP_SUFFIX`], syncs it,
    /// renames it into place, and syncs the directory. A file that exists is replaced.
    fn write_atomic(&self, name: &str, bytes: &[u8]) -> io::Result<()>;

    /// The whole file.
    fn read(&self, name: &str) -> io::Result<Vec<u8>>;

    /// `len` bytes from `start`. A range that runs past the end of the file is an
    /// [`io::ErrorKind::UnexpectedEof`] error.
    fn read_range(&self, name: &str, start: u64, len: u64) -> io::Result<Vec<u8>>;

    /// Overwrite the file in place from `start`, and make the write durable. The range must lie
    /// within the file.
    fn write_range(&self, name: &str, start: u64, bytes: &[u8]) -> io::Result<()>;

    /// The file's length.
    fn len(&self, name: &str) -> io::Result<u64>;

    /// Remove the file. [`io::ErrorKind::NotFound`] if there is none.
    fn unlink(&self, name: &str) -> io::Result<()>;

    /// Every file name, in no particular order, including incomplete writes.
    fn list(&self) -> io::Result<Vec<String>>;
}

/// Files in one directory of the local file system.
#[derive(Clone, Debug)]
pub struct PosixFs {
    dir: PathBuf,
}

impl PosixFs {
    /// Files in `dir`, which must exist.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

impl BundleFs for PosixFs {
    fn write_atomic(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let tmp = self.dir.join(format!("{name}{TEMP_SUFFIX}"));
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, self.dir.join(name))?;
        File::open(&self.dir)?.sync_all()
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.dir.join(name))
    }

    fn read_range(&self, name: &str, start: u64, len: u64) -> io::Result<Vec<u8>> {
        let mut file = File::open(self.dir.join(name))?;
        file.seek(SeekFrom::Start(start))?;
        let mut bytes = vec![0u8; len as usize];
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn write_range(&self, name: &str, start: u64, bytes: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join(name))?;
        let file_len = file.metadata()?.len();
        let within = start
            .checked_add(bytes.len() as u64)
            .is_some_and(|end| end <= file_len);
        if !within {
            return Err(past_the_end(name));
        }
        file.seek(SeekFrom::Start(start))?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        Ok(std::fs::metadata(self.dir.join(name))?.len())
    }

    fn unlink(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.dir.join(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                if let Some(name) = entry.file_name().to_str() {
                    names.push(name.to_string());
                }
            }
        }
        Ok(names)
    }
}

/// Files in memory, for tests and for a member whose db is in memory too. Nothing survives the
/// process.
#[derive(Debug, Default)]
pub struct MemoryFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl MemoryFs {
    pub fn new() -> Self {
        Self::default()
    }

    fn files(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Vec<u8>>> {
        self.files.lock().expect("a file map is never left locked")
    }
}

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("no file {name}"))
}

fn past_the_end(name: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        format!("a range runs past the end of {name}"),
    )
}

impl BundleFs for MemoryFs {
    fn write_atomic(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.files().insert(name.to_string(), bytes.to_vec());
        Ok(())
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        self.files()
            .get(name)
            .cloned()
            .ok_or_else(|| not_found(name))
    }

    fn read_range(&self, name: &str, start: u64, len: u64) -> io::Result<Vec<u8>> {
        let files = self.files();
        let file = files.get(name).ok_or_else(|| not_found(name))?;
        let end = start.checked_add(len).ok_or_else(|| past_the_end(name))?;
        file.get(start as usize..end as usize)
            .map(<[u8]>::to_vec)
            .ok_or_else(|| past_the_end(name))
    }

    fn write_range(&self, name: &str, start: u64, bytes: &[u8]) -> io::Result<()> {
        let mut files = self.files();
        let file = files.get_mut(name).ok_or_else(|| not_found(name))?;
        let end = start
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| past_the_end(name))?;
        file.get_mut(start as usize..end as usize)
            .ok_or_else(|| past_the_end(name))?
            .copy_from_slice(bytes);
        Ok(())
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        self.files()
            .get(name)
            .map(|file| file.len() as u64)
            .ok_or_else(|| not_found(name))
    }

    fn unlink(&self, name: &str) -> io::Result<()> {
        self.files()
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| not_found(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files().keys().cloned().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The contract both implementations keep.
    fn exercise(fs: &dyn BundleFs) {
        assert!(fs.list().expect("list").is_empty());
        fs.write_atomic("a", b"hello world").expect("write");
        assert_eq!(fs.read("a").expect("read"), b"hello world");
        assert_eq!(fs.len("a").expect("len"), 11);
        assert_eq!(fs.read_range("a", 6, 5).expect("range"), b"world");

        fs.write_range("a", 0, b"HE").expect("overwrite");
        assert_eq!(fs.read("a").expect("read"), b"HEllo world");

        fs.write_atomic("a", b"new").expect("replace");
        assert_eq!(fs.read("a").expect("read"), b"new");

        let past = fs.read_range("a", 1, 9).expect_err("past the end");
        assert_eq!(past.kind(), io::ErrorKind::UnexpectedEof);
        let past = fs.write_range("a", 2, b"xyz").expect_err("past the end");
        assert_eq!(past.kind(), io::ErrorKind::UnexpectedEof);

        fs.write_atomic("b", b"").expect("empty file");
        let mut names = fs.list().expect("list");
        names.sort();
        assert_eq!(names, ["a", "b"]);

        fs.unlink("a").expect("unlink");
        assert_eq!(
            fs.unlink("a").expect_err("gone").kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.read("a").expect_err("gone").kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.write_range("a", 0, b"x").expect_err("gone").kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(fs.list().expect("list"), ["b"]);
    }

    #[test]
    fn the_in_memory_fs_keeps_the_contract() {
        exercise(&MemoryFs::new());
    }

    #[test]
    fn the_posix_fs_keeps_the_contract() {
        let dir = tempfile::tempdir().expect("tempdir");
        exercise(&PosixFs::new(dir.path()));
    }

    #[test]
    fn the_posix_fs_leaves_no_temporary_file_behind() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fs = PosixFs::new(dir.path());
        fs.write_atomic("a", b"bytes").expect("write");
        assert_eq!(fs.list().expect("list"), ["a"]);
    }

    #[test]
    fn the_posix_fs_lists_an_incomplete_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(format!("a{TEMP_SUFFIX}")), b"half").expect("write");
        let fs = PosixFs::new(dir.path());
        assert_eq!(fs.list().expect("list"), [format!("a{TEMP_SUFFIX}")]);
    }
}
