//! Claim: `LimboError::CheckpointFailed` from `COMMIT` means the commit happened.
//! Turso raises it only for an IO error in the auto-checkpoint that runs after a
//! durable WAL commit, the connection is back in autocommit, and the committed row
//! is there after a reopen.
//!
//! `Tx::commit` in `event-sorcerer-sdk/src/storage/turso_db.rs` depends on this
//! claim: it reports `CheckpointFailed` as a successful commit, and poisons the
//! handle only if a transaction is still open afterwards. If turso ever raises it for
//! a commit that did not land, or leaves the connection inside the transaction, that
//! handling is wrong.
//!
//! **Green at the pinned `ff6103c3`**: `COMMIT` returns `CheckpointFailed`, and the
//! rest of the claim holds.
//!
//! How turso gets there, as read at `4769a4b`; every line number in this paragraph
//! and the next two is from `4769a4b`. `Pager::commit_wal` (`core/storage/pager.rs`)
//! writes the frames to `{name}-wal` (`WaitWrites`, 4286), fsyncs it under the
//! default `SyncMode::Full` (`WaitSync`, 4328; the default is set at
//! `turso@4769a4b:core/lib.rs:2321`), publishes the frames (`WalCommitDone`, 4385),
//! and only then marks the commit for `AutoCheckpoint` (4394-4397). That happens when
//! the WAL holds more than 1000 unbackfilled frames (`should_checkpoint`,
//! `turso@4769a4b:core/storage/wal.rs:3852`; the threshold is fixed at 4620 and no
//! pragma changes it). `Pager::commit_tx` releases the WAL write lock (3123) before it
//! runs that checkpoint (3091). An IO error that the checkpoint yields back to the
//! VDBE is wrapped as `CheckpointFailed` because `pager.is_checkpointing()`
//! (`turso@4769a4b:core/vdbe/mod.rs:1738-1752`).
//!
//! History: the main test was red at `4769a4b`. The comment there says that
//! `abort()` will not roll back, but it does try: `COMMIT`'s program can autocommit,
//! so the `TxnCleanup::None` arm called `rollback_current_txn`
//! (`turso@4769a4b:core/vdbe/mod.rs:2750-2755`). `Pager::rollback_tx` still saw a
//! `Write` transaction and called `wal.end_write_tx()` a second time
//! (`turso@4769a4b:core/storage/pager.rs:3166`), and the `turso_assert!` in
//! `WalFile::end_write_tx` (`turso@4769a4b:core/storage/wal.rs:3367`, always on)
//! panicked. So at `4769a4b`, `COMMIT` never returned `CheckpointFailed`, and the
//! caller got a panic. The commit was durable all the same: the reopen found the row.
//!
//! Only an IO that reports the write error through its completion gets
//! `CheckpointFailed`, or the panic at `4769a4b`. That means io_uring or a
//! host-supplied IO.
//! Unix `PlatformIO` returns `pwrite`/`pwritev`/`fsync` errors directly
//! (`turso@4769a4b:core/io/unix.rs:372,442,483`). The checkpoint then fails with
//! `Err`, `commit_tx` logs and discards that error
//! (`turso@4769a4b:core/storage/pager.rs:3100-3106`), and `COMMIT` returns `Ok`.
//! The second test pins that, and it is green.
//!
//! The fault is injected by [`FaultyIo`], a `PlatformIO` wrapper whose files fail
//! writes and fsyncs to one target file once armed. Only a checkpoint writes the main
//! db file, so failing it leaves the WAL commit untouched, and the control fails the
//! WAL instead. The orphan-WAL policy is event-sorcerer's `Discard`; it replays here
//! because the db file is never 0 bytes.

use std::any::Any;
use std::io::ErrorKind;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use turso_conformance::Scratch;
use turso_core::io::{FileId, FileSyncType, SharedWalLockKind, SharedWalMappedRegion};
use turso_core::{
    Buffer, Clock, Completion, CompletionError, Database, DatabaseOpts, EmptyDb, File, LimboError,
    MemoryIO, MonotonicInstant, OpenFlags, OrphanWalPolicy, ReadOnlyOrphanWal, WallClockInstant,
    IO,
};

type Conn = Arc<turso_core::Connection>;
type Result<T> = turso_core::Result<T>;

const EVENT_SORCERER: OrphanWalPolicy = OrphanWalPolicy::Discard {
    empty: EmptyDb::ZeroBytes,
    read_only: ReadOnlyOrphanWal::Ignore,
};

/// Large enough that the marker's transaction alone takes the WAL past turso's
/// fixed 1000-frame auto-checkpoint threshold: about 1200 overflow pages at the
/// default 4096-byte page size.
const PAST_THE_CHECKPOINT_THRESHOLD: usize = 5_000_000;
/// Far below it, so the commit does not checkpoint.
const BELOW_THE_CHECKPOINT_THRESHOLD: usize = 10;

/// Which file the armed fault fails.
#[derive(Clone, Copy, Debug)]
enum Target {
    /// The main db file, which only a checkpoint writes.
    Db,
    /// `{name}-wal`, which every commit writes.
    Wal,
}

/// How the injected error reaches turso.
#[derive(Clone, Copy, Debug)]
enum Delivery {
    /// Through the completion, as io_uring or an asynchronous host IO reports it.
    Completion,
    /// As the call's `Err`, as unix `PlatformIO` reports it.
    Return,
}

struct Fault {
    target: Target,
    delivery: Delivery,
    armed: AtomicBool,
    fired: AtomicUsize,
}

impl Fault {
    fn new(target: Target, delivery: Delivery) -> Arc<Self> {
        Arc::new(Self {
            target,
            delivery,
            armed: AtomicBool::new(false),
            fired: AtomicUsize::new(0),
        })
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn fired(&self) -> usize {
        self.fired.load(Ordering::SeqCst)
    }

    fn targets(&self, path: &str) -> bool {
        match self.target {
            Target::Db => path.ends_with(".db"),
            Target::Wal => path.ends_with(".db-wal"),
        }
    }

    fn fail(&self, c: Completion, op: &'static str) -> Result<Completion> {
        self.fired.fetch_add(1, Ordering::SeqCst);
        let err = CompletionError::IOError(ErrorKind::Other, op);
        match self.delivery {
            Delivery::Completion => {
                c.error(err);
                Ok(c)
            }
            Delivery::Return => Err(LimboError::CompletionError(err)),
        }
    }
}

/// `PlatformIO`, except that the files [`Fault`] targets fail writes and fsyncs
/// once it is armed. Everything else delegates.
struct FaultyIo {
    inner: Arc<dyn IO>,
    fault: Arc<Fault>,
}

impl FaultyIo {
    fn wrap(&self, path: &str, inner: Arc<dyn File>) -> Arc<dyn File> {
        Arc::new(FaultyFile {
            inner,
            fault: self.fault.targets(path).then(|| self.fault.clone()),
        })
    }
}

impl Clock for FaultyIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for FaultyIo {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> Result<Arc<dyn File>> {
        Ok(self.wrap(path, self.inner.open_file(path, flags, direct)?))
    }

    fn open_shared_wal_file(&self, path: &str) -> Result<Arc<dyn File>> {
        Ok(self.wrap(path, self.inner.open_shared_wal_file(path)?))
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        self.inner.remove_file(path)
    }

    fn sync_parent_dir(&self, path: &str, c: Completion) -> Result<Completion> {
        self.inner.sync_parent_dir(path, c)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }

    fn step(&self) -> Result<()> {
        self.inner.step()
    }

    fn cancel(&self, c: &[Completion]) -> Result<()> {
        self.inner.cancel(c)
    }

    fn drain_completions(&self, completions: &[Completion]) -> Result<()> {
        self.inner.drain_completions(completions)
    }

    fn wait_for_completion(&self, c: Completion) -> Result<()> {
        self.inner.wait_for_completion(c)
    }

    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }

    fn get_memory_io(&self) -> Arc<MemoryIO> {
        self.inner.get_memory_io()
    }

    fn register_fixed_buffer(&self, ptr: NonNull<u8>, len: usize) -> Result<u32> {
        self.inner.register_fixed_buffer(ptr, len)
    }

    fn yield_now(&self) {
        self.inner.yield_now()
    }

    fn sleep(&self, duration: std::time::Duration) {
        self.inner.sleep(duration)
    }

    fn file_id(&self, path: &str) -> Result<FileId> {
        self.inner.file_id(path)
    }
}

struct FaultyFile {
    inner: Arc<dyn File>,
    /// Set only on the file the fault targets.
    fault: Option<Arc<Fault>>,
}

impl FaultyFile {
    fn armed(&self) -> Option<&Fault> {
        self.fault
            .as_deref()
            .filter(|f| f.armed.load(Ordering::SeqCst))
    }
}

impl File for FaultyFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        self.inner.lock_file(exclusive)
    }

    fn unlock_file(&self) -> Result<()> {
        self.inner.unlock_file()
    }

    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        self.inner.pread(pos, c)
    }

    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
        match self.armed() {
            Some(fault) => fault.fail(c, "injected pwrite"),
            None => self.inner.pwrite(pos, buffer, c),
        }
    }

    fn pwritev(&self, pos: u64, buffers: Vec<Arc<Buffer>>, c: Completion) -> Result<Completion> {
        match self.armed() {
            Some(fault) => fault.fail(c, "injected pwritev"),
            None => self.inner.pwritev(pos, buffers, c),
        }
    }

    fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
        match self.armed() {
            Some(fault) => fault.fail(c, "injected sync"),
            None => self.inner.sync(c, sync_type),
        }
    }

    fn size(&self) -> Result<u64> {
        self.inner.size()
    }

    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        self.inner.truncate(len, c)
    }

    fn has_hole(&self, pos: usize, len: usize) -> Result<bool> {
        self.inner.has_hole(pos, len)
    }

    fn punch_hole(&self, pos: usize, len: usize) -> Result<()> {
        self.inner.punch_hole(pos, len)
    }

    fn shared_wal_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<()> {
        self.inner.shared_wal_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_try_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<bool> {
        self.inner.shared_wal_try_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_unlock_byte(&self, offset: u64, kind: SharedWalLockKind) -> Result<()> {
        self.inner.shared_wal_unlock_byte(offset, kind)
    }

    fn shared_wal_set_len(&self, len: u64) -> Result<()> {
        self.inner.shared_wal_set_len(len)
    }

    fn shared_wal_map(&self, offset: u64, len: usize) -> Result<Box<dyn SharedWalMappedRegion>> {
        self.inner.shared_wal_map(offset, len)
    }
}

fn platform_io() -> Arc<dyn IO> {
    Arc::new(turso_core::PlatformIO::new().expect("io"))
}

fn open(io: Arc<dyn IO>, path: &str) -> Arc<Database> {
    Database::open(
        io,
        path,
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect))
            .db_opts(DatabaseOpts::new().with_orphan_wal_policy(EVENT_SORCERER)),
    )
    .expect("open")
}

/// What `COMMIT` did with the fault armed.
enum Outcome {
    Committed,
    Failed(LimboError),
    Panicked(String),
}

/// What the probe saw, up to and including a reopen from disk.
struct Probe {
    outcome: Outcome,
    /// `get_auto_commit()` straight after the `COMMIT`; meaningless if it panicked.
    auto_commit: bool,
    fired: usize,
    /// Whether the main db file changed under the fault: if it did, a checkpoint
    /// wrote it and the reopen is not reading the row from the WAL.
    db_file_changed: bool,
    markers_after_reopen: i64,
}

/// Commits a marker row with the fault armed, then reopens from disk and counts it.
fn probe(tag: &str, target: Target, delivery: Delivery, blob: usize) -> Probe {
    let scratch = Scratch::new(tag);
    let path = scratch.db_path().to_str().expect("utf8").to_string();
    let fault = Fault::new(target, delivery);
    let io: Arc<dyn IO> = Arc::new(FaultyIo {
        inner: platform_io(),
        fault: fault.clone(),
    });

    let db = open(io, &path);
    let conn = db.connect().expect("connect");
    conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v BLOB)")
        .expect("create table");
    // Empties the WAL, so the marker's transaction alone decides whether the
    // commit crosses the checkpoint threshold.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("checkpoint before arming");
    let db_len = db_file_len(&path);
    assert!(
        db_len > 0,
        "the db file is empty, so Discard would drop its WAL"
    );

    fault.arm();
    conn.execute("BEGIN").expect("begin");
    conn.execute(format!(
        "INSERT INTO t (k, v) VALUES (1, randomblob({blob}))"
    ))
    .expect("insert the marker");
    let outcome = match catch_unwind(AssertUnwindSafe(|| conn.execute("COMMIT"))) {
        Ok(Ok(())) => Outcome::Committed,
        Ok(Err(e)) => Outcome::Failed(e),
        Err(panic) => Outcome::Panicked(panic_message(panic)),
    };
    let auto_commit = conn.get_auto_commit();
    let db_file_changed = db_file_len(&path) != db_len;

    // Turso's process-wide registry hands a still-live `Database` back for the same
    // file (`turso@4769a4b:core/lib.rs:1267-1269`), and that would answer from its own
    // pager, not from disk. It holds only a `Weak`, so once the last strong ref is gone the
    // reopen builds a new `Database` from the files. Dropping is closer to a restart
    // than `open_with_flags_bypass_registry`, which would also need its own
    // `DatabaseStorage`.
    drop(conn);
    assert_eq!(
        Arc::strong_count(&db),
        1,
        "something still holds the Database, so the reopen would be served from memory"
    );
    let registered = Arc::downgrade(&db);
    drop(db);
    assert!(
        registered.upgrade().is_none(),
        "the Database outlived its last strong ref, so the registry could hand it back"
    );

    let reopened = open(platform_io(), &path).connect().expect("reconnect");
    Probe {
        outcome,
        auto_commit,
        fired: fault.fired(),
        db_file_changed,
        markers_after_reopen: markers(&reopened),
    }
}

fn db_file_len(path: &str) -> u64 {
    std::fs::metadata(path).expect("db file").len()
}

fn markers(conn: &Conn) -> i64 {
    let mut stmt = conn
        .query("SELECT count(*) FROM t WHERE k = 1")
        .expect("query")
        .expect("statement");
    let mut n = 0;
    stmt.run_with_row_callback(|row| {
        n = row.get::<i64>(0)?;
        Ok(())
    })
    .expect("step");
    n
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(s) => *s,
        Err(panic) => panic
            .downcast_ref::<&str>()
            .map_or_else(|| "non-string panic".to_string(), |s| s.to_string()),
    }
}

/// The checkpoint fault must fire and must not reach the db file, or the row the
/// reopen finds proves nothing about the WAL.
fn assert_the_checkpoint_was_failed(probe: &Probe) {
    assert!(
        probe.fired > 0,
        "the fault never fired, so COMMIT never reached the auto-checkpoint"
    );
    assert!(
        !probe.db_file_changed,
        "the db file changed under the fault, so a checkpoint got through"
    );
}

/// The main claim. The checkpoint's write error comes back through its completion,
/// which is the only way turso can wrap it as `CheckpointFailed`.
#[test]
fn checkpoint_failed_from_commit_leaves_a_durable_commit() {
    let probe = probe(
        "ckpt-failed-durable",
        Target::Db,
        Delivery::Completion,
        PAST_THE_CHECKPOINT_THRESHOLD,
    );

    assert_the_checkpoint_was_failed(&probe);
    assert_eq!(
        probe.markers_after_reopen, 1,
        "the commit whose checkpoint failed is gone after a reopen, so CheckpointFailed \
         does not mean committed and Tx::commit must not report it as Ok"
    );
    match &probe.outcome {
        Outcome::Failed(LimboError::CheckpointFailed(_)) => {}
        Outcome::Panicked(msg) => panic!(
            "COMMIT panicked instead of returning CheckpointFailed: {msg}. abort() tried \
             to roll back a commit whose WAL write lock commit_tx had already released \
             (at 4769a4b: core/vdbe/mod.rs:1747 -> 2754 -> Pager::rollback_tx -> \
             WalFile::end_write_tx). \
             The commit is durable, but Tx::commit never sees the error it handles."
        ),
        Outcome::Failed(e) => panic!("COMMIT failed with {e:?}, not CheckpointFailed"),
        Outcome::Committed => {
            panic!("COMMIT returned Ok although its checkpoint failed; the error was swallowed")
        }
    }
    assert!(
        probe.auto_commit,
        "CheckpointFailed left the connection inside the transaction; Tx::commit \
         poisons the handle in that case"
    );
}

/// Unix `PlatformIO` reports the same write error as the call's `Err`. The
/// checkpoint returns it to `commit_tx`, which swallows it: `COMMIT` is `Ok`, and
/// the guard never sees `CheckpointFailed` at all.
#[test]
fn a_checkpoint_error_platform_io_returns_is_swallowed_by_a_durable_commit() {
    let probe = probe(
        "ckpt-swallowed",
        Target::Db,
        Delivery::Return,
        PAST_THE_CHECKPOINT_THRESHOLD,
    );

    assert_the_checkpoint_was_failed(&probe);
    match &probe.outcome {
        Outcome::Committed => {}
        Outcome::Failed(e) => panic!("COMMIT failed with {e:?} after its WAL commit"),
        Outcome::Panicked(msg) => panic!("COMMIT panicked: {msg}"),
    }
    assert!(probe.auto_commit, "COMMIT left the transaction open");
    assert_eq!(
        probe.markers_after_reopen, 1,
        "the commit is gone after a reopen"
    );
}

/// Control: the same fault on `{name}-wal` fails the commit itself. It must not be
/// `CheckpointFailed`, and the row must be absent after a reopen. Without this the
/// main claim could pass because the reopen finds rows whatever happened.
#[test]
fn control_a_failed_wal_write_is_not_checkpoint_failed_and_not_durable() {
    let probe = probe(
        "ckpt-control-wal",
        Target::Wal,
        Delivery::Completion,
        BELOW_THE_CHECKPOINT_THRESHOLD,
    );

    assert!(probe.fired > 0, "the fault never fired on the WAL");
    match &probe.outcome {
        Outcome::Failed(LimboError::CheckpointFailed(e)) => panic!(
            "a failed WAL write was reported as CheckpointFailed ({e}); the guard would \
             report a commit that never happened as done"
        ),
        Outcome::Failed(_) => {}
        Outcome::Committed => panic!("COMMIT returned Ok although its WAL write failed"),
        Outcome::Panicked(msg) => panic!("COMMIT panicked: {msg}"),
    }
    assert_eq!(
        probe.markers_after_reopen, 0,
        "a commit whose WAL write failed is there after a reopen, so the reopen does \
         not tell a durable commit from a failed one"
    );
}
