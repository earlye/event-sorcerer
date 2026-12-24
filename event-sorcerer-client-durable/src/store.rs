//! [`TursoJournal`]: the journal tables in one turso database file.

use event_sorcerer_client_sdk::ReadMode;
use event_sorcerer_client_sdk::ReadOptions;
use std::num::NonZero;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use event_sorcerer_client_sdk::GroupId;
use event_sorcerer_client_sdk::Headers;
use event_sorcerer_client_sdk::Journal;
use event_sorcerer_client_sdk::JournalEntry;
use event_sorcerer_client_sdk::JournalError;
use event_sorcerer_client_sdk::JournalErrorKind;
use event_sorcerer_client_sdk::JournalFuture;
use event_sorcerer_client_sdk::JournalRecord;
use event_sorcerer_client_sdk::JournalState;
use event_sorcerer_client_sdk::JournalSubscription;
use event_sorcerer_client_sdk::Publishable;
use event_sorcerer_client_sdk::Scope;
use event_sorcerer_client_sdk::Since;
use event_sorcerer_client_sdk::SubscribeOptions;
use event_sorcerer_client_sdk::Until;
use serde_json::json;
use turso_core::Value;
use uuid::Uuid;

use crate::error::DurableError;

/// The file under the storage root that holds the journal.
const FILE_NAME: &str = "apprentice-journal.db";

/// The file under the storage root that a journal locks while it is open.
const LOCK_NAME: &str = "apprentice-journal.lock";

const SCHEMA: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS journal_meta (key TEXT PRIMARY KEY, value BLOB NOT NULL)",
    "CREATE TABLE IF NOT EXISTS journal_published (counter INTEGER PRIMARY KEY, \
     grp BLOB NOT NULL, bundle INTEGER NOT NULL, headers BLOB NOT NULL, body BLOB NOT NULL, \
     unreadable INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS journal_subscriptions (key TEXT PRIMARY KEY, value BLOB NOT NULL)",
];

const META_GROUP: &str = "group";
const META_TARGET_BOUND: &str = "target_bound";
const META_NEXT_COUNTER: &str = "next_counter";

/// A [`Journal`] in a turso database file under a storage root. Every `append` has committed
/// when it returns. Cheap to clone; clones share the database.
#[derive(Clone)]
pub struct TursoJournal {
    store: Arc<Mutex<Store>>,
}

impl TursoJournal {
    /// Opens the journal under `storage_root`, creating the directory and the tables if they do
    /// not exist. It does blocking file I/O, so call it from `spawn_blocking` in async code, as
    /// [`open_apprentice`](crate::open_apprentice) does.
    ///
    /// Only one journal at a time can be open on a root: the open takes an exclusive lock on a
    /// lock file beside the database, and returns [`DurableError::Storage`] if another journal
    /// holds it. The operating system releases the lock when the journal is dropped or the
    /// process ends.
    ///
    /// The database opens with turso's default options, not the engine's
    /// `OrphanWalPolicy::Discard`, which could throw away a committed WAL beside an empty file,
    /// and would lose the first records of a new journal. The journal needs none of the
    /// engine's per-connection settings, because it has no foreign keys and double-quotes no
    /// name. `turso-conformance/tests/claim_committed_survives_unclean_stop.rs` checks that a
    /// committed record survives a stop without a close, and that the default options open a
    /// database that was stopped during a write.
    pub fn open(storage_root: impl AsRef<Path>) -> Result<TursoJournal, DurableError> {
        let root = storage_root.as_ref();
        std::fs::create_dir_all(root)
            .map_err(|e| DurableError::Storage(format!("{}: {e}", root.display())))?;
        let lock_path = root.join(LOCK_NAME);
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .map_err(|e| DurableError::Storage(format!("{}: {e}", lock_path.display())))?;
        lock.try_lock().map_err(|e| {
            DurableError::Storage(format!(
                "{} is held by another journal, or cannot be locked: {e}",
                lock_path.display()
            ))
        })?;
        let path = root.join(FILE_NAME);
        let path = path.to_str().ok_or_else(|| {
            DurableError::Storage(format!("{} is not valid UTF-8", path.display()))
        })?;
        let io: Arc<dyn turso_core::IO> = Arc::new(
            turso_core::PlatformIO::new().map_err(|e| DurableError::Storage(e.to_string()))?,
        );
        let db = turso_core::Database::open(
            io,
            path,
            turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
        )?;
        let conn = db.connect()?;
        for statement in SCHEMA {
            conn.execute(statement)?;
        }
        Ok(TursoJournal {
            store: Arc::new(Mutex::new(Store {
                _db: db,
                _lock: lock,
                conn,
                poisoned: AtomicBool::new(false),
                #[cfg(test)]
                fail_rollback: AtomicBool::new(false),
            })),
        })
    }

    /// Runs `work` on a blocking thread, because turso's calls block on file I/O.
    fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Store) -> Result<T, DurableError> + Send + 'static,
    ) -> JournalFuture<'_, T> {
        let store = self.store.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let store = store.lock().unwrap_or_else(PoisonError::into_inner);
                work(&store)
            })
            .await
            .map_err(|e| {
                JournalError::new(
                    JournalErrorKind::Closed,
                    format!("the journal task failed: {e}"),
                )
            })?
            .map_err(JournalError::from)
        })
    }
}

impl Journal for TursoJournal {
    fn load(&self) -> JournalFuture<'_, JournalState> {
        self.run(Store::load)
    }

    fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
        self.run(move |store| store.apply(record))
    }
}

struct Store {
    _db: Arc<turso_core::Database>,
    /// Holds the exclusive lock on the root until the store is dropped.
    _lock: std::fs::File,
    conn: Arc<turso_core::Connection>,
    /// Set when a transaction could not be rolled back, which leaves the connection inside it.
    /// Every later call fails at once, because each `BEGIN` would fail anyway, or worse, a
    /// statement would join the open transaction and never commit.
    poisoned: AtomicBool,
    /// Makes `rollback` fail, so that tests can reach the poisoned state.
    #[cfg(test)]
    fail_rollback: AtomicBool,
}

/// A value that a row holds.
enum Cell {
    Int(i64),
    Blob(Vec<u8>),
}

impl Cell {
    fn int(&self) -> Result<i64, DurableError> {
        match self {
            Cell::Int(n) => Ok(*n),
            Cell::Blob(_) => Err(corrupt("expected an integer")),
        }
    }

    fn blob(&self) -> Result<&[u8], DurableError> {
        match self {
            Cell::Blob(bytes) => Ok(bytes),
            Cell::Int(_) => Err(corrupt("expected a blob")),
        }
    }
}

/// Rolls back a transaction when dropped while armed, which is when its work panicked.
struct Rollback<'a> {
    store: &'a Store,
    armed: bool,
}

impl Drop for Rollback<'_> {
    fn drop(&mut self) {
        if self.armed && self.store.rollback().is_err() {
            self.store.poisoned.store(true, Ordering::SeqCst);
        }
    }
}

fn corrupt(why: impl std::fmt::Display) -> DurableError {
    DurableError::Corrupt(why.to_string())
}

fn int_u64(n: u64) -> Result<Value, DurableError> {
    i64::try_from(n)
        .map(int)
        .map_err(|_| corrupt(format!("{n} does not fit a signed 64-bit integer")))
}

fn int(n: i64) -> Value {
    Value::from_i64(n)
}

fn blob(bytes: impl Into<Vec<u8>>) -> Value {
    Value::Blob(bytes.into())
}

fn text(s: &str) -> Value {
    Value::build_text(s.to_string())
}

impl Store {
    /// Prepares `sql` with `params` bound, in order, from parameter 1.
    fn prepare(
        &self,
        sql: &str,
        params: Vec<Value>,
    ) -> Result<turso_core::Statement, DurableError> {
        let mut statement = self.conn.prepare(sql)?;
        for (i, value) in params.into_iter().enumerate() {
            statement.bind_at(NonZero::new(i + 1).expect("one-based"), value)?;
        }
        Ok(statement)
    }

    /// Fails if an earlier transaction could not be rolled back.
    fn check_not_poisoned(&self) -> Result<(), DurableError> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(DurableError::Poisoned(
                "an earlier transaction could not be rolled back".to_string(),
            ));
        }
        Ok(())
    }

    /// Runs one statement.
    fn exec(&self, sql: &str, params: Vec<Value>) -> Result<(), DurableError> {
        self.prepare(sql, params)?.run_ignore_rows()?;
        Ok(())
    }

    /// Runs one query, and returns every row as `columns` cells.
    fn query(
        &self,
        sql: &str,
        params: Vec<Value>,
        columns: usize,
    ) -> Result<Vec<Vec<Cell>>, DurableError> {
        let mut statement = self.prepare(sql, params)?;
        let mut rows = Vec::new();
        statement.run_with_row_callback(|row| {
            let mut cells = Vec::with_capacity(columns);
            for column in 0..columns {
                cells.push(match row.get::<&Value>(column)? {
                    Value::Blob(bytes) => Cell::Blob(bytes.clone()),
                    Value::Numeric(turso_core::Numeric::Integer(n)) => Cell::Int(*n),
                    _ => {
                        return Err(turso_core::LimboError::ConversionError(format!(
                            "column {column} is neither an integer nor a blob"
                        )))
                    }
                });
            }
            rows.push(cells);
            Ok(())
        })?;
        Ok(rows)
    }

    fn rollback(&self) -> Result<(), turso_core::LimboError> {
        #[cfg(test)]
        if self.fail_rollback.load(Ordering::SeqCst) {
            return Err(turso_core::LimboError::InternalError(
                "a rollback that a test made fail".to_string(),
            ));
        }
        self.conn.execute("ROLLBACK").map(|_| ())
    }

    /// Runs `work` in one transaction, which commits only if `work` succeeds.
    ///
    /// If `work` or the commit fails and the rollback fails too, the connection may still be
    /// inside the transaction. The store is then poisoned, and this returns an error that names
    /// both failures. A panic in `work` rolls back the same way, from a guard.
    fn transaction(
        &self,
        work: impl FnOnce(&Store) -> Result<(), DurableError>,
    ) -> Result<(), DurableError> {
        self.check_not_poisoned()?;
        self.conn.execute("BEGIN")?;
        let mut guard = Rollback {
            store: self,
            armed: true,
        };
        let outcome = work(self).and_then(|()| self.conn.execute("COMMIT").map_err(Into::into));
        guard.armed = false;
        match outcome {
            Ok(()) => Ok(()),
            Err(error) => match self.rollback() {
                Ok(()) => Err(error),
                Err(rollback) => {
                    self.poisoned.store(true, Ordering::SeqCst);
                    Err(DurableError::Poisoned(format!(
                        "{error}; and the rollback failed: {rollback}"
                    )))
                }
            },
        }
    }

    fn meta(&self, key: &str) -> Result<Option<Vec<u8>>, DurableError> {
        let rows = self.query(
            "SELECT value FROM journal_meta WHERE key = ?1",
            vec![text(key)],
            1,
        )?;
        rows.first()
            .map(|row| row[0].blob().map(<[u8]>::to_vec))
            .transpose()
    }

    fn meta_number(&self, key: &str) -> Result<Option<u64>, DurableError> {
        self.meta(key)?
            .map(|bytes| {
                std::str::from_utf8(&bytes)
                    .map_err(corrupt)?
                    .parse::<u64>()
                    .map_err(corrupt)
            })
            .transpose()
    }

    fn set_meta(&self, key: &str, value: impl Into<Vec<u8>>) -> Result<(), DurableError> {
        self.exec(
            "INSERT INTO journal_meta (key, value) VALUES (?1, ?2) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            vec![text(key), blob(value)],
        )
    }

    fn load(&self) -> Result<JournalState, DurableError> {
        self.check_not_poisoned()?;
        let group = self
            .meta(META_GROUP)?
            .map(|bytes| parse_uuid(&bytes))
            .transpose()?;
        let target_bound = self
            .meta_number(META_TARGET_BOUND)?
            .map(|n| usize::try_from(n).map_err(corrupt))
            .transpose()?;
        let next_counter = self.meta_number(META_NEXT_COUNTER)?.unwrap_or(0);
        let unanswered = self
            .query(
                "SELECT counter, grp, bundle, headers, body, unreadable \
                 FROM journal_published ORDER BY counter",
                Vec::new(),
                6,
            )?
            .iter()
            .map(|row| decode_entry(row))
            .collect::<Result<Vec<_>, _>>()?;
        let subscriptions = self
            .query("SELECT value FROM journal_subscriptions", Vec::new(), 1)?
            .iter()
            .map(|row| decode_subscription(row[0].blob()?))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(JournalState {
            group,
            target_bound,
            next_counter,
            unanswered,
            subscriptions,
        })
    }

    fn apply(&self, record: JournalRecord) -> Result<(), DurableError> {
        self.check_not_poisoned()?;
        match record {
            JournalRecord::Group(group) => self.set_meta(META_GROUP, group.to_string()),
            JournalRecord::TargetBound(bound) => {
                self.set_meta(META_TARGET_BOUND, bound.to_string())
            }
            JournalRecord::Published {
                next_counter,
                entries,
            } => self.transaction(|store| {
                let next_counter =
                    next_counter.max(store.meta_number(META_NEXT_COUNTER)?.unwrap_or(0));
                store.set_meta(META_NEXT_COUNTER, next_counter.to_string())?;
                for entry in &entries {
                    store.exec(
                        "INSERT INTO journal_published \
                         (counter, grp, bundle, headers, body, unreadable) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                         ON CONFLICT(counter) DO UPDATE SET grp = excluded.grp, \
                         bundle = excluded.bundle, headers = excluded.headers, \
                         body = excluded.body, unreadable = excluded.unreadable",
                        vec![
                            int_u64(entry.counter)?,
                            blob(entry.group.to_string()),
                            int_u64(entry.bundle)?,
                            blob(encode_headers(entry.event.headers())),
                            blob(entry.event.body()),
                            int(i64::from(entry.unreadable)),
                        ],
                    )?;
                }
                Ok(())
            }),
            JournalRecord::Released { counters } => self.transaction(|store| {
                for counter in counters {
                    store.exec(
                        "DELETE FROM journal_published WHERE counter = ?1",
                        vec![int_u64(counter)?],
                    )?;
                }
                Ok(())
            }),
            JournalRecord::Unreadable { counter, count } => self.exec(
                "UPDATE journal_published SET unreadable = ?1 WHERE counter = ?2",
                vec![int(i64::from(count)), int_u64(counter)?],
            ),
            JournalRecord::Subscribed(subscription) => {
                let encoded = encode_subscription(&subscription);
                self.exec(
                    "INSERT INTO journal_subscriptions (key, value) VALUES (?1, ?2) \
                     ON CONFLICT(key) DO NOTHING",
                    vec![text(&encoded), blob(encoded.as_bytes())],
                )
            }
            // `JournalRecord` is non-exhaustive: a newer SDK may send a record that this crate
            // does not know. Closed keeps the apprentice from retrying it.
            _ => Err(DurableError::Journal(JournalError::new(
                JournalErrorKind::Closed,
                "this journal cannot store a record that it does not know",
            ))),
        }
    }
}

fn parse_uuid(bytes: &[u8]) -> Result<Uuid, DurableError> {
    std::str::from_utf8(bytes)
        .map_err(corrupt)?
        .parse()
        .map_err(corrupt)
}

fn encode_headers(headers: &Headers<'static>) -> Vec<u8> {
    let pairs: Vec<(&str, &str)> = headers.iter().collect();
    serde_json::to_vec(&pairs).expect("strings serialize")
}

fn decode_entry(row: &[Cell]) -> Result<JournalEntry, DurableError> {
    let pairs: Vec<(String, String)> = serde_json::from_slice(row[3].blob()?).map_err(corrupt)?;
    let mut headers = Headers::new();
    for (name, value) in pairs {
        headers.push(name, value);
    }
    let event = Publishable::from_parts(headers, row[4].blob()?.to_vec()).map_err(corrupt)?;
    Ok(JournalEntry {
        counter: u64::try_from(row[0].int()?).map_err(corrupt)?,
        group: parse_uuid(row[1].blob()?)?,
        bundle: u64::try_from(row[2].int()?).map_err(corrupt)?,
        event,
        unreadable: u32::try_from(row[5].int()?).map_err(corrupt)?,
    })
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The read options of a stored subscription. One stored without them is `local`.
fn decode_read(read: &serde_json::Value) -> Result<ReadOptions, DurableError> {
    if read.is_null() {
        return Ok(ReadOptions::default());
    }
    let duration = |name: &str| {
        read[name]
            .as_u64()
            .map(Duration::from_millis)
            .ok_or_else(|| corrupt(format!("a subscription's read has no {name}")))
    };
    Ok(ReadOptions {
        mode: read["mode"]
            .as_str()
            .and_then(ReadMode::parse)
            .ok_or_else(|| corrupt("a subscription's read has no mode"))?,
        idle_check: duration("idle_check_millis")?,
        catchup_timeout: duration("catchup_timeout_millis")?,
    })
}

fn encode_subscription(subscription: &JournalSubscription) -> String {
    let scope = match &subscription.scope {
        Scope::Topic(topic) => json!({ "topic": topic }),
        Scope::WholeGroup => json!("whole_group"),
    };
    let options = &subscription.options;
    let since = options
        .since
        .map(|s| json!({ "index": s.index, "part": s.part }));
    let until = options.until.map(|until| match until {
        Until::Index(index) => json!({ "index": index }),
        Until::Time(time) => json!({
            "seconds": time.timestamp(),
            "nanoseconds": time.timestamp_subsec_nanos(),
        }),
    });
    json!({
        "group": subscription.group.to_string(),
        "consumer": subscription.consumer.to_string(),
        "scope": scope,
        "since": since,
        "until": until,
        "length": options.length,
        "expiries": options.expiries,
        "read": {
            "mode": options.read.mode.as_str(),
            "idle_check_millis": millis(options.read.idle_check),
            "catchup_timeout_millis": millis(options.read.catchup_timeout),
        },
    })
    .to_string()
}

fn decode_subscription(bytes: &[u8]) -> Result<JournalSubscription, DurableError> {
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(corrupt)?;
    let uuid = |name: &str| -> Result<Uuid, DurableError> {
        value[name]
            .as_str()
            .ok_or_else(|| corrupt(format!("a subscription has no {name}")))?
            .parse()
            .map_err(corrupt)
    };
    let scope = match &value["scope"] {
        serde_json::Value::String(_) => Scope::WholeGroup,
        other => Scope::Topic(
            other["topic"]
                .as_str()
                .ok_or_else(|| corrupt("a subscription has no scope"))?
                .to_string(),
        ),
    };
    let since = match &value["since"] {
        serde_json::Value::Null => None,
        since => Some(Since {
            index: since["index"]
                .as_u64()
                .ok_or_else(|| corrupt("a since has no index"))?,
            part: since["part"]
                .as_u64()
                .map(|part| u32::try_from(part).map_err(corrupt))
                .transpose()?,
        }),
    };
    let until = match &value["until"] {
        serde_json::Value::Null => None,
        until => match until["index"].as_u64() {
            Some(index) => Some(Until::Index(index)),
            None => {
                let seconds = until["seconds"]
                    .as_i64()
                    .ok_or_else(|| corrupt("an until has no time"))?;
                let nanoseconds = until["nanoseconds"]
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| corrupt("an until has no nanoseconds"))?;
                Some(Until::Time(
                    chrono::DateTime::from_timestamp(seconds, nanoseconds)
                        .ok_or_else(|| corrupt("an until time is out of range"))?,
                ))
            }
        },
    };
    Ok(JournalSubscription {
        group: GroupId::from(uuid("group")?),
        consumer: uuid("consumer")?,
        scope,
        options: SubscribeOptions {
            since,
            until,
            length: value["length"].as_u64(),
            // A record written before the field existed did not ask.
            expiries: match &value["expiries"] {
                serde_json::Value::Null => false,
                asked => asked
                    .as_bool()
                    .ok_or_else(|| corrupt("expiries is not a boolean"))?,
            },
            read: decode_read(&value["read"])?,
        },
    })
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;
    use std::panic::AssertUnwindSafe;

    use super::*;

    fn journal() -> (tempfile::TempDir, TursoJournal) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let journal = TursoJournal::open(dir.path()).expect("opened");
        (dir, journal)
    }

    fn with_store<T>(journal: &TursoJournal, work: impl FnOnce(&Store) -> T) -> T {
        let store = journal.store.lock().unwrap_or_else(PoisonError::into_inner);
        work(&store)
    }

    fn fail_rollbacks(store: &Store, fail: bool) {
        store.fail_rollback.store(fail, Ordering::SeqCst);
    }

    fn is_poisoned(error: &DurableError) -> bool {
        matches!(error, DurableError::Poisoned(_))
    }

    #[test]
    fn a_subscription_stored_without_expiries_did_not_ask_for_them() {
        let record = json!({
            "group": Uuid::nil().to_string(),
            "consumer": Uuid::nil().to_string(),
            "scope": "whole_group",
        });
        let decoded = decode_subscription(record.to_string().as_bytes()).expect("decoded");
        assert!(!decoded.options.expiries);
    }

    #[test]
    fn a_poisoned_store_reports_an_error_that_is_not_retried() {
        let (_dir, journal) = journal();
        with_store(&journal, |store| {
            fail_rollbacks(store, true);
            let error = store
                .transaction(|_| Err(corrupt("the work failed")))
                .expect_err("the work failed");
            assert_eq!(
                JournalError::from(error).kind(),
                JournalErrorKind::Closed,
                "the apprentice retries only Io errors"
            );
        });
    }

    #[test]
    fn a_failed_rollback_poisons_the_store_and_later_calls_fail_fast() {
        let (_dir, journal) = journal();
        with_store(&journal, |store| {
            fail_rollbacks(store, true);
            let error = store
                .transaction(|_| Err(corrupt("the work failed")))
                .expect_err("the work failed");
            assert!(is_poisoned(&error), "{error}");
            assert!(error.to_string().contains("the work failed"), "{error}");
            // The rollback would work now, but the store stays poisoned.
            fail_rollbacks(store, false);
            let load = store.load().expect_err("load fails fast");
            assert!(is_poisoned(&load), "{load}");
            let apply = store
                .apply(JournalRecord::TargetBound(5))
                .expect_err("apply fails fast");
            assert!(is_poisoned(&apply), "{apply}");
        });
    }

    #[test]
    fn a_rollback_that_works_leaves_the_store_usable() {
        let (_dir, journal) = journal();
        with_store(&journal, |store| {
            let error = store
                .transaction(|_| Err(corrupt("the work failed")))
                .expect_err("the work failed");
            assert!(matches!(error, DurableError::Corrupt(_)), "{error}");
            store
                .apply(JournalRecord::TargetBound(5))
                .expect("the store still works");
            assert_eq!(store.load().expect("loaded").target_bound, Some(5));
        });
    }

    #[test]
    fn a_panic_in_the_work_rolls_back_and_leaves_the_store_usable() {
        let (_dir, journal) = journal();
        with_store(&journal, |store| {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                let _ = store.transaction(|store| {
                    store.set_meta(META_NEXT_COUNTER, "9")?;
                    panic!("the work panicked");
                });
            }));
            assert!(outcome.is_err());
            assert!(!store.poisoned.load(Ordering::SeqCst));
            // The write inside the panicked transaction was rolled back.
            assert_eq!(store.load().expect("loaded").next_counter, 0);
            store
                .apply(JournalRecord::TargetBound(5))
                .expect("the store still works");
        });
    }

    #[test]
    fn a_panic_whose_rollback_fails_poisons_the_store() {
        let (_dir, journal) = journal();
        with_store(&journal, |store| {
            fail_rollbacks(store, true);
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                let _ = store.transaction(|_| panic!("the work panicked"));
            }));
            assert!(outcome.is_err());
            assert!(store.poisoned.load(Ordering::SeqCst));
            let error = store.load().expect_err("load fails fast");
            assert!(is_poisoned(&error), "{error}");
        });
    }
}
