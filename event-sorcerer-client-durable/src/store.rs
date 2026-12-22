//! [`TursoJournal`]: the journal tables in one turso database file.

use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use event_sorcerer_client_sdk::GroupId;
use event_sorcerer_client_sdk::Headers;
use event_sorcerer_client_sdk::Journal;
use event_sorcerer_client_sdk::JournalEntry;
use event_sorcerer_client_sdk::JournalError;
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
    /// not exist. Only one journal at a time should be open on a root.
    pub fn open(storage_root: impl AsRef<Path>) -> Result<TursoJournal, DurableError> {
        let root = storage_root.as_ref();
        std::fs::create_dir_all(root)
            .map_err(|e| DurableError::Storage(format!("{}: {e}", root.display())))?;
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
            store: Arc::new(Mutex::new(Store { _db: db, conn })),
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
            .map_err(|e| JournalError::new(format!("the journal task failed: {e}")))?
            .map_err(|e| JournalError::new(e.to_string()))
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
    conn: Arc<turso_core::Connection>,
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

fn corrupt(why: impl std::fmt::Display) -> DurableError {
    DurableError::Corrupt(why.to_string())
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
    /// Runs one statement.
    fn exec(&self, sql: &str, params: Vec<Value>) -> Result<(), DurableError> {
        let mut statement = self.conn.prepare(sql)?;
        for (i, value) in params.into_iter().enumerate() {
            statement.bind_at(NonZero::new(i + 1).expect("one-based"), value)?;
        }
        statement.run_ignore_rows()?;
        Ok(())
    }

    /// Runs one query, and returns every row as `columns` cells.
    fn query(
        &self,
        sql: &str,
        params: Vec<Value>,
        columns: usize,
    ) -> Result<Vec<Vec<Cell>>, DurableError> {
        let mut statement = self.conn.prepare(sql)?;
        for (i, value) in params.into_iter().enumerate() {
            statement.bind_at(NonZero::new(i + 1).expect("one-based"), value)?;
        }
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

    /// Runs `work` in one transaction, which commits only if `work` succeeds.
    fn transaction(
        &self,
        work: impl FnOnce(&Store) -> Result<(), DurableError>,
    ) -> Result<(), DurableError> {
        self.conn.execute("BEGIN")?;
        match work(self) {
            Ok(()) => self.conn.execute("COMMIT").map_err(DurableError::from),
            Err(error) => {
                let _ = self.conn.execute("ROLLBACK");
                Err(error)
            }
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
                            int(entry.counter as i64),
                            blob(entry.group.to_string()),
                            int(entry.bundle as i64),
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
                        vec![int(counter as i64)],
                    )?;
                }
                Ok(())
            }),
            JournalRecord::Unreadable { counter, count } => self.exec(
                "UPDATE journal_published SET unreadable = ?1 WHERE counter = ?2",
                vec![int(i64::from(count)), int(counter as i64)],
            ),
            JournalRecord::Subscribed(subscription) => {
                let encoded = encode_subscription(&subscription);
                self.exec(
                    "INSERT INTO journal_subscriptions (key, value) VALUES (?1, ?2) \
                     ON CONFLICT(key) DO NOTHING",
                    vec![text(&encoded), blob(encoded.as_bytes())],
                )
            }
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
        },
    })
}
