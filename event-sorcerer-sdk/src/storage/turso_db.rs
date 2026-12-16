//! The group db: one turso db per group, opened from the host-supplied [`Storage`], and the
//! handle and transaction guard every consumer goes through.
//!
//! Today every [`Handle`] points at one connection behind one `tokio::sync::Mutex`. openraft runs
//! the log and the state machine on different tasks, and a turso `Connection` has one
//! transaction state, so two consumers issuing bare `BEGIN`/`COMMIT` on it would interleave. The
//! guard is what makes that impossible: nothing outside this module issues transaction-control
//! SQL. Transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` and `RELEASE`, sent by
//! `Conn::control`, which only this module calls) and the one `PRAGMA foreign_keys = ON` in
//! `connect` are raw strings. Every other statement is output of `eaux-sql-builder`, which cannot
//! express transaction control. Per-consumer handles are the seam for giving each consumer its
//! own connection later (`BEGIN CONCURRENT`, or a dedicated reader) without touching their
//! callers. A [`View`] is the one exception today: a read transaction on a connection of its
//! own, which a checkpoint streams from.
//!
//! Rollback on drop is synchronous and inline. `Connection::execute` is synchronous and drives
//! its own IO, so tokio cannot cancel mid-statement, and a guard dropped by a cancelled future or
//! a panic rolls back exactly as one dropped by `?` does. A full rollback is in-memory, so doing it
//! inline in `Drop` is cheap.

use std::collections::BTreeSet;
use std::marker::PhantomData;
#[cfg(test)]
use std::num::NonZero;
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::OnceLock;

use anyhow::Context as _;
use eaux_sql_builder::state::select::Projected;
use eaux_sql_builder::state::{NoRows, Rows};
use eaux_sql_builder::turso;
use eaux_sql_builder::{col, text_literal, Connection, Cte, Expr, Ident, Turso, Value};
use tokio::sync::Mutex;
use tokio::sync::OwnedMutexGuard;
use turso_core::LimboError;

use crate::storage::archive::ArchiveSettings;
use crate::storage::bundle_files::BundleStore;
use crate::storage::bundle_fs::BundleFs;

/// Where a group's db lives: a live turso IO and a name that IO interprets.
///
/// `name` is opaque to event-sorcerer — a filesystem path for `PlatformIO`, a map key for
/// `MemoryIO`, a lookup key for an embedded store. The SDK names no file and makes no
/// directories; a parent that must exist is the IO's or the host's concern.
///
/// # Sidecars
///
/// turso keeps state beside `name` that is part of the db:
///
/// - the WAL, `{name}-wal`;
/// - under MVCC (not enabled today), the logical log — currently `name` with its extension
///   replaced by `db-log`, not a suffix.
///
/// A host copying a db takes its sidecars with it, and **a host wiping a db must wipe its
/// sidecars too**. The open path discards a WAL found beside an absent or 0-byte db, but that is
/// a defence against crashes, not a substitute for wiping both.
#[derive(Clone)]
pub struct Storage {
    pub io: Arc<dyn turso_core::IO>,
    pub name: String,
    /// Where this member keeps archived bundle bodies, and when it archives them. `None` means
    /// the member has no archive: it never archives, and a read of an archived body is an error.
    /// Member-local; see [`ArchiveSettings`].
    pub archive: Option<ArchiveSettings>,
    /// Where this member keeps the bytes of hot bundles, one file per bundle, and which of them
    /// a checkpoint is streaming. Member-local and never replicated; see [`BundleStore`].
    ///
    /// [`Storage::new`] keeps them in memory, which is right for a db that is in memory too. A
    /// host with a durable db must give them a durable home with [`Storage::with_bundle_fs`], or
    /// a restart loses the bytes of every bundle the db still lists.
    pub bundles: Arc<BundleStore>,
}

impl Storage {
    pub fn new(io: Arc<dyn turso_core::IO>, name: impl Into<String>) -> Self {
        Self {
            io,
            name: name.into(),
            archive: None,
            bundles: Arc::new(BundleStore::in_memory()),
        }
    }

    /// This storage, with its hot bundle files in `fs`.
    pub fn with_bundle_fs(mut self, fs: Arc<dyn BundleFs>) -> Self {
        self.bundles = Arc::new(BundleStore::new(fs));
        self
    }

    /// This storage, with an archive at `settings`.
    pub fn with_archive(mut self, settings: ArchiveSettings) -> Self {
        self.archive = Some(settings);
        self
    }
}

/// Whether [`open`] found the group's tables or made them.
///
/// Decided by schema presence inside the init transaction, not by whether the file existed:
/// turso creates the file on open, so a crash between creation and init, or a stray empty file,
/// leaves a file that exists but is fresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    /// The db held no tables at all; the core tables have now been created.
    Created,
    /// Every core table was already present, and no other `es_` table was.
    Opened,
}

/// The prefix that marks event-sorcerer's core tables. A table under neither this prefix nor
/// the core's namespace (a user projection type's table, say) is not ours to police.
const CORE_PREFIX: &str = "es_";

/// The prefix of the core's projection tables, which are in the core's namespace: the topic
/// registry's `es.topics_projections` and `es.consumers_projections`. For messages only; [`is_core_table`] asks
/// `crate::topic::is_in_core_namespace`.
const CORE_NAMESPACE_PREFIX: &str = "es.";

/// Is `table` under [`CORE_PREFIX`] or in the core's namespace?
fn is_core_table(table: &str) -> bool {
    table.starts_with(CORE_PREFIX) || crate::topic::is_in_core_namespace(table)
}

/// Core tables that `apply()` or a checkpoint receive creates when it first needs them, so a db
/// may or may not hold them: the topic registry's table, the table of `es.consumers`, and the
/// staging table for a checkpoint's projection rows. A user projection type can never name a
/// table under either core prefix (`crate::topic::check_projection_type_name`).
const OPTIONAL_CORE_TABLES: &[&str] = &[
    crate::topic::REGISTRY_TABLE,
    crate::topic::CONSUMERS_TABLE,
    crate::storage::projection::STAGING_TABLE,
];

/// A finished builder statement of the turso dialect. Statements that [`open`] takes are values of
/// this type, so a test can filter or replace entries of the init script.
pub type TursoStatement<R> = turso::Statement<R>;

/// Opens the db named by `storage`, creating the core `tables` with `init` if the db holds no
/// tables at all. See [`classify_schema`] for what counts as ours.
///
/// The orphan-WAL policy is `Discard { empty: ZeroBytes, read_only: Ignore }`. A replayed
/// `{name}-wal` left beside a wiped db would make the schema look empty here, and an init that
/// allocates page 1 and then does not commit would bring the old db back: a wiped member coming
/// back with its old identity and vote. Upstream turso (3b59d4cc, in the pinned `ff6103c3`)
/// already discards such a WAL on a read-write open when the db is absent or 0 bytes, whatever
/// the policy; this setting is kept as a second layer of defence.
/// `turso-conformance/tests/claim_orphan_wal_policy.rs` pins that both the default `Replay` and
/// this `Discard` setting discard the orphan WAL after a rolled-back init.
///
/// The connection runs with `PRAGMA foreign_keys = ON`: the pragma is per connection, so a schema
/// that relies on `ON DELETE CASCADE` cannot carry it in `init`, which runs only on creation.
///
/// `init` is run one statement at a time, in the transaction that creates the schema. It must
/// create every table in `tables` and no other `es_` table; the result is
/// checked against the freshness rule before the init commits, so a drift between the two fails
/// the first open, not the first restart.
///
/// `layout_probes` are builder statements that must prepare on an existing db, such as a `SELECT`
/// of every column the code reads. The freshness rule checks only table names, so a probe is what
/// catches a db whose tables have an older layout. This build does not migrate one; the error tells the
/// operator to delete the db instead. The probes also run on a db that holds some of the core
/// tables but not all of them, such as one written before a core table was added, so that it gets
/// the same message rather than being refused as someone else's db.
///
/// `on_open` runs inside the same transaction, after any init, so a row it writes on
/// [`Freshness::Created`] commits with the schema or not at all. An error from it rolls the
/// transaction back and is returned.
pub fn open(
    storage: &Storage,
    tables: &[&str],
    init: &[TursoStatement<NoRows>],
    layout_probes: &[TursoStatement<Rows>],
    on_open: impl FnOnce(&Conn, Freshness) -> anyhow::Result<()>,
) -> anyhow::Result<(GroupDb, Freshness)> {
    let context = || format!("opening group db {:?}", storage.name);
    let db = connect(storage)?;
    let guard = db
        .conn
        .clone()
        .try_lock_owned()
        .expect("nothing else can hold a db that has just been opened");
    let tx = Tx::begin(guard, db.poison.clone(), "open").with_context(context)?;
    let found = user_tables(&tx).with_context(context)?;
    let older_layout = |e: LimboError| {
        anyhow::anyhow!(
            "{:?} holds the core tables in an older layout ({e}); this build does not migrate \
             it, so delete the db (and its -wal) to start this member fresh",
            storage.name
        )
    };
    let Some(freshness) = classify_schema(&found, tables) else {
        // A db that holds some of the core tables but not all of them was written by a build
        // whose core set was different. When a probe fails on it, it is an older layout of ours,
        // and the operator is told so rather than that the db is someone else's.
        let ours = tables.iter().any(|table| found.contains(*table));
        let probe_error = first_probe_error(&tx, layout_probes);
        // A rollback failure is logged and poisons; the refusal is the error to return.
        let _ = tx.rollback();
        return Err(match probe_error {
            Some(e) if ours => older_layout(e),
            _ => refusal(storage, &found, tables),
        });
    };
    if freshness == Freshness::Opened {
        if let Some(e) = first_probe_error(&tx, layout_probes) {
            let _ = tx.rollback();
            return Err(older_layout(e));
        }
    }
    if freshness == Freshness::Created {
        for statement in init {
            statement
                .clone()
                .prepare(&*tx)
                .and_then(|prepared| prepared.execute())
                .with_context(context)?;
        }
        let created = user_tables(&tx).with_context(context)?;
        if classify_schema(&created, tables) != Some(Freshness::Opened) {
            let _ = tx.rollback();
            anyhow::bail!(
                "init SQL for {:?} created tables {created:?}, not all of {tables:?} with no \
                 other {CORE_PREFIX}* or {CORE_NAMESPACE_PREFIX}* table",
                storage.name
            );
        }
    }
    if let Err(e) = on_open(&tx, freshness) {
        let _ = tx.rollback();
        return Err(e);
    }
    tx.commit().with_context(context)?;
    Ok((db, freshness))
}

/// The error from preparing the first of `probes` that does not prepare on `conn`, if any.
fn first_probe_error(conn: &Conn, probes: &[TursoStatement<Rows>]) -> Option<LimboError> {
    probes
        .iter()
        .find_map(|probe| probe.clone().prepare(conn).err())
}

/// Reads from the db named by `storage` without creating its schema: `None` if it holds no
/// tables at all, `read`'s result if it holds the core `tables`, and the same refusal as
/// [`open`] for anything else.
///
/// turso may still create an empty file at `name`; freshness is schema presence, so that file
/// is fresh to a later [`open`].
pub fn peek<T>(
    storage: &Storage,
    tables: &[&str],
    read: impl FnOnce(&Conn) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    let context = || format!("reading group db {:?}", storage.name);
    let db = connect(storage)?;
    let guard = db
        .conn
        .clone()
        .try_lock_owned()
        .expect("nothing else can hold a db that has just been opened");
    let conn = Read::new(guard, &db.poison).with_context(context)?;
    let found = user_tables(&conn).with_context(context)?;
    match classify_schema(&found, tables) {
        None => Err(refusal(storage, &found, tables)),
        Some(Freshness::Created) => Ok(None),
        Some(Freshness::Opened) => read(&conn).map(Some),
    }
}

fn connect(storage: &Storage) -> anyhow::Result<GroupDb> {
    let opts = turso_core::DatabaseOpts::new().with_orphan_wal_policy(
        turso_core::OrphanWalPolicy::Discard {
            empty: turso_core::EmptyDb::ZeroBytes,
            read_only: turso_core::ReadOnlyOrphanWal::Ignore,
        },
    );
    let context = || format!("opening group db {:?}", storage.name);
    let db = turso_core::Database::open(
        storage.io.clone(),
        &storage.name,
        turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)).db_opts(opts),
    )
    .with_context(context)?;
    let conn = db.connect().with_context(context)?;
    configure(&conn).with_context(context)?;
    let connect: Connect = Arc::new(move || {
        let conn = db.connect()?;
        configure(&conn)?;
        let conn: Box<dyn Backend> = Box::new(conn);
        Ok(conn)
    });
    Ok(GroupDb::new(
        Box::new(conn),
        connect,
        storage.archive.clone().map(Arc::new),
        storage.bundles.clone(),
    ))
}

/// Per-connection settings, applied to every connection this module opens.
fn configure(conn: &Arc<turso_core::Connection>) -> Result<(), LimboError> {
    // Off by default, and a no-op inside a transaction, so it runs before the init transaction
    // and on every open. `es_link_edges` relies on its cascades.
    conn.execute("PRAGMA foreign_keys = ON")?;
    // The builder quotes every name. With turso's default, a quoted name that matches no column
    // is read as a string, so a statement that names a missing column would still prepare.
    conn.set_dqs_dml(false);
    Ok(())
}

/// The topic registry's table before ADR 0021 moved the registry into the core's namespace. A
/// store that holds it predates that change, which has no migration.
const PRE_NAMESPACE_REGISTRY_TABLE: &str = "es_topics_projections";

fn refusal(storage: &Storage, found: &BTreeSet<String>, tables: &[&str]) -> anyhow::Error {
    let hint = if found.contains(PRE_NAMESPACE_REGISTRY_TABLE) {
        format!(
            ". {PRE_NAMESPACE_REGISTRY_TABLE} is the topic registry from before ADR 0021 (now \
             {}); this store predates that change and must be wiped",
            crate::topic::REGISTRY_TABLE
        )
    } else {
        String::new()
    };
    anyhow::anyhow!(
        "{:?} holds tables {found:?}: not empty, and not all of {tables:?} with no other \
         {CORE_PREFIX}* or {CORE_NAMESPACE_PREFIX}* table; refusing to treat it as this group's \
         db{hint}",
        storage.name
    )
}

/// The freshness rule: what schema `open` accepts, and as what. `None` refuses the db.
///
/// - No tables at all is [`Freshness::Created`].
/// - Every `core` table present, and no other core table ([`is_core_table`]) except the
///   [`OPTIONAL_CORE_TABLES`], is [`Freshness::Opened`].
///   Tables without a core prefix are allowed, so projection tables `apply()` creates do not lock a
///   member out of its own db.
/// - Anything else is refused: some but not all of the core tables (init is one transaction, so
///   we never wrote that), an `es_` table we do not know (a newer or foreign core schema), or
///   tables and no core set at all (someone else's db, the wrong-path mistake an identity check
///   exists to catch).
///
/// This is the place to relax or extend when the core schema first migrates: a known older core
/// set would be recognised here and upgraded rather than refused.
fn classify_schema(found: &BTreeSet<String>, core: &[&str]) -> Option<Freshness> {
    debug_assert!(!core.is_empty(), "with no core tables, any db would open");
    if found.is_empty() {
        return Some(Freshness::Created);
    }
    let has_every_core_table = core.iter().all(|table| found.contains(*table));
    let has_unknown_core_table = found.iter().any(|table| {
        is_core_table(table)
            && !core.contains(&table.as_str())
            && !OPTIONAL_CORE_TABLES.contains(&table.as_str())
    });
    (has_every_core_table && !has_unknown_core_table).then_some(Freshness::Opened)
}

const NAME: Ident = Ident::from_static("name");
const TYPE: Ident = Ident::from_static("type");

/// Every table in the db except the engine's own (see [`is_engine_table`]).
fn user_tables(conn: &Conn) -> Result<BTreeSet<String>, LimboError> {
    let mut names = BTreeSet::new();
    conn.select([NAME])
        .from(turso::SQLITE_SCHEMA)
        .where_(col(TYPE).eq(text_literal("table")))
        .query(|row| {
            let name = row.get::<String>(0)?;
            if !is_engine_table(&name) {
                names.insert(name);
            }
            Ok(())
        })?;
    Ok(names)
}

/// SQLite's `sqlite_*` and turso's `__turso_internal_*`, which MVCC bootstrap and `CREATE TYPE`
/// create. Not anyone's schema, so not part of the freshness check.
fn is_engine_table(name: &str) -> bool {
    turso_core::schema::RESERVED_TABLE_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// One raw SQL statement that [`Conn::execute`] and [`Conn::prepare`] accept. Test-only:
/// production code reaches the connection through `eaux-sql-builder`, which has no way to write a
/// raw string. Tests keep a raw path for literals that the builder's writers cannot produce, such
/// as a malformed row.
#[cfg(test)]
pub trait Statement {
    fn sql(&self) -> &Sql;
}

/// Raw SQL that does not start with a transaction-control keyword.
///
/// The check lives in the constructor, so unchecked SQL cannot reach a connection.
/// Transaction control belongs to [`Handle::begin`], [`Tx`] and [`Savepoint`] alone: a stray
/// `COMMIT` would end another consumer's transaction on the shared connection.
///
/// Only the leading keyword is checked, after whitespace and comments. A multi-statement string
/// whose *later* statement is `COMMIT` gets through. Production code does not use `Sql`: the
/// builder cannot write transaction control, and `Conn::control` is private to this module.
#[cfg(test)]
#[derive(Clone, Debug)]
pub struct Sql(String);

/// The leading keywords [`Sql::new`] refuses. `RELEASE` is here alongside `SAVEPOINT` because
/// releasing the outermost savepoint commits.
#[cfg(test)]
const TRANSACTION_CONTROL: &[&str] =
    &["BEGIN", "COMMIT", "ROLLBACK", "END", "SAVEPOINT", "RELEASE"];

#[cfg(test)]
impl Sql {
    pub fn new(sql: impl Into<String>) -> Result<Self, ForbiddenStatement> {
        let sql = sql.into();
        let keyword = leading_keyword(&sql);
        match TRANSACTION_CONTROL
            .iter()
            .find(|forbidden| forbidden.eq_ignore_ascii_case(keyword))
        {
            Some(forbidden) => Err(ForbiddenStatement { keyword: forbidden }),
            None => Ok(Self(sql)),
        }
    }
}

#[cfg(test)]
impl Statement for Sql {
    fn sql(&self) -> &Sql {
        self
    }
}

/// The first word of `sql`, skipping whitespace, `--` line comments, `/* */` block comments and
/// empty statements (`;`), which `execute` skips too.
///
/// An unterminated block comment runs to the end of the input, as in SQLite.
#[cfg(test)]
fn leading_keyword(sql: &str) -> &str {
    let mut rest = sql;
    loop {
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix(';') {
            rest = after;
        } else if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map_or("", |(_, next)| next);
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = after.split_once("*/").map_or("", |(_, next)| next);
        } else {
            break;
        }
    }
    let end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(rest.len());
    &rest[..end]
}

/// [`Sql::new`]'s refusal.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForbiddenStatement {
    keyword: &'static str,
}

#[cfg(test)]
impl std::fmt::Display for ForbiddenStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is transaction control; use the transaction guard instead",
            self.keyword
        )
    }
}

#[cfg(test)]
impl std::error::Error for ForbiddenStatement {}

#[cfg(test)]
impl From<ForbiddenStatement> for LimboError {
    fn from(e: ForbiddenStatement) -> Self {
        LimboError::InvalidArgument(e.to_string())
    }
}

/// What a [`Conn`] needs from the connection underneath it.
///
/// A seam so the guard's failure paths can be tested against a fake. turso has no hook to make
/// `ROLLBACK` fail on demand, and the fake also controls what a failed `COMMIT` leaves behind: a
/// transaction still open, or one already ended.
trait Backend: Send {
    fn execute(&self, sql: &str) -> Result<(), LimboError>;
    fn prepare(&self, sql: &str) -> Result<turso_core::Statement, LimboError>;
    /// Is a transaction open? A guard only rolls back one that is, so it never issues a
    /// `ROLLBACK` it does not own — after a `COMMIT` that failed and already rolled back, say.
    fn in_transaction(&self) -> bool;
    /// Turns turso's per-connection `query_only` on or off. While it is on, a statement that
    /// writes is refused when it is compiled.
    fn set_query_only(&self, on: bool);
}

impl Backend for Arc<turso_core::Connection> {
    fn execute(&self, sql: &str) -> Result<(), LimboError> {
        turso_core::Connection::execute(self, sql)
    }

    fn prepare(&self, sql: &str) -> Result<turso_core::Statement, LimboError> {
        turso_core::Connection::prepare(self, sql)
    }

    fn in_transaction(&self) -> bool {
        !self.get_auto_commit()
    }

    fn set_query_only(&self, on: bool) {
        turso_core::Connection::set_query_only(self, on)
    }
}

/// Opens another connection to the same db, for a [`View`].
type Connect = Arc<dyn Fn() -> Result<Box<dyn Backend>, LimboError> + Send + Sync>;

/// A connection that runs only checked statements.
///
/// Reached through a [`Tx`], a [`Savepoint`] or a [`Read`], each of which holds the mutex.
pub struct Conn {
    backend: Box<dyn Backend>,
    archive: Option<Arc<ArchiveSettings>>,
    bundles: Arc<BundleStore>,
}

impl Conn {
    /// This member's archive settings, if it has an archive.
    pub fn archive(&self) -> Option<&ArchiveSettings> {
        self.archive.as_deref()
    }

    /// This member's hot bundle files.
    pub fn bundles(&self) -> &Arc<BundleStore> {
        &self.bundles
    }

    /// Runs a raw statement.
    #[cfg(test)]
    pub fn execute(&self, statement: impl Statement) -> Result<(), LimboError> {
        self.backend.execute(&statement.sql().0)
    }

    /// Prepares a raw statement that borrows this connection.
    #[cfg(test)]
    pub fn prepare(&self, statement: impl Statement) -> Result<Prepared<'_>, LimboError> {
        Ok(Prepared {
            inner: self.backend.prepare(&statement.sql().0)?,
            _conn: PhantomData,
        })
    }

    /// Transaction control, which only this module issues.
    fn control(&self, sql: &str) -> Result<(), LimboError> {
        self.backend.execute(sql)
    }
}

/// A prepared statement, tied to the [`Conn`] borrow it came from.
///
/// A bare `turso_core::Statement` holds the connection and resets itself on drop, which can end a
/// transaction; alive past its guard, it would touch the shared connection without the mutex.
/// The borrow makes that a compile error: a [`Tx`] cannot commit while one is alive.
pub struct Prepared<'c> {
    inner: turso_core::Statement,
    _conn: PhantomData<&'c Conn>,
}

#[cfg(test)]
impl Prepared<'_> {
    pub fn bind_at(
        &mut self,
        index: NonZero<usize>,
        value: turso_core::Value,
    ) -> Result<(), LimboError> {
        self.inner.bind_at(index, value)
    }

    pub fn run_ignore_rows(&mut self) -> Result<(), LimboError> {
        self.inner.run_ignore_rows()
    }

    pub fn run_with_row_callback(
        &mut self,
        func: impl FnMut(&turso_core::Row) -> Result<(), LimboError>,
    ) -> Result<(), LimboError> {
        self.inner.run_with_row_callback(func)
    }
}

/// Empty, but present so the borrow lasts until the statement drops: without it, dropck would let
/// the borrow end at the last use and `inner`'s reset run after the guard is gone.
impl Drop for Prepared<'_> {
    fn drop(&mut self) {}
}

impl Connection for Conn {
    type Dialect = Turso;
    type Error = LimboError;
    type Prepared<'c> = Prepared<'c>;

    /// The statement borrows this connection, so it cannot be stepped or dropped after the guard
    /// that holds the mutex is gone.
    fn prepare<'c>(&'c self, sql: &eaux_sql_builder::Sql) -> Result<Prepared<'c>, LimboError> {
        Ok(Prepared {
            inner: self.backend.prepare(sql.as_str())?,
            _conn: PhantomData,
        })
    }
}

impl eaux_sql_builder::Prepared for Prepared<'_> {
    type Error = LimboError;
    type Row = turso_core::Row;

    fn bind(&mut self, index: NonZeroUsize, value: Value) -> Result<(), LimboError> {
        // The blob is moved into turso's value, not copied.
        let value = match value {
            Value::Null => turso_core::Value::Null,
            Value::Integer(i) => turso_core::Value::from_i64(i),
            Value::Real(f) => turso_core::Value::from_f64(f),
            Value::Text(s) => turso_core::Value::build_text(s),
            Value::Blob(b) => turso_core::Value::Blob(b),
        };
        self.inner.bind_at(index, value)
    }

    fn run(&mut self) -> Result<(), LimboError> {
        self.inner.run_ignore_rows()
    }

    fn run_with_rows(
        &mut self,
        on_row: impl FnMut(&turso_core::Row) -> Result<(), LimboError>,
    ) -> Result<(), LimboError> {
        self.inner.run_with_row_callback(on_row)
    }
}

/// The turso builder, started from a [`Conn`]. Every guard ([`Tx`], [`Savepoint`], [`Read`],
/// [`View`]) dereferences to `Conn`, so `tx.delete().from(..).where_(..).execute()` works on each.
/// Each method passes the connection to the builder, which keeps it for `execute` and `query`.
pub trait SqlExt: Connection<Dialect = Turso> + Sized {
    fn select<const N: usize>(
        &self,
        columns: [impl Into<Expr>; N],
    ) -> turso::Select<&Self, Projected> {
        turso::select(self, columns)
    }

    fn with_recursive(&self, cte: Cte) -> turso::With<&Self> {
        turso::with_recursive(self, cte)
    }

    fn insert_into(&self, table: impl Into<Ident>) -> turso::InsertStart<&Self> {
        turso::insert_into(self, table)
    }

    fn update(&self, table: impl Into<Ident>) -> turso::UpdateStart<&Self> {
        turso::update(self, table)
    }

    fn delete(&self) -> turso::DeleteStart<&Self> {
        turso::delete(self)
    }

    fn create_table(&self, name: impl Into<Ident>) -> turso::CreateTableStart<&Self> {
        turso::create_table(self, name)
    }

    fn create_index(&self, name: impl Into<Ident>) -> turso::CreateIndexStart<&Self> {
        turso::create_index(self, name)
    }

    fn drop_table(&self, name: impl Into<Ident>) -> turso::DropTable<&Self> {
        turso::drop_table(self, name)
    }
}

impl SqlExt for Conn {}

/// The opened group db, from which each consumer takes its own [`Handle`].
pub struct GroupDb {
    conn: Arc<Mutex<Conn>>,
    poison: Arc<Poison>,
    connect: Connect,
    archive: Option<Arc<ArchiveSettings>>,
    bundles: Arc<BundleStore>,
}

impl GroupDb {
    fn new(
        backend: Box<dyn Backend>,
        connect: Connect,
        archive: Option<Arc<ArchiveSettings>>,
        bundles: Arc<BundleStore>,
    ) -> Self {
        Self {
            conn: Arc::new(Mutex::new(Conn {
                backend,
                archive: archive.clone(),
                bundles: bundles.clone(),
            })),
            poison: Arc::new(Poison::default()),
            connect,
            archive,
            bundles,
        }
    }

    /// A handle for one consumer, labelled `consumer` in every log line its guards emit. A
    /// poison error says which consumer poisoned the db and how, whichever handle reports it.
    /// Every handle shares one connection today.
    pub fn handle(&self, consumer: &'static str) -> Handle {
        Handle {
            conn: self.conn.clone(),
            poison: self.poison.clone(),
            connect: self.connect.clone(),
            archive: self.archive.clone(),
            bundles: self.bundles.clone(),
            consumer,
        }
    }
}

/// Set, with what happened, when the connection's transaction state can no longer be trusted:
/// a rollback failed, a checkpoint failure left a commit's transaction open, or a savepoint's
/// enclosing transaction ended before its explicit rollback, so that later statements would run
/// in autocommit. tokio mutexes do not poison, so this is ours.
#[derive(Default)]
struct Poison(OnceLock<String>);

impl Poison {
    fn check(&self) -> Result<(), LimboError> {
        match self.0.get() {
            Some(reason) => Err(LimboError::InternalError(format!(
                "group storage is poisoned: {reason}; reopen the db"
            ))),
            None => Ok(()),
        }
    }

    fn set(&self, reason: String) {
        // The first poisoner is the one worth naming; a later one changes nothing.
        let _ = self.0.set(reason);
    }
}

/// One consumer's access to the group db.
///
/// Poisoned when the connection's transaction state can no longer be trusted (see [`Poison`]
/// for the causes), so every later [`Self::begin`] and [`Self::read`], on every handle, errors
/// until the db is reopened.
#[derive(Clone)]
pub struct Handle {
    conn: Arc<Mutex<Conn>>,
    poison: Arc<Poison>,
    connect: Connect,
    archive: Option<Arc<ArchiveSettings>>,
    bundles: Arc<BundleStore>,
    consumer: &'static str,
}

impl Handle {
    /// This member's archive settings, if it has an archive.
    pub fn archive(&self) -> Option<&ArchiveSettings> {
        self.archive.as_deref()
    }

    /// This member's hot bundle files.
    pub fn bundles(&self) -> &Arc<BundleStore> {
        &self.bundles
    }

    /// Takes the mutex and issues `BEGIN`.
    pub async fn begin(&self) -> Result<Tx, LimboError> {
        Tx::begin(
            self.conn.clone().lock_owned().await,
            self.poison.clone(),
            self.consumer,
        )
    }

    /// Takes the mutex, without a transaction.
    ///
    /// Reads take the same mutex as writes: on the shared connection, a read outside it would see
    /// an open transaction's uncommitted writes and interleave with its statements.
    ///
    /// Poison is checked once the mutex is held, as [`Self::begin`] does, so a read queued behind
    /// a transaction whose rollback fails is refused rather than handed the stuck connection.
    pub async fn read(&self) -> Result<Read, LimboError> {
        Read::new(self.conn.clone().lock_owned().await, &self.poison)
    }

    /// Opens a [`View`] on a connection of its own. Its snapshot of the db is taken by its first
    /// read, not here.
    pub fn view(&self) -> Result<View, LimboError> {
        self.poison.check()?;
        let backend = (self.connect)()?;
        backend.set_query_only(true);
        let conn = Conn {
            backend,
            archive: self.archive.clone(),
            bundles: self.bundles.clone(),
        };
        conn.control("BEGIN")?;
        Ok(View {
            conn,
            consumer: self.consumer,
        })
    }

    #[cfg(test)]
    pub(crate) fn blocking_begin(&self) -> Result<Tx, LimboError> {
        Tx::begin(
            self.conn.clone().blocking_lock_owned(),
            self.poison.clone(),
            self.consumer,
        )
    }

    #[cfg(test)]
    pub(crate) fn blocking_read(&self) -> Result<Read, LimboError> {
        Read::new(self.conn.clone().blocking_lock_owned(), &self.poison)
    }
}

/// Rolls back `conn`'s open transaction, if it has one, poisoning on failure.
fn roll_back(conn: &Conn, poison: &Poison, consumer: &'static str) -> Result<(), LimboError> {
    if !conn.backend.in_transaction() {
        return Ok(());
    }
    conn.control("ROLLBACK").inspect_err(|e| {
        poison.set(format!("a {consumer} rollback failed"));
        tracing::error!(
            error = %e,
            consumer,
            "rollback failed; group storage is poisoned until reopened"
        );
    })
}

/// A transaction on the group db, holding the mutex until it ends.
///
/// [`Self::commit`] consumes it. Dropped uncommitted — by `?`, an early return, a panic or a
/// cancelled future — it rolls back, if the transaction is still open, and releases the mutex.
///
/// After any statement through it returns an error, drop the `Tx` instead of reusing it: turso
/// may have ended the transaction on that error, and later statements would then run in
/// autocommit.
pub struct Tx {
    guard: OwnedMutexGuard<Conn>,
    poison: Arc<Poison>,
    consumer: &'static str,
    open: bool,
    savepoints: u64,
}

impl Tx {
    fn begin(
        guard: OwnedMutexGuard<Conn>,
        poison: Arc<Poison>,
        consumer: &'static str,
    ) -> Result<Self, LimboError> {
        poison.check()?;
        // The last holder may have been a `Read`, which left the connection query-only.
        guard.backend.set_query_only(false);
        guard.control("BEGIN")?;
        Ok(Self {
            guard,
            poison,
            consumer,
            open: true,
            savepoints: 0,
        })
    }

    /// Commits. A failed `COMMIT` rolls back before returning its error.
    ///
    /// Refused if the handle was poisoned during this transaction — a savepoint whose rollback
    /// failed leaves writes that were meant to be undone.
    ///
    /// A `CheckpointFailed` error is not a failed commit: turso raises it when the commit is
    /// already durable in the WAL and only the checkpoint after it failed, so it is logged and the
    /// commit reported as done — provided the transaction did end. If the connection is still
    /// inside it, nobody owns that transaction any more, so the handle is poisoned.
    pub fn commit(mut self) -> Result<(), LimboError> {
        let consumer = self.consumer;
        if let Err(e) = self.poison.check() {
            tracing::error!(error = %e, consumer, "commit refused: group storage is poisoned");
            return Err(e);
        }
        self.open = false;
        match self.guard.control("COMMIT") {
            Ok(()) => Ok(()),
            Err(LimboError::CheckpointFailed(e)) if !self.guard.backend.in_transaction() => {
                tracing::error!(
                    error = %e,
                    consumer,
                    "commit is durable in the WAL; the checkpoint after it failed"
                );
                Ok(())
            }
            Err(e @ LimboError::CheckpointFailed(_)) => {
                self.poison.set(format!(
                    "a {consumer} commit's checkpoint failed and left the transaction open"
                ));
                tracing::error!(
                    error = %e,
                    consumer,
                    "checkpoint failed and left the transaction open; group storage is poisoned \
                     until reopened"
                );
                Err(e)
            }
            Err(e) => {
                tracing::error!(error = %e, consumer, "commit failed; rolling back");
                // A rollback failure is logged and poisons; the commit error is the one to return.
                let _ = roll_back(&self.guard, &self.poison, consumer);
                Err(e)
            }
        }
    }

    /// Rolls back without the drop warning, for an intended abandonment.
    pub(crate) fn rollback(mut self) -> Result<(), LimboError> {
        self.open = false;
        roll_back(&self.guard, &self.poison, self.consumer)
    }

    /// A nested savepoint inside this transaction.
    pub fn savepoint(&mut self) -> Result<Savepoint<'_>, LimboError> {
        self.savepoints += 1;
        let name = format!("sp_{}", self.savepoints);
        self.guard.control(&format!("SAVEPOINT {name}"))?;
        Ok(Savepoint {
            conn: &self.guard,
            poison: &self.poison,
            consumer: self.consumer,
            name,
            open: true,
        })
    }
}

impl Deref for Tx {
    type Target = Conn;

    fn deref(&self) -> &Conn {
        &self.guard
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        if !self.open {
            return;
        }
        if !self.guard.backend.in_transaction() {
            tracing::error!(
                consumer = self.consumer,
                "transaction dropped uncommitted after it had already ended; nothing was rolled \
                 back"
            );
            return;
        }
        tracing::warn!(
            consumer = self.consumer,
            "transaction dropped uncommitted; rolling back"
        );
        let _ = roll_back(&self.guard, &self.poison, self.consumer);
    }
}

/// A savepoint inside a [`Tx`]: [`Self::release`] keeps its writes, [`Self::rollback`] or a drop
/// undoes them and leaves the enclosing transaction open.
pub struct Savepoint<'tx> {
    conn: &'tx Conn,
    poison: &'tx Poison,
    consumer: &'static str,
    name: String,
    open: bool,
}

impl Savepoint<'_> {
    /// Keeps the savepoint's writes in the enclosing transaction. A failed `RELEASE` rolls the
    /// savepoint back, if the enclosing transaction is still open, before returning its error.
    pub fn release(mut self) -> Result<(), LimboError> {
        self.open = false;
        let released = self.conn.control(&format!("RELEASE {}", self.name));
        if let Err(e) = &released {
            if self.conn.backend.in_transaction() {
                tracing::error!(
                    error = %e,
                    consumer = self.consumer,
                    savepoint = %self.name,
                    "release failed; rolling back"
                );
                let _ = self.undo();
            } else {
                tracing::error!(
                    error = %e,
                    consumer = self.consumer,
                    savepoint = %self.name,
                    "release failed after its enclosing transaction ended; nothing was rolled back"
                );
            }
        }
        released
    }

    /// Undoes the savepoint's writes. Calling it is routine, not a failure: an atomic bundle's
    /// rejection takes it.
    ///
    /// If the enclosing transaction has already ended, the caller's later statements would run
    /// in autocommit, outside the guard. So that case is logged, poisons the handle, and returns
    /// an error, rather than reporting an undo that did not happen.
    pub fn rollback(mut self) -> Result<(), LimboError> {
        self.open = false;
        if !self.conn.backend.in_transaction() {
            self.poison.set(format!(
                "a {} savepoint's enclosing transaction ended before its rollback",
                self.consumer
            ));
            tracing::error!(
                consumer = self.consumer,
                savepoint = %self.name,
                "savepoint rollback found no enclosing transaction; group storage is poisoned \
                 until reopened"
            );
            return Err(LimboError::InternalError(format!(
                "savepoint {} has no enclosing transaction to roll back in",
                self.name
            )));
        }
        self.undo()
    }

    /// `ROLLBACK TO` then `RELEASE`, which together discard the savepoint.
    ///
    /// Skipped when the enclosing transaction has already ended, since the savepoint went with
    /// it. Every caller checks for that case first and reports it, so the skip only guards
    /// against issuing a `ROLLBACK TO` that no transaction owns.
    fn undo(&self) -> Result<(), LimboError> {
        if !self.conn.backend.in_transaction() {
            return Ok(());
        }
        self.conn
            .control(&format!("ROLLBACK TO {}", self.name))
            .and_then(|()| self.conn.control(&format!("RELEASE {}", self.name)))
            .inspect_err(|e| {
                self.poison
                    .set(format!("a {} savepoint rollback failed", self.consumer));
                tracing::error!(
                    error = %e,
                    consumer = self.consumer,
                    savepoint = %self.name,
                    "savepoint rollback failed; group storage is poisoned until reopened"
                );
            })
    }
}

impl Deref for Savepoint<'_> {
    type Target = Conn;

    fn deref(&self) -> &Conn {
        self.conn
    }
}

impl Drop for Savepoint<'_> {
    fn drop(&mut self) {
        if !self.open {
            return;
        }
        if !self.conn.backend.in_transaction() {
            tracing::error!(
                consumer = self.consumer,
                savepoint = %self.name,
                "savepoint dropped unreleased after its enclosing transaction ended; nothing was \
                 rolled back"
            );
            return;
        }
        tracing::warn!(
            consumer = self.consumer,
            savepoint = %self.name,
            "savepoint dropped unreleased; rolling back"
        );
        let _ = self.undo();
    }
}

/// The mutex, held for reads outside a transaction.
///
/// The connection is query-only while a `Read` holds it. A statement that writes — `INSERT`,
/// `UPDATE`, `DELETE`, DDL, or a pragma that writes the db, such as `user_version` — fails when
/// turso compiles it, with "Cannot execute write statement in query_only mode", so no write runs
/// in autocommit. Writes belong in a [`Tx`]. A pragma that only changes a connection setting,
/// such as `foreign_keys`, is not a write and still runs.
///
/// `Read::new` turns `query_only` on and `Tx::begin` turns it off, so whichever guard takes the
/// mutex sets the mode that it needs, and a `Read` that is dropped or panics cannot leave a later
/// `Tx` read-only.
///
/// This guards against mistakes, not hostile code: `PRAGMA query_only = 0` through a `Read` turns
/// it off again. `turso-conformance/tests/claim_query_only_refuses_writes.rs` pins the turso
/// behaviour that this relies on.
pub struct Read {
    guard: OwnedMutexGuard<Conn>,
}

impl Read {
    fn new(guard: OwnedMutexGuard<Conn>, poison: &Poison) -> Result<Self, LimboError> {
        poison.check()?;
        guard.backend.set_query_only(true);
        Ok(Self { guard })
    }
}

impl Deref for Read {
    type Target = Conn;

    fn deref(&self) -> &Conn {
        &self.guard
    }
}

/// A read transaction on a connection of its own, outside the mutex.
///
/// turso keeps a WAL snapshot per connection, so a `View` goes on seeing the db as it was at its
/// first read while the shared connection commits. That is what lets a checkpoint stream out of
/// a consistent state without holding the mutex that `apply()` needs. The cost is the WAL: no
/// WAL checkpoint can copy frames back past an open view, so the WAL grows until the view drops.
///
/// Dropping it rolls the read transaction back. A view cannot write, so a failed rollback leaves
/// nothing behind on the shared connection, and does not poison the db.
pub struct View {
    conn: Conn,
    consumer: &'static str,
}

impl Deref for View {
    type Target = Conn;

    fn deref(&self) -> &Conn {
        &self.conn
    }
}

impl Drop for View {
    fn drop(&mut self) {
        if !self.conn.backend.in_transaction() {
            return;
        }
        if let Err(e) = self.conn.control("ROLLBACK") {
            tracing::warn!(error = %e, consumer = self.consumer, "ending a view failed");
        }
    }
}

/// A `MemoryIO` storage under a name no other test shares.
///
/// Unique because turso keeps a process-wide registry of open dbs keyed by name for `MemoryIO`,
/// and tests run in parallel in one process: two tests opening the same name would share a db.
#[cfg(test)]
pub(crate) fn scratch_storage() -> Storage {
    Storage::new(
        Arc::new(turso_core::MemoryIO::new()),
        format!("{}.db", uuid::Uuid::now_v7()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use eaux_sql_builder::{Column, ColumnType, Detached};
    use std::sync::Mutex as StdMutex;

    const T: Ident = Ident::from_static("t");
    const K: Ident = Ident::from_static("k");

    /// `CREATE TABLE t (k INTEGER PRIMARY KEY)`, as an init script.
    fn init_t() -> Vec<TursoStatement<NoRows>> {
        vec![turso::create_table(Detached, T)
            .column(Column::new(K, ColumnType::Integer).primary_key())
            .build()]
    }

    /// `CREATE TABLE name (x INTEGER)`.
    fn create_x(name: &'static str) -> TursoStatement<NoRows> {
        turso::create_table(Detached, Ident::from_static(name))
            .column(Column::new(Ident::from_static("x"), ColumnType::Integer))
            .build()
    }

    /// A one-table db, so the guard tests need no RAFT schema.
    fn scratch_db() -> Handle {
        let (db, freshness) =
            open(&scratch_storage(), &["t"], &init_t(), &[], |_, _| Ok(())).expect("open");
        assert_eq!(freshness, Freshness::Created);
        db.handle("test")
    }

    fn sql(sql: &str) -> Sql {
        Sql::new(sql).expect("not transaction control")
    }

    fn insert(conn: &Conn, k: i64) {
        conn.execute(sql(&format!("INSERT INTO t (k) VALUES ({k})")))
            .expect("insert");
    }

    async fn keys(db: &Handle) -> Vec<i64> {
        keys_in(&db.read().await.expect("read"))
    }

    fn keys_in(conn: &Conn) -> Vec<i64> {
        let mut stmt = conn
            .prepare(sql("SELECT k FROM t ORDER BY k"))
            .expect("prepare");
        let mut keys = Vec::new();
        stmt.run_with_row_callback(|row| {
            keys.push(row.get::<i64>(0)?);
            Ok(())
        })
        .expect("step");
        keys
    }

    // --- connection settings ---

    /// The builder quotes every name, so a missing column must fail to prepare rather than read as
    /// a string. This needs `set_dqs_dml(false)` on the main connection and on a view's.
    #[tokio::test]
    async fn a_quoted_name_that_matches_no_column_fails_to_prepare() {
        let db = scratch_db();
        let bad = || sql(r#"SELECT "no_such_col" FROM t"#);
        db.read()
            .await
            .expect("read")
            .prepare(bad())
            .map(drop)
            .expect_err("the main connection must refuse a missing column");
        db.view()
            .expect("view")
            .prepare(bad())
            .map(drop)
            .expect_err("a view's connection must refuse a missing column");
    }

    // --- views ---

    /// A checkpoint streams out of a view while `apply()` commits on the shared connection, so
    /// the view must keep the state of its first read, and must not block those commits.
    #[tokio::test]
    async fn a_view_keeps_its_first_read_while_the_shared_connection_commits() {
        let dir = tempfile::tempdir().expect("tempdir");
        for storage in [scratch_storage(), platform_storage(dir.path())] {
            let (db, _) = open(&storage, &["t"], &init_t(), &[], |_, _| Ok(())).expect("open");
            let db = db.handle("test");
            let tx = db.begin().await.expect("begin");
            insert(&tx, 1);
            tx.commit().expect("commit");

            let view = db.view().expect("view");
            assert_eq!(keys_in(&view), [1]);
            for k in 2..50 {
                let tx = db.begin().await.expect("begin");
                insert(&tx, k);
                tx.commit().expect("a commit while a view is open");
            }
            assert_eq!(keys_in(&view), [1], "{}", storage.name);
            assert_eq!(keys(&db).await.len(), 49);
            drop(view);

            assert_eq!(keys_in(&db.view().expect("view")).len(), 49);
        }
    }

    // --- open: freshness is schema presence ---

    fn platform_storage(dir: &std::path::Path) -> Storage {
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().expect("platform io"));
        Storage::new(io, dir.join("group.db").to_str().expect("utf8"))
    }

    /// Writes `sql` into the db at `storage` with plain turso, as some other program would.
    fn prepopulate(storage: &Storage, sql: &str) {
        let db = turso_core::Database::open(
            storage.io.clone(),
            &storage.name,
            turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect)),
        )
        .expect("open raw");
        db.connect().expect("connect").execute(sql).expect("seed");
    }

    fn open_group(storage: &Storage) -> anyhow::Result<Freshness> {
        crate::storage::open(storage, uuid::Uuid::nil(), uuid::Uuid::nil())
            .map(|(_, _, freshness)| freshness)
    }

    #[test]
    fn a_name_with_nothing_behind_it_is_created_and_then_opened() {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = platform_storage(dir.path());

        assert_eq!(
            open_group(&storage).expect("first open"),
            Freshness::Created
        );
        assert_eq!(open_group(&storage).expect("reopen"), Freshness::Opened);
    }

    /// The SDK makes no directories: a parent that must exist is the host's concern.
    #[test]
    fn a_name_under_a_missing_directory_is_not_created() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("missing");
        let storage = platform_storage(&missing);

        let err = open_group(&storage).expect_err("the parent does not exist");
        assert!(err.to_string().contains("group.db"), "{err}");
        assert!(!missing.exists(), "open must not create the directory");
    }

    /// `init` and `tables` drifting apart fails the first open, not the first restart.
    #[test]
    fn init_that_does_not_create_exactly_the_core_tables_is_refused() {
        for (tables, init) in [
            (&["es_a", "es_b"][..], vec![create_x("es_a")]),
            (&["es_a"][..], vec![create_x("es_a"), create_x("es_b")]),
        ] {
            let storage = scratch_storage();
            assert!(
                open(&storage, tables, &init, &[], |_, _| Ok(())).is_err(),
                "the init does not match the core list"
            );
            let (_, freshness) = open(&storage, &["es_a"], &[create_x("es_a")], &[], |_, _| Ok(()))
                .expect("the refused init was rolled back");
            assert_eq!(freshness, Freshness::Created);
        }
    }

    /// An `on_open` failure on a fresh db rolls the schema back with it, so a row `on_open`
    /// writes can never be missing from a schema that committed.
    #[test]
    fn an_on_open_failure_rolls_back_the_init() {
        let storage = scratch_storage();
        let err = open(
            &storage,
            &["es_a"],
            &[create_x("es_a")],
            &[],
            |_, freshness| {
                assert_eq!(freshness, Freshness::Created);
                anyhow::bail!("on_open refused")
            },
        )
        .err()
        .expect("the on_open error is returned");
        assert!(err.to_string().contains("on_open refused"), "{err}");

        let (_, freshness) = open(&storage, &["es_a"], &[create_x("es_a")], &[], |_, _| Ok(()))
            .expect("the init was rolled back");
        assert_eq!(freshness, Freshness::Created);
    }

    /// turso creates the file on open, so a file that exists but holds nothing — a crash between
    /// creation and init, or a stray `touch` — must still count as fresh.
    #[test]
    fn an_empty_file_is_created() {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = platform_storage(dir.path());
        std::fs::File::create(&storage.name).expect("empty file");

        assert_eq!(open_group(&storage).expect("open"), Freshness::Created);
    }

    /// turso refuses to create `__turso_internal_*` tables through SQL, so this checks the filter
    /// rather than seeding one.
    #[test]
    fn the_engines_own_tables_are_not_counted() {
        for name in [
            "sqlite_sequence",
            "__turso_internal_mvcc_meta",
            "__turso_internal_types",
        ] {
            assert!(is_engine_table(name), "{name}");
        }
        for name in ["es_raft_log", "invoices", "turso_internal"] {
            assert!(!is_engine_table(name), "{name}");
        }
    }

    /// The freshness rule polices `es_` tables only, so a core table must carry the prefix.
    #[test]
    fn every_core_table_carries_the_core_prefix() {
        for table in crate::storage::log::TABLES
            .iter()
            .chain(crate::storage::state_machine::TABLES)
        {
            assert!(table.starts_with(CORE_PREFIX), "{table}");
        }
    }

    /// Tables and no core set at all: someone else's db, at the wrong path.
    #[test]
    fn a_db_holding_only_someone_elses_tables_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = platform_storage(dir.path());
        prepopulate(&storage, "CREATE TABLE invoices (id INTEGER PRIMARY KEY)");

        let err = open_group(&storage).expect_err("a foreign schema must not open");
        assert!(err.to_string().contains("invoices"), "{err}");
    }

    /// Init is one transaction, so a partial set of our tables was never written by us.
    #[test]
    fn a_db_holding_only_some_of_our_tables_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = platform_storage(dir.path());
        prepopulate(
            &storage,
            "CREATE TABLE es_raft_log (log_index INTEGER PRIMARY KEY, meta_json BLOB NOT NULL, payload BLOB)",
        );

        open_group(&storage).expect_err("a partial schema must not open");
    }

    /// The core set is every consumer's tables together, so a db missing only the last one added
    /// (`es_link_edges`, from a build that predates it) is partial too.
    #[test]
    fn a_db_missing_only_the_link_edges_table_is_refused() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, "DROP TABLE es_link_edges");

        let err = open_group(&storage).expect_err("a partial schema must not open");
        assert!(err.to_string().contains("es_link_edges"), "{err}");
    }

    /// An `es_` table outside the core list is a core schema this build does not know.
    #[test]
    fn a_db_holding_our_tables_and_an_unknown_core_table_is_refused() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, "CREATE TABLE es_foo (x)");

        let err = open_group(&storage).expect_err("an unknown es_ table must not open");
        assert!(err.to_string().contains("es_foo"), "{err}");
    }

    /// A table in the core's namespace that this build does not know is refused too: a user
    /// projection type can never be in that namespace.
    #[test]
    fn a_db_holding_our_tables_and_an_unknown_core_namespace_table_is_refused() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, r#"CREATE TABLE "es.foo_projections" (x)"#);

        let err = open_group(&storage).expect_err("an unknown es. table must not open");
        assert!(err.to_string().contains("es.foo_projections"), "{err}");
        assert!(!err.to_string().contains("must be wiped"), "{err}");
    }

    /// A store written before ADR 0021 holds the old registry table. The refusal names it and
    /// says that the store must be wiped, since there is no migration.
    #[test]
    fn a_db_holding_the_registry_from_before_namespaces_is_refused_with_a_hint() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, "CREATE TABLE es_topics_projections (x)");

        let err = open_group(&storage).expect_err("the old registry table must not open");
        let message = err.to_string();
        assert!(message.contains("es_topics_projections"), "{message}");
        assert!(message.contains("must be wiped"), "{message}");
    }

    /// A namespaced projection table is not ours to police.
    #[test]
    fn a_db_holding_our_tables_and_a_namespaced_projection_table_is_opened() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, r#"CREATE TABLE "metrics.health_projections" (x)"#);

        assert_eq!(open_group(&storage).expect("reopen"), Freshness::Opened);
    }

    /// The registry's table and the projection staging table are created after the core tables,
    /// and a db that holds them opens.
    #[test]
    fn a_db_holding_the_optional_core_tables_is_opened() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        for table in OPTIONAL_CORE_TABLES {
            prepopulate(
                &storage,
                &format!("CREATE TABLE {} (x)", crate::topic::quote_identifier(table)),
            );
        }

        assert_eq!(open_group(&storage).expect("reopen"), Freshness::Opened);
    }

    /// Tables without the prefix are not ours to police: projection tables live beside the core.
    #[test]
    fn a_db_holding_our_tables_and_a_projection_table_is_opened() {
        let storage = scratch_storage();
        open_group(&storage).expect("create");
        prepopulate(&storage, "CREATE TABLE widget_projections (x)");

        assert_eq!(open_group(&storage).expect("reopen"), Freshness::Opened);
    }

    // --- the guard ---

    #[tokio::test]
    async fn a_committed_transaction_keeps_its_rows() {
        let db = scratch_db();
        let tx = db.begin().await.expect("begin");
        insert(&tx, 1);
        tx.commit().expect("commit");

        assert_eq!(keys(&db).await, vec![1]);
    }

    #[tokio::test]
    async fn an_uncommitted_drop_rolls_back_and_releases() {
        let db = scratch_db();
        {
            let tx = db.begin().await.expect("begin");
            insert(&tx, 1);
        }

        assert!(keys(&db).await.is_empty());
        db.begin().await.expect("the next begin succeeds");
    }

    #[tokio::test]
    async fn a_panic_inside_a_transaction_rolls_back_and_releases() {
        let db = scratch_db();
        let task = tokio::spawn({
            let db = db.clone();
            async move {
                let tx = db.begin().await.expect("begin");
                insert(&tx, 1);
                panic!("deliberate panic while the guard is held");
            }
        });
        assert!(task.await.expect_err("the task panics").is_panic());

        assert!(keys(&db).await.is_empty());
        db.begin().await.expect("the next begin succeeds");
    }

    /// The property that justifies the guard. A cancelled future runs its destructors at the
    /// `.await` it was parked on, so the guard rolls back exactly as it would for `?`.
    #[tokio::test]
    async fn aborting_a_task_holding_a_transaction_leaves_no_rows_and_no_stuck_mutex() {
        let db = scratch_db();
        let (inside, entered) = tokio::sync::oneshot::channel();
        let task = tokio::spawn({
            let db = db.clone();
            async move {
                let tx = db.begin().await.expect("begin");
                insert(&tx, 1);
                insert(&tx, 2);
                inside.send(()).expect("signal");
                std::future::pending::<()>().await;
                tx.commit().expect("never reached");
            }
        });
        entered
            .await
            .expect("the task reached its open transaction");
        task.abort();
        assert!(task.await.expect_err("the task is aborted").is_cancelled());

        let tx = tokio::time::timeout(std::time::Duration::from_secs(5), db.begin())
            .await
            .expect("the mutex was released")
            .expect("begin");
        drop(tx);
        assert!(keys(&db).await.is_empty(), "no partial rows survive");
    }

    #[tokio::test]
    async fn every_handle_shares_one_transaction_mutex() {
        let (db, _) =
            open(&scratch_storage(), &["t"], &init_t(), &[], |_, _| Ok(())).expect("open");
        let (first, second) = (db.handle("test"), db.handle("test"));

        let tx = first.begin().await.expect("begin");
        insert(&tx, 1);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), second.read())
                .await
                .is_err(),
            "a read on another handle must wait for the open transaction"
        );
        drop(tx);

        assert!(keys(&second).await.is_empty());
    }

    // --- the read guard ---

    fn is_query_only_refusal(e: &LimboError) -> bool {
        e.to_string().contains("query_only")
    }

    /// Without `query_only`, the insert would run in autocommit and survive the `Read`.
    #[tokio::test]
    async fn a_write_through_a_read_is_refused_and_reads_still_work() {
        let db = scratch_db();
        let tx = db.begin().await.expect("begin");
        insert(&tx, 1);
        tx.commit().expect("commit");

        {
            let read = db.read().await.expect("read");
            let err = read
                .execute(sql("INSERT INTO t (k) VALUES (2)"))
                .expect_err("a write through a Read is refused");
            assert!(is_query_only_refusal(&err), "{err}");
            let err = read
                .prepare(sql("DELETE FROM t"))
                .err()
                .expect("a write prepared through a Read is refused");
            assert!(is_query_only_refusal(&err), "{err}");

            assert_eq!(keys_in(&read), vec![1], "a read through a Read is allowed");
        }

        assert_eq!(keys(&db).await, vec![1], "the refused writes left nothing");
    }

    /// `query_only` is per connection, and every handle shares one, so a `Tx` must turn it off.
    #[tokio::test]
    async fn a_transaction_after_a_read_can_write() {
        let db = scratch_db();
        drop(db.read().await.expect("read"));

        let tx = db.begin().await.expect("begin");
        insert(&tx, 1);
        tx.commit().expect("commit");

        assert_eq!(keys(&db).await, vec![1]);
    }

    // --- savepoints ---

    #[tokio::test]
    async fn a_savepoint_rolls_back_without_its_enclosing_transaction() {
        let db = scratch_db();
        let mut tx = db.begin().await.expect("begin");
        insert(&tx, 1);
        let sp = tx.savepoint().expect("savepoint");
        insert(&sp, 2);
        sp.rollback().expect("rollback");
        insert(&tx, 3);
        tx.commit().expect("commit");

        assert_eq!(keys(&db).await, vec![1, 3]);
    }

    #[tokio::test]
    async fn a_dropped_savepoint_rolls_back_and_a_released_one_keeps_its_rows() {
        let db = scratch_db();
        let mut tx = db.begin().await.expect("begin");
        {
            let sp = tx.savepoint().expect("savepoint");
            insert(&sp, 1);
        }
        let sp = tx.savepoint().expect("savepoint");
        insert(&sp, 2);
        sp.release().expect("release");
        tx.commit().expect("commit");

        assert_eq!(keys(&db).await, vec![2]);
    }

    #[tokio::test]
    async fn a_released_savepoint_still_goes_with_its_rolled_back_transaction() {
        let db = scratch_db();
        {
            let mut tx = db.begin().await.expect("begin");
            let sp = tx.savepoint().expect("savepoint");
            insert(&sp, 1);
            sp.release().expect("release");
        }

        assert!(keys(&db).await.is_empty());
    }

    // --- the checked statement ---

    #[test]
    fn transaction_control_is_refused_however_it_is_dressed() {
        for statement in [
            "BEGIN",
            "BEGIN CONCURRENT",
            "COMMIT",
            "ROLLBACK",
            "ROLLBACK TO sp_1",
            "END",
            "END TRANSACTION",
            "SAVEPOINT sp_1",
            "RELEASE sp_1",
            "begin;",
            "CoMmIt",
            "   \n\t rollback",
            "-- a comment\nCOMMIT",
            "/* a comment */ COMMIT",
            "/* one */ -- two\n  /* three */savepoint s",
            "/**/END",
            "; COMMIT",
            "/**/;\nrollback",
        ] {
            assert!(
                Sql::new(statement).is_err(),
                "{statement:?} must be refused"
            );
        }
    }

    #[test]
    fn ordinary_statements_are_accepted() {
        for statement in [
            "SELECT 1",
            "INSERT INTO t (k) VALUES (1)",
            "-- BEGIN\nSELECT 1",
            "/* COMMIT */ SELECT 1",
            "SELECT 'ROLLBACK'",
            "  pragma foreign_keys = ON",
            "BEGINNING",
        ] {
            assert!(
                Sql::new(statement).is_ok(),
                "{statement:?} must be accepted"
            );
        }
    }

    // --- failure paths ---

    /// A real `COMMIT` failure, with no fault injection: a deferred foreign key is checked only at
    /// commit.
    #[tokio::test]
    async fn a_commit_refused_by_turso_rolls_back_and_releases() {
        let (db, _) = open(
            &scratch_storage(),
            &["parent"],
            &[turso::create_table(Detached, Ident::from_static("parent"))
                .column(Column::new(Ident::from_static("id"), ColumnType::Integer).primary_key())
                .build()],
            &[],
            |_, _| Ok(()),
        )
        .expect("open");
        let db = db.handle("test");
        // The builder has no `DEFERRABLE INITIALLY DEFERRED`, so the child table is a raw
        // statement.
        let tx = db.begin().await.expect("begin");
        tx.execute(sql("CREATE TABLE child (parent_id INTEGER \
                 REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)"))
            .expect("create child");
        tx.commit().expect("commit");
        db.read()
            .await
            .expect("read")
            .execute(sql("PRAGMA foreign_keys = ON"))
            .expect("enable foreign keys");

        let tx = db.begin().await.expect("begin");
        tx.execute(sql("INSERT INTO child (parent_id) VALUES (1)"))
            .expect("a deferred violation is not reported yet");
        tx.commit()
            .expect_err("the deferred violation fails the commit");

        let tx = db.begin().await.expect("released, and not poisoned");
        let mut stmt = tx
            .prepare(sql("SELECT count(*) FROM child"))
            .expect("prepare");
        let mut count = None;
        stmt.run_with_row_callback(|row| {
            count = Some(row.get::<i64>(0)?);
            Ok(())
        })
        .expect("step");
        assert_eq!(count, Some(0), "the refused row was rolled back");
    }

    // turso offers no fault-injection seam to make `ROLLBACK` fail on demand, so poisoning, and the
    // commit-failure paths that depend on what a failed `COMMIT` leaves behind, run against a fake
    // behind `Backend`. Poisoning on a real-turso rollback failure is untested.

    #[derive(Default)]
    struct FakeState {
        in_transaction: bool,
        statements: Vec<String>,
        fail_commit: bool,
        /// A failed commit that takes the transaction with it, as some SQLite errors do.
        commit_failure_ends_transaction: bool,
        fail_rollback: bool,
        /// A commit that landed in the WAL before its checkpoint failed.
        commit_checkpoint_fails: bool,
        /// ...and left the connection inside the transaction.
        checkpoint_failure_keeps_transaction: bool,
        /// Fails the next `RELEASE` only, so the rollback that follows it can succeed.
        fail_next_release: bool,
    }

    #[derive(Clone, Default)]
    struct Fake(Arc<StdMutex<FakeState>>);

    impl Fake {
        fn set(&self, f: impl FnOnce(&mut FakeState)) {
            f(&mut self.0.lock().unwrap());
        }

        fn statements(&self) -> Vec<String> {
            self.0.lock().unwrap().statements.clone()
        }

        fn db(&self) -> GroupDb {
            GroupDb::new(
                Box::new(self.clone()),
                Arc::new(|| {
                    Err(LimboError::InternalError(
                        "the fake opens no other connection".into(),
                    ))
                }),
                None,
                Arc::new(BundleStore::in_memory()),
            )
        }
    }

    impl Backend for Fake {
        fn execute(&self, sql: &str) -> Result<(), LimboError> {
            let mut state = self.0.lock().unwrap();
            state.statements.push(sql.to_string());
            let fail = |what: &str| Err(LimboError::InternalError(format!("injected {what}")));
            match sql {
                "BEGIN" => state.in_transaction = true,
                "COMMIT" if state.commit_checkpoint_fails => {
                    state.in_transaction = state.checkpoint_failure_keeps_transaction;
                    return Err(LimboError::CheckpointFailed("injected".into()));
                }
                "COMMIT" if state.fail_commit => {
                    if state.commit_failure_ends_transaction {
                        state.in_transaction = false;
                    }
                    return fail("commit failure");
                }
                "COMMIT" => state.in_transaction = false,
                "ROLLBACK" if state.fail_rollback => return fail("rollback failure"),
                "ROLLBACK" => state.in_transaction = false,
                s if s.starts_with("ROLLBACK TO") && state.fail_rollback => {
                    return fail("rollback failure")
                }
                s if s.starts_with("RELEASE") && state.fail_next_release => {
                    state.fail_next_release = false;
                    return fail("release failure");
                }
                _ => {}
            }
            Ok(())
        }

        fn prepare(&self, _sql: &str) -> Result<turso_core::Statement, LimboError> {
            Err(LimboError::InternalError(
                "the fake prepares nothing".into(),
            ))
        }

        fn in_transaction(&self) -> bool {
            self.0.lock().unwrap().in_transaction
        }

        /// The fake runs no SQL, so it has nothing to refuse.
        fn set_query_only(&self, _on: bool) {}
    }

    #[tokio::test]
    async fn a_failed_commit_rolls_back_releases_and_returns_its_error() {
        let fake = Fake::default();
        fake.set(|s| s.fail_commit = true);
        let db = fake.db().handle("test");

        let tx = db.begin().await.expect("begin");
        tx.commit().expect_err("the commit failure is returned");

        assert_eq!(fake.statements(), ["BEGIN", "COMMIT", "ROLLBACK"]);
        fake.set(|s| s.fail_commit = false);
        db.begin()
            .await
            .expect("released, and not poisoned")
            .commit()
            .expect("commit");
    }

    #[tokio::test]
    async fn a_commit_failure_that_ended_the_transaction_issues_no_rollback() {
        let fake = Fake::default();
        fake.set(|s| {
            s.fail_commit = true;
            s.commit_failure_ends_transaction = true;
        });
        let db = fake.db().handle("test");

        db.begin()
            .await
            .expect("begin")
            .commit()
            .expect_err("the commit failure is returned");

        assert_eq!(fake.statements(), ["BEGIN", "COMMIT"]);
        db.begin().await.expect("not poisoned");
    }

    #[tokio::test]
    async fn a_failed_rollback_poisons_every_handle() {
        let fake = Fake::default();
        fake.set(|s| s.fail_rollback = true);
        let group = fake.db();
        let (db, other) = (group.handle("test"), group.handle("test"));

        drop(db.begin().await.expect("begin"));

        assert!(db.begin().await.is_err(), "poisoned: begin refuses");
        assert!(other.begin().await.is_err(), "poisoned on every handle");
        assert!(other.read().await.is_err(), "poisoned: read refuses");
    }

    /// A reader already waiting on the mutex when the holder poisons the db must be refused too.
    #[tokio::test]
    async fn a_read_queued_behind_a_failed_rollback_is_refused() {
        let fake = Fake::default();
        fake.set(|s| s.fail_rollback = true);
        let group = fake.db();
        let (db, other) = (group.handle("test"), group.handle("test"));

        let tx = db.begin().await.expect("begin");
        let queued = tokio::spawn(async move { other.read().await.map(drop) });
        tokio::task::yield_now().await;
        drop(tx);

        assert!(
            queued.await.expect("the reader task").is_err(),
            "a read queued before the poisoning is refused once it gets the mutex"
        );
    }

    #[tokio::test]
    async fn a_checkpoint_failure_after_commit_is_reported_as_committed() {
        let fake = Fake::default();
        fake.set(|s| s.commit_checkpoint_fails = true);
        let db = fake.db().handle("test");

        db.begin()
            .await
            .expect("begin")
            .commit()
            .expect("the commit is durable in the WAL");

        assert_eq!(fake.statements(), ["BEGIN", "COMMIT"]);
        db.begin().await.expect("not poisoned");
    }

    #[tokio::test]
    async fn a_checkpoint_failure_that_leaves_the_transaction_open_poisons() {
        let fake = Fake::default();
        fake.set(|s| {
            s.commit_checkpoint_fails = true;
            s.checkpoint_failure_keeps_transaction = true;
        });
        let db = fake.db().handle("test");

        db.begin()
            .await
            .expect("begin")
            .commit()
            .expect_err("nobody owns the transaction left open");

        assert!(db.begin().await.is_err(), "poisoned");
    }

    #[tokio::test]
    async fn a_failed_release_rolls_the_savepoint_back_and_returns_its_error() {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let mut tx = db.begin().await.expect("begin");
        let sp = tx.savepoint().expect("savepoint");
        fake.set(|s| s.fail_next_release = true);
        sp.release().expect_err("the release failure is returned");
        tx.commit()
            .expect("not poisoned, so the transaction commits");

        assert_eq!(
            fake.statements(),
            [
                "BEGIN",
                "SAVEPOINT sp_1",
                "RELEASE sp_1",
                "ROLLBACK TO sp_1",
                "RELEASE sp_1",
                "COMMIT"
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_rollback_after_a_failed_commit_poisons() {
        let fake = Fake::default();
        fake.set(|s| {
            s.fail_commit = true;
            s.fail_rollback = true;
        });
        let db = fake.db().handle("test");

        db.begin()
            .await
            .expect("begin")
            .commit()
            .expect_err("the commit failure is returned");

        assert!(db.begin().await.is_err(), "poisoned");
    }

    /// A savepoint that could not be undone leaves writes that were meant to vanish, so the
    /// enclosing transaction must not commit them.
    #[tokio::test]
    async fn a_failed_savepoint_rollback_poisons_and_refuses_the_commit() {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let mut tx = db.begin().await.expect("begin");
        let sp = tx.savepoint().expect("savepoint");
        fake.set(|s| s.fail_rollback = true);
        sp.rollback()
            .expect_err("the savepoint rollback failure is returned");
        fake.set(|s| s.fail_rollback = false);
        tx.commit()
            .expect_err("a poisoned transaction does not commit");

        assert!(
            !fake.statements().contains(&"COMMIT".to_string()),
            "{:?}",
            fake.statements()
        );
        assert!(db.begin().await.is_err(), "poisoned");
    }

    /// A transaction that ended under a live savepoint leaves later statements in autocommit, so
    /// an explicit rollback must not report success.
    #[tokio::test]
    async fn a_savepoint_rollback_with_no_enclosing_transaction_errors_and_poisons() {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let mut tx = db.begin().await.expect("begin");
        let sp = tx.savepoint().expect("savepoint");
        fake.set(|s| s.in_transaction = false);
        sp.rollback()
            .expect_err("there was no transaction to roll back in");
        tx.commit()
            .expect_err("a poisoned transaction does not commit");

        assert_eq!(fake.statements(), ["BEGIN", "SAVEPOINT sp_1"]);
        assert!(db.begin().await.is_err(), "poisoned");
    }

    /// The drop cannot report an error, and the savepoint went with the transaction, so it skips.
    #[tokio::test]
    async fn a_savepoint_dropped_after_the_transaction_ended_issues_nothing_and_does_not_poison() {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let mut tx = db.begin().await.expect("begin");
        let sp = tx.savepoint().expect("savepoint");
        fake.set(|s| s.in_transaction = false);
        drop(sp);
        drop(tx);

        assert_eq!(fake.statements(), ["BEGIN", "SAVEPOINT sp_1"]);
        db.begin().await.expect("not poisoned");
    }

    #[tokio::test]
    async fn a_failed_release_after_the_transaction_ended_issues_nothing_more_and_does_not_poison()
    {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let mut tx = db.begin().await.expect("begin");
        let sp = tx.savepoint().expect("savepoint");
        fake.set(|s| {
            s.in_transaction = false;
            s.fail_next_release = true;
        });
        sp.release().expect_err("the release failure is returned");
        drop(tx);

        assert_eq!(
            fake.statements(),
            ["BEGIN", "SAVEPOINT sp_1", "RELEASE sp_1"]
        );
        db.begin().await.expect("not poisoned");
    }

    #[tokio::test]
    async fn a_drop_after_the_transaction_already_ended_issues_no_rollback() {
        let fake = Fake::default();
        let db = fake.db().handle("test");

        let tx = db.begin().await.expect("begin");
        fake.set(|s| s.in_transaction = false);
        drop(tx);

        assert_eq!(fake.statements(), ["BEGIN"]);
        db.begin().await.expect("not poisoned");
    }
}
