# SQL inventory for event-sorcerer (line numbers at d363bf9)

Every citation is `path:line` at the pre-flatten revision of the code, relative to the root of the repository `github.com/earlye/event-sorcerer`. The line is the line where
the SQL text starts (or, for a statement assembled over several lines, the first line of the
assembly). `git diff d363bf9 HEAD -- '*.rs'` is empty, so the numbers match the working tree.

How the search was done: grep of every `*.rs` file outside `target/` for `Sql::new`, `.execute(`,
`.prepare(`, `.query(`, `.control(`, and the SQL keywords. SQL reaches turso only from these files:

- `event-sorcerer-sdk/src/storage/turso_db.rs` (the connection wrapper, transaction control, PRAGMA)
- `event-sorcerer-sdk/src/storage/log.rs`
- `event-sorcerer-sdk/src/storage/state_machine.rs`
- `event-sorcerer-sdk/src/storage/event_store.rs`
- `event-sorcerer-sdk/src/storage/projection.rs`
- `event-sorcerer-sdk/src/storage/mod.rs` (production: only composes the init script; tests: raw SQL)
- `event-sorcerer-sdk/src/storage/demux.rs` (tests only)
- `event-sorcerer-wire/src/topic.rs` (no SQL, but owns `quote_identifier` and `ProjectionTable`)
- `turso-conformance/` (separate section 9)

Files with **no SQL**: `checkpoint.rs`, `registry.rs` (both call `event_store`/`projection`
functions), `demux.rs` production code, `api/`, `es-admin-sdk/`, `es-admin-service/`,
`event-sorcerer-client-sdk/`, `event-sorcerer-sdk-metrics/`, `event-sorcerer-sdk/tests/`.

## 0. Conventions used below

### How a statement is run

The wrapper in `turso_db.rs` offers exactly these paths (`event-sorcerer-sdk/src/storage/turso_db.rs:540@840631dfed67` to `:602@840631dfed67`):

- **execute**: `Conn::execute(Sql)`. No parameters, no rows. Accepts a multi-statement string.
- **prepare + bind + run_ignore_rows**: `Conn::prepare(Sql)` then `Prepared::bind_at(NonZero<usize>, turso_core::Value)` then `run_ignore_rows()`.
- **prepare + bind + rows**: the same, ending in `run_with_row_callback(|row| ...)`. Columns are read by position with `row.get::<T>(index)`.
- **prepare only**: the statement is prepared and dropped; only the success or failure of `prepare` is used.
- **control**: `Conn::control(&str)`, private to `turso_db.rs`, calls the backend's `execute` without going through `Sql::new`.
- **raw**: `turso_core::Connection::execute(&str)` called directly, bypassing `Conn` and `Sql`.

`Sql::new` (`turso_db.rs:421@840631dfed67`) refuses a string whose leading keyword (after whitespace, `--` comments, `/* */` comments and empty `;` statements) is one of `BEGIN, COMMIT, ROLLBACK, END, SAVEPOINT, RELEASE`, case-insensitively. Only the first statement is checked. The doc comment at `turso_db.rs:406@840631dfed67` says: "A multi-statement string whose *later* statement is `COMMIT` gets through; the typed SQL builder is what closes that."

### Bound value types

All binds are `turso_core::Value`: `Value::build_text(String)` (text), `Value::from_i64(i64)` (integer), `Value::Blob(Vec<u8>)` (blob), `Value::Null`. "int?" / "text?" / "blob?" below means the bind is either that type or `Null`.

### Column lists (constants that are spliced into statements)

Where a statement below shows `⟨NAME⟩`, the text is the constant expanded here, verbatim.

- `⟨EVENT_COLUMNS⟩` (`event_store.rs`), 12 columns:
  `id, log_index, part, topic, event_kind, headers, part_start, body_start, part_end, ingested_at, delete_after, deleted_by`
  Types: text, int, int, text, text, blob, int, int, int, int, int?, text?.
- `⟨BUNDLE_COLUMNS⟩` (`event_store.rs`), 4 columns:
  `log_index, bytes, unstored_delete_after, unstored_ranges`
  Types: int, blob, int?, text? (JSON text).
- `⟨PURGE_COLUMNS⟩` (`event_store.rs`), 5 columns:
  `log_index, part, request_id, start_of_chain, link_key`
  Types: int, int, text, text, text.
- `⟨RECALC_COLUMNS⟩` (`event_store.rs`), 13 columns:
  `log_index, part, request_id, topic, as_projection, mode, ttl_millis, tombstone_ttl_millis, delete_after, tombstone_purge_after, cursor_log_index, cursor_part, cursor_id`
  Types: int, int, text, text, int (0/1 boolean), text, int?, int?, int?, int?, int?, int?, text?.
- `⟨ROW_COLUMNS⟩` (`projection.rs`), 9 columns:
  `id, source_index, headers, body, delete_after, deleted_by, upserted_at, upserted_log_index, upserted_part`
  Types: text, int, blob, blob, int?, text?, int, int, int.
- `⟨SELECT_EVENTS⟩` (`event_store.rs`):
  ```sql
  SELECT e.id, e.log_index, e.part, e.topic, e.event_kind, e.headers,
         e.part_start, e.body_start, e.part_end, e.ingested_at,
         e.delete_after, e.deleted_by,
         substr(b.bytes, e.body_start + 1, e.part_end - e.body_start)
  FROM es_events e LEFT JOIN es_bundles b ON b.log_index = e.log_index
  ```
  Columns read back: the 12 event columns with the types above, then column 12 as a blob. `blob_at` fails on NULL, so a missing bundle row (the `LEFT JOIN` gives NULL) is an error on purpose (`event_store.rs:1098@840631dfed67`).
- `LIVE` exists twice: `e.deleted_by IS NULL` (`event_store.rs`) and `deleted_by IS NULL` (`projection.rs`).
- `⟨CHAIN_CTE⟩` (`event_store.rs`):
  ```sql
  WITH RECURSIVE chain(id) AS (
    SELECT ?1
    UNION
    SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id
     WHERE e.link_key = ?2
  )
  ```

### Dynamic table identifiers

- `{ptable}` below is `ProjectionTable`'s `Display` (`event-sorcerer-wire/src/topic.rs:250@840631dfed67`): the name `{projection_type}_projections` passed through `quote_identifier`. Examples: `"widgets_projections"`, `"metrics.health_projections"`, `"es.topics_projections"` (the registry).
- `{pindex}` is `ProjectionTable::delete_after_index()` (`topic.rs:245@840631dfed67`): `quote_identifier("{name}_delete_after_id")`, for example `"metrics.health_projections_delete_after_id"`.
- `quote_identifier` (`event-sorcerer-wire/src/topic.rs:258@840631dfed67`) is `format!("\"{}\"", name.replace('"', "\"\""))`: wrap in double quotes and double every embedded double quote. It applies no other rule (no length limit, no case folding, no keyword check).

---

## 1. Transaction control (issued by `turso_db.rs` itself)

All production. All go through `Conn::control`, which bypasses `Sql::new`. No parameters, no rows. Path for all: `event-sorcerer-sdk/src/storage/turso_db.rs`.

| Citation | SQL | Issued by | Notes |
|---|---|---|---|
| `turso_db.rs:819@840631dfed67` | `BEGIN` | `Handle::view` | On a second connection that was just set query-only; the snapshot is taken by the first read. |
| `turso_db.rs:881@840631dfed67` | `BEGIN` | `Tx::begin` | Plain `BEGIN` (deferred). `BEGIN CONCURRENT` is mentioned only in a doc comment. |
| `turso_db.rs:907@840631dfed67` | `COMMIT` | `Tx::commit` | A failure is followed by `ROLLBACK` if a transaction is still open. |
| `turso_db.rs:846@840631dfed67` | `ROLLBACK` | `roll_back` (Tx drop, Tx::rollback, failed commit) | Only issued when `in_transaction()` is true. |
| `turso_db.rs:1170@840631dfed67` | `ROLLBACK` | `View::drop` | Only issued when `in_transaction()` is true. |
| `turso_db.rs:948@840631dfed67` | `SAVEPOINT sp_{n}` | `Tx::savepoint` | `n` is a per-transaction counter, interpolated with `format!`. Name is a bare identifier. |
| `turso_db.rs:1003@840631dfed67` | `RELEASE sp_{n}` | `Savepoint::release` | |
| `turso_db.rs:1062@840631dfed67` | `ROLLBACK TO sp_{n}` | `Savepoint::undo` | Always followed by the `RELEASE` on the next line. |
| `turso_db.rs:1063@840631dfed67` | `RELEASE sp_{n}` | `Savepoint::undo` | |

Not SQL, but part of the same surface: `Read` and `View` call `backend.set_query_only(true)` (`turso_db.rs:1130@840631dfed67`, `:813@840631dfed67`), a turso API call rather than `PRAGMA query_only`.

Test-only strings in this area that never reach a database:

- `turso_db.rs:1719@840631dfed67` to `:1736@840631dfed67`: 18 strings that `Sql::new` must refuse (`BEGIN`, `BEGIN CONCURRENT`, `COMMIT`, `ROLLBACK`, `ROLLBACK TO sp_1`, `END`, `END TRANSACTION`, `SAVEPOINT sp_1`, `RELEASE sp_1`, `begin;`, `CoMmIt`, leading whitespace, leading `--` and `/* */` comments, leading `;`).
- `turso_db.rs:1748@840631dfed67` to `:1754@840631dfed67`: 7 strings that `Sql::new` must accept, never executed (`SELECT 1`, `INSERT INTO t (k) VALUES (1)`, `-- BEGIN\nSELECT 1`, `/* COMMIT */ SELECT 1`, `SELECT 'ROLLBACK'`, `  pragma foreign_keys = ON`, `BEGINNING`).
- `turso_db.rs:1864@840631dfed67` to `:1881@840631dfed67` and the assertions at `:1913@840631dfed67`, `:2023@840631dfed67` etc.: a fake backend that records `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT sp_1`, `RELEASE sp_1`, `ROLLBACK TO sp_1` as strings.

## 2. PRAGMAs

| Citation | Code | SQL | How run |
|---|---|---|---|
| `event-sorcerer-sdk/src/storage/turso_db.rs` | production | `PRAGMA foreign_keys = ON` | **raw** `turso_core::Connection::execute`, on every open, before `GroupDb` wraps the connection. The comment says it is per connection, off by default, and a no-op inside a transaction. |
| `event-sorcerer-sdk/src/storage/turso_db.rs:1790@840631dfed67` | test | `PRAGMA foreign_keys = ON` | `Conn::execute(Sql)` through a `Read` guard. This is the only place a PRAGMA passes through `Sql::new`. |

Note: a `View` opens a second connection through `db.connect()` (`turso_db.rs`) and that connection does **not** get the pragma; it is read-only, so the cascade is not needed there.

---

## 3. `event-sorcerer-sdk/src/storage/turso_db.rs`

### Production

**T1** `event-sorcerer-sdk/src/storage/turso_db.rs` — production — SELECT
```sql
SELECT name FROM sqlite_schema WHERE type = 'table'
```
Run: prepare + rows, no binds. Reads: column 0 text. Reads `sqlite_schema` (the other reads in the repo use `sqlite_master`). String literal `'table'` is inline.

**T2** `event-sorcerer-sdk/src/storage/turso_db.rs` — production — multi-statement DDL (caller-supplied)
`tx.execute(Sql::new(init_sql)?)`. `open` takes `init_sql: &str`. In production the argument is built at `event-sorcerer-sdk/src/storage/mod.rs` as `format!("{}{}", log::INIT_SQL, state_machine::init_sql())`, and `state_machine::init_sql()` (`state_machine.rs`) is `format!("{SM_META_SQL}{}", event_store::INIT_SQL)`. The result is **one string of 16 statements** (11 `CREATE TABLE IF NOT EXISTS`, 5 `CREATE INDEX IF NOT EXISTS`), run by a single `execute`. The statements are listed under L2, L3, S1 and E-DDL below. No binds, no rows.

**T3** `event-sorcerer-sdk/src/storage/turso_db.rs` — production — SELECT, **prepare only**
`conn.prepare(Sql::new(*probe)?)` for each of `layout_probes: &[&str]`. The statements are never stepped; only a prepare failure is used (it means "older layout"). In production the probes are `log::LAYOUT_PROBES` + `event_store::LAYOUT_PROBES` (`mod.rs`): 5 statements, listed as L1 and E-P1..E-P4.

### Tests (`#[cfg(test)] mod tests`, from line 985)

| Citation | SQL | Kind | How run |
|---|---|---|---|
| `turso_db.rs` | `CREATE TABLE t (k INTEGER PRIMARY KEY)` | CREATE TABLE | as `init_sql` through `open` (T2) |
| `turso_db.rs:1224@840631dfed67` | `INSERT INTO t (k) VALUES ({k})` | INSERT | execute; `k: i64` interpolated with `format!` |
| `turso_db.rs:1234@840631dfed67` | `SELECT k FROM t ORDER BY k` | SELECT | prepare + rows; reads int |
| `turso_db.rs` | `CREATE TABLE es_a (x)` | CREATE TABLE | as `init_sql`; column with **no type** |
| `turso_db.rs` | `CREATE TABLE es_a (x); CREATE TABLE es_b (x)` | 2 x CREATE TABLE | as `init_sql`; multi-statement |
| `turso_db.rs:1428@840631dfed67` | `CREATE TABLE invoices (id INTEGER PRIMARY KEY)` | CREATE TABLE | **raw** via `prepopulate` (`:1311@840631dfed67`) |
| `turso_db.rs:1441@840631dfed67` | `CREATE TABLE es_raft_log (log_index INTEGER PRIMARY KEY, meta_json BLOB NOT NULL, payload BLOB)` | CREATE TABLE | raw |
| `turso_db.rs:1453@840631dfed67` | `DROP TABLE es_link_edges` | DROP TABLE | raw; no `IF EXISTS` |
| `turso_db.rs:1464@840631dfed67` | `CREATE TABLE es_foo (x)` | CREATE TABLE | raw |
| `turso_db.rs:1476@840631dfed67` | `CREATE TABLE "es.foo_projections" (x)` | CREATE TABLE | raw; quoted dotted name |
| `turso_db.rs:1489@840631dfed67` | `CREATE TABLE es_topics_projections (x)` | CREATE TABLE | raw |
| `turso_db.rs:1502@840631dfed67` | `CREATE TABLE "metrics.health_projections" (x)` | CREATE TABLE | raw; quoted dotted name |
| `turso_db.rs:1516@840631dfed67` | `CREATE TABLE {quote_identifier(table)} (x)` | CREATE TABLE | raw; one per `OPTIONAL_CORE_TABLES` entry |
| `turso_db.rs:1528@840631dfed67` | `CREATE TABLE widget_projections (x)` | CREATE TABLE | raw |
| `turso_db.rs:1641@840631dfed67` | `INSERT INTO t (k) VALUES (2)` | INSERT | execute through a `Read`; expected to be refused (query-only) |
| `turso_db.rs:1645@840631dfed67` | `DELETE FROM t` | DELETE | **prepare only**, through a `Read`; expected to fail at prepare |
| `turso_db.rs` | `CREATE TABLE parent (id INTEGER PRIMARY KEY); CREATE TABLE child (parent_id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);` | 2 x CREATE TABLE | as `init_sql`; the only `DEFERRABLE INITIALLY DEFERRED` in the repo |
| `turso_db.rs:1794@840631dfed67` | `INSERT INTO child (parent_id) VALUES (1)` | INSERT | execute |
| `turso_db.rs:1801@840631dfed67` | `SELECT count(*) FROM child` | SELECT | prepare + rows; reads int |

---

## 4. `event-sorcerer-sdk/src/storage/log.rs`

### Production

**L1** `event-sorcerer-sdk/src/storage/log.rs` — production — SELECT, prepare only (layout probe, run by T3)
```sql
SELECT log_index, meta_json, payload FROM es_raft_log LIMIT 0
```

**L2, L3** `event-sorcerer-sdk/src/storage/log.rs` — production — CREATE TABLE (part of the init script, T2)
```sql
CREATE TABLE IF NOT EXISTS es_raft_log (log_index INTEGER PRIMARY KEY, meta_json BLOB NOT NULL, payload BLOB);
CREATE TABLE IF NOT EXISTS es_raft_log_meta (key TEXT PRIMARY KEY, value_json BLOB NOT NULL);
```

**L4** `event-sorcerer-sdk/src/storage/log.rs` (assembled, prepared) — production — SELECT, shape built at runtime
```sql
SELECT log_index, meta_json, payload FROM es_raft_log
  [WHERE [log_index >= ?] [AND] [log_index < ?]]
  ORDER BY log_index {ASC|DESC}
  [LIMIT {n}]
```
Run: prepare + rows. Binds: 0, 1 or 2 anonymous `?`, each int, in the order lower then upper. Interpolated: the `ASC`/`DESC` keyword (a `&str` argument), and the `LIMIT` integer (`format!(" LIMIT {n}")`; a `u64`, and the only caller that passes one passes `1`). No comment explains the inlined `LIMIT`. Reads: int, blob, blob? (payload is `Null` or `Blob`).
Shapes that callers actually produce: any of the four `WHERE` combinations with `ASC` and no `LIMIT`; no `WHERE`, `DESC`, `LIMIT 1`.

**L5** `event-sorcerer-sdk/src/storage/log.rs` — production — DELETE
```sql
DELETE FROM es_raft_log WHERE log_index >= ?
```
**L6** `event-sorcerer-sdk/src/storage/log.rs` — production — DELETE
```sql
DELETE FROM es_raft_log WHERE log_index <= ?
```
Both run by the shared helper `delete_entries(conn, sql: &'static str, index)`: prepare + bind + run_ignore_rows. Bind 1: int.

**L7** `event-sorcerer-sdk/src/storage/log.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO es_raft_log (log_index, meta_json, payload) VALUES (?, ?, ?)
```
Run: prepare + bind + run_ignore_rows, once per entry (re-prepared each time). Binds: int, blob, blob?.

**L8** `event-sorcerer-sdk/src/storage/log.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO es_raft_log_meta (key, value_json) VALUES (?, ?)
```
Run: prepare + bind + run_ignore_rows. Binds: text, blob (JSON bytes).

**L9** `event-sorcerer-sdk/src/storage/log.rs` — production — SELECT
```sql
SELECT value_json FROM es_raft_log_meta WHERE key = ?
```
Run: prepare + rows. Bind: text. Reads: blob.

### Tests (`mod tests`, from line 352)

**Lt1** `event-sorcerer-sdk/src/storage/log.rs` — test — multi-statement DDL derived from production text
The init script with `INIT_SQL.replace("meta_json BLOB NOT NULL, payload BLOB", "entry_json BLOB NOT NULL")`, passed to `turso_db::open` as `init_sql`. The test edits the SQL **as text**.

**Lt2** `event-sorcerer-sdk/src/storage/log.rs:517@840631dfed67` — test — INSERT
```sql
INSERT INTO es_raft_log (log_index, meta_json, payload) VALUES (1, CAST('{json}' AS BLOB), {NULL | X'0102' | X'01'})
```
Run: execute. Everything is inlined with `format!`: an integer literal, a single-quoted string literal with `'` doubled by hand, `CAST(... AS BLOB)`, hex blob literals `X'..'`, and `NULL`.

---

## 5. `event-sorcerer-sdk/src/storage/mod.rs`

### Production

`event-sorcerer-sdk/src/storage/mod.rs` composes the init script (see T2) and the probe list (see T3). No other SQL.

### Tests (`mod tests`, from line 122)

Both go through `raw_execute` (`mod.rs:161@840631dfed67`), a **raw** `turso_core::Connection::execute`.

| Citation | SQL | Kind |
|---|---|---|
| `event-sorcerer-sdk/src/storage/mod.rs:169@840631dfed67` | `DELETE FROM es_raft_log_meta WHERE key = 'instance_id'` | DELETE (string literal inline) |
| `event-sorcerer-sdk/src/storage/mod.rs:244@840631dfed67` | `CREATE TABLE invoices (id INTEGER PRIMARY KEY)` | CREATE TABLE |

---

## 6. `event-sorcerer-sdk/src/storage/state_machine.rs`

### Production

**S1** `event-sorcerer-sdk/src/storage/state_machine.rs` — production — CREATE TABLE (part of the init script, T2)
```sql
CREATE TABLE IF NOT EXISTS es_raft_state_machine_meta (key TEXT PRIMARY KEY, value_json BLOB NOT NULL);
```

**S2** `event-sorcerer-sdk/src/storage/state_machine.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO es_raft_state_machine_meta (key, value_json) VALUES (?, ?)
```
Run: prepare + bind + run_ignore_rows. Binds: text, blob.

**S3** `event-sorcerer-sdk/src/storage/state_machine.rs` — production — SELECT
```sql
SELECT value_json FROM es_raft_state_machine_meta WHERE key = ?
```
Run: prepare + rows. Bind: text. Reads: blob.

**S4** `event-sorcerer-sdk/src/storage/state_machine.rs` — production — DELETE
```sql
DELETE FROM es_raft_state_machine_meta WHERE key = ?
```
Run: prepare + bind + run_ignore_rows. Bind: text.

### Tests (`mod tests`, from line 797)

| Citation | SQL | Kind | How run |
|---|---|---|---|
| `state_machine.rs:1424@840631dfed67` | `DELETE FROM es_events WHERE log_index = 1` | DELETE | execute; integer literal inline |
| `state_machine.rs:1776@840631dfed67` | `SELECT link_key, target_id, source_id FROM es_link_edges ORDER BY target_id, link_key, source_id` | SELECT | prepare + rows; reads text, text, text |
| `state_machine.rs:2014@840631dfed67` | `DELETE FROM es_events` | DELETE | execute |
| `state_machine.rs:2737@840631dfed67` | `DROP TABLE {ptable}` | DROP TABLE | execute; no `IF EXISTS`; quoted dynamic name |

---

## 7. `event-sorcerer-sdk/src/storage/event_store.rs`

### Production: DDL (`INIT_SQL`, `event_store.rs`, part of the init script T2)

```sql
-- event_store.rs:86
CREATE TABLE IF NOT EXISTS es_bundles (
    log_index INTEGER PRIMARY KEY,
    bytes BLOB NOT NULL,
    unstored_delete_after INTEGER,
    unstored_ranges TEXT
);
-- :92
CREATE INDEX IF NOT EXISTS es_bundles_unstored_delete_after
    ON es_bundles (unstored_delete_after, log_index);
-- :94
CREATE TABLE IF NOT EXISTS es_events (
    id TEXT PRIMARY KEY,
    log_index INTEGER NOT NULL,
    part INTEGER NOT NULL,
    topic TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    headers BLOB NOT NULL,
    part_start INTEGER NOT NULL,
    body_start INTEGER NOT NULL,
    part_end INTEGER NOT NULL,
    ingested_at INTEGER NOT NULL,
    delete_after INTEGER,
    deleted_by TEXT
);
-- :108, :109, :110
CREATE INDEX IF NOT EXISTS es_events_topic_log_index ON es_events (topic, log_index);
CREATE INDEX IF NOT EXISTS es_events_delete_after_id ON es_events (delete_after, id);
CREATE INDEX IF NOT EXISTS es_events_position ON es_events (log_index, part);
-- :111
CREATE TABLE IF NOT EXISTS es_link_edges (
    link_key TEXT NOT NULL,
    target_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE,
    source_id TEXT NOT NULL REFERENCES es_events(id) ON DELETE CASCADE,
    PRIMARY KEY (target_id, link_key, source_id)
);
-- :117
CREATE INDEX IF NOT EXISTS es_link_edges_source_id ON es_link_edges (source_id);
-- :118
CREATE TABLE IF NOT EXISTS es_evict_purges (
    log_index INTEGER NOT NULL,
    part INTEGER NOT NULL,
    request_id TEXT NOT NULL,
    start_of_chain TEXT NOT NULL,
    link_key TEXT NOT NULL,
    PRIMARY KEY (log_index, part)
);
-- :126
CREATE TABLE IF NOT EXISTS es_ttl_recalcs (
    log_index INTEGER NOT NULL,
    part INTEGER NOT NULL,
    request_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    as_projection INTEGER NOT NULL,
    mode TEXT NOT NULL,
    ttl_millis INTEGER,
    tombstone_ttl_millis INTEGER,
    delete_after INTEGER,
    tombstone_purge_after INTEGER,
    cursor_log_index INTEGER,
    cursor_part INTEGER,
    cursor_id TEXT,
    PRIMARY KEY (log_index, part)
);
-- :142
CREATE TABLE IF NOT EXISTS es_group_config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
-- :146
CREATE TABLE IF NOT EXISTS es_checkpoint_staging (
    id TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    part INTEGER NOT NULL,
    topic TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    headers BLOB NOT NULL,
    part_start INTEGER NOT NULL,
    body_start INTEGER NOT NULL,
    part_end INTEGER NOT NULL,
    ingested_at INTEGER NOT NULL,
    delete_after INTEGER,
    deleted_by TEXT,
    PRIMARY KEY (log_index, part)
);
-- :161
CREATE TABLE IF NOT EXISTS es_checkpoint_staging_bundles (
    log_index INTEGER PRIMARY KEY,
    bytes BLOB NOT NULL,
    unstored_delete_after INTEGER,
    unstored_ranges TEXT
);
```
8 `CREATE TABLE`, 5 `CREATE INDEX`. Column types used: `INTEGER`, `TEXT`, `BLOB` only.

### Production: layout probes (`LAYOUT_PROBES`, prepare only, run by T3)

**E-P1** `event-sorcerer-sdk/src/storage/event_store.rs`
```sql
SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM es_bundles LIMIT 0
```
**E-P2** `event-sorcerer-sdk/src/storage/event_store.rs`
```sql
SELECT id, log_index, part, topic, event_kind, headers, part_start, body_start, part_end, ingested_at, delete_after, deleted_by FROM es_events LIMIT 0
```
**E-P3** `event-sorcerer-sdk/src/storage/event_store.rs`
```sql
SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM es_checkpoint_staging_bundles LIMIT 0
```
**E-P4** `event-sorcerer-sdk/src/storage/event_store.rs`
```sql
SELECT id, log_index, part, topic, event_kind, headers, part_start, body_start, part_end, ingested_at, delete_after, deleted_by FROM es_checkpoint_staging LIMIT 0
```
These are literal strings; they do not reuse `EVENT_COLUMNS`/`BUNDLE_COLUMNS`.

### Production: DML and queries

**E1** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT 1 FROM es_events WHERE id = ? LIMIT 1
```
**E2** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT 1 FROM es_events WHERE id = ? AND deleted_by IS NULL LIMIT 1
```
Both run by the helper `exists(conn, sql: &'static str, id)`: prepare + rows; bind 1 text; the row's value is not read (only "did a row arrive"). `LIMIT 1` is a literal.

**E3** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT with ON CONFLICT DO NOTHING
```sql
INSERT INTO es_events (⟨EVENT_COLUMNS⟩) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (id) DO NOTHING
```
Run: prepare + bind + run_ignore_rows. Binds (12, in order): text, int, int, text, text, blob, int, int, int, int, int?, text?.

**E4** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO {table} (log_index, bytes, unstored_delete_after, unstored_ranges) VALUES (?, ?, ?, ?)
```
`{table}` is a `&str` argument, interpolated **unquoted**; callers pass `es_bundles` or `es_checkpoint_staging_bundles`. Run: prepare + bind + run_ignore_rows. Binds: int, blob, int?, text?.

**E5** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM {table}
 WHERE log_index >= ? ORDER BY log_index LIMIT ?
```
`{table}` as in E4 (unquoted `&str`). Run: prepare + rows. Binds: int, int (`LIMIT` is bound). Reads: int, blob, int?, text?.

**E6** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE
```sql
UPDATE es_bundles SET bytes = ? WHERE log_index = ?
```
Run: prepare + bind + run_ignore_rows. Binds: blob, int. The comment says the bytes are rewritten in Rust "because SQLite's `||` turns blobs into text and there is no function that overwrites part of a blob."

**E7** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT part_start, part_end FROM es_events WHERE log_index = ?
```
Run: prepare + rows. Bind: int. Reads: int, int.

**E8** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE
```sql
DELETE FROM es_bundles WHERE log_index = ?1
   AND (unstored_delete_after IS NULL OR unstored_delete_after < ?2)
   AND NOT EXISTS (SELECT 1 FROM es_events WHERE log_index = ?1)
```
Run: prepare + bind + run_ignore_rows, once per log index. Binds: `?1` int (used twice), `?2` int.

**E9** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
⟨SELECT_EVENTS⟩ WHERE e.deleted_by IS NULL ORDER BY e.log_index, e.part
```
Run: prepare + rows, no binds. Reads: 12 event columns + blob.

**E10** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
⟨SELECT_EVENTS⟩ WHERE e.id = ? AND e.topic = ? AND e.deleted_by IS NULL
```
Binds: text, text. Reads as E9.

**E11** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
⟨SELECT_EVENTS⟩ WHERE e.id = ? AND e.deleted_by IS NULL
```
Bind: text. Reads as E9.

**E12** `event-sorcerer-sdk/src/storage/event_store.rs` (assembled) — production — SELECT, shape built at runtime
```sql
⟨SELECT_EVENTS⟩ WHERE e.topic = ? AND e.deleted_by IS NULL
  [AND e.log_index > ?]
  [AND e.log_index <= ?]
  ORDER BY e.log_index, e.part
  [LIMIT ?]
```
Run: prepare + rows. Binds: 1 to 4 anonymous `?` in text order: text, [int], [int], [int]. The binds are pushed to a `Vec<Value>` as the clauses are appended. Reads as E9. The time bound (`Until::IngestedAt`) is applied in Rust, not in SQL.

**E13** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT count(*) FROM {quote_identifier(table)}
```
`table` is an unquoted name (`&str`); this site quotes it. Callers pass a projection table name or `es_checkpoint_projection_staging`. Run: prepare + rows, no binds. Reads: int.

**E14** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT ⟨EVENT_COLUMNS⟩ FROM {table}
 WHERE log_index >= ?1 AND (log_index > ?1 OR part > ?2)
 ORDER BY log_index, part LIMIT ?3
```
`{table}` is an unquoted `&str`; callers pass `es_events` or `es_checkpoint_staging`. Run: prepare + rows. Binds: `?1` int (twice), `?2` int, `?3` int. "No lower bound" is bound as `-1, -1`, not left out. Reads: 12 event columns.

**E15** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT ⟨EVENT_COLUMNS⟩ FROM es_events WHERE log_index = ? AND part > ? ORDER BY part
```
Binds: int, int (`-1` for "no lower bound"). Reads: 12 event columns.

**E16** `event-sorcerer-sdk/src/storage/event_store.rs` (text from `after_sql`) — production — SELECT
```sql
⟨SELECT_EVENTS⟩ WHERE e.log_index >= ?1 AND (e.log_index > ?1 OR e.part > ?2)
  AND e.deleted_by IS NULL [AND e.topic = ?4]
  ORDER BY e.log_index, e.part LIMIT ?3
```
Run: prepare + rows. Binds: `?1` int, `?2` int, `?3` int, optional `?4` text. Note that `?4` appears in the text before `?3`. Reads as E9.

**E17** `event-sorcerer-sdk/src/storage/event_store.rs` (inner text from `after_sql`) — production — SELECT from a subquery
```sql
SELECT count(*) FROM (
  SELECT 1 FROM es_events e
   WHERE e.log_index >= ?1 AND (e.log_index > ?1 OR e.part > ?2)
     AND e.deleted_by IS NULL [AND e.topic = ?4]
   ORDER BY e.log_index, e.part LIMIT ?3
)
```
The subquery has **no alias**. Binds as E16. Reads: int. `after_sql(select: &str, topic)` takes the `SELECT ... FROM ...` prefix as a string argument, so E16 and E17 share one tail.

**E18** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT
```sql
INSERT INTO es_checkpoint_staging (⟨EVENT_COLUMNS⟩) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
```
Binds as E3. Run: prepare + bind + run_ignore_rows.

**E19** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_checkpoint_staging` — execute.
**E20** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_checkpoint_staging_bundles` — execute.
**E21** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_link_edges` — execute.
**E22** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_events` — execute.
**E23** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_bundles` — execute.

**E24** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT ... SELECT
```sql
INSERT INTO es_bundles (log_index, bytes, unstored_delete_after, unstored_ranges)
SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM es_checkpoint_staging_bundles
```
Run: execute, no binds.

**E25** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT ... SELECT with parameters in the select list
```sql
INSERT INTO es_link_edges (link_key, target_id, source_id)
SELECT ?, id, ? FROM es_events WHERE id = ? AND deleted_by IS NULL
```
Run: prepare + bind + run_ignore_rows, once per link. Binds: text, text, text. Two of the three placeholders are **selected values**, not comparisons.

**E26** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT with two joins
```sql
SELECT l.link_key, e.id, e.log_index, e.part, e.topic, e.event_kind, e.headers,
       e.part_start, e.body_start, e.part_end, e.ingested_at, e.delete_after,
       e.deleted_by, substr(b.bytes, e.body_start + 1, e.part_end - e.body_start)
  FROM es_link_edges l JOIN es_events e ON e.id = l.source_id
  LEFT JOIN es_bundles b ON b.log_index = e.log_index
 WHERE l.target_id = ? [AND l.link_key = ?]
 ORDER BY e.log_index, e.part, l.link_key
```
Run: prepare + rows. Binds: text, optional text. Reads: text, then the 12 event columns and the body blob starting at column 1. This statement writes its column list out by hand; it does not reuse `SELECT_EVENTS`. It does not filter on `deleted_by` (a tombstone has no edges).

**E27** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1
```
Run: prepare + rows. Bind: text (the **unquoted** table name). Value not read.

**E28** `event-sorcerer-sdk/src/storage/event_store.rs` (subselect text) — production — SELECT with `IN (subselect)` and a boolean expression column
```sql
SELECT id, topic, deleted_by IS NULL, log_index, part_start, part_end
  FROM es_events WHERE id IN (
    SELECT id FROM es_events
     WHERE delete_after < {cutoff}
     ORDER BY delete_after, id
     LIMIT {max_events})
```
Run: prepare + rows, **no binds**. `{cutoff}` (`i64`) and `{max_events}` (`u64`) are interpolated. Reads: text, text, int (the boolean, tested as `!= 0`), int, int, int. The outer `FROM` is the literal `es_events`; the inner one is the constant `{EVENTS_TABLE}`. The outer statement has no `ORDER BY`.

**E29** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE
```sql
DELETE FROM es_events WHERE id = ?
```
Run: prepare + bind + run_ignore_rows, once per id. Bind: text.

**E30** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE, three columns
```sql
UPDATE es_events SET headers = ?, delete_after = ?, deleted_by = ? WHERE id = ?
```
Binds: blob, int, text, text.

**E31** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE with an interpolated **column name**
```sql
DELETE FROM es_link_edges WHERE {column} = ?
```
`{column}` is `source_id` then `target_id` (a loop over a literal array). Bind: text.

**E32** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT log_index, bytes, unstored_delete_after, unstored_ranges FROM es_bundles
 WHERE unstored_delete_after < ?
 ORDER BY unstored_delete_after, log_index LIMIT ?
```
Binds: int, int (here the cutoff and the limit **are** bound, unlike E28). Reads: int, blob, int?, text?.

**E33** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE with `= NULL`
```sql
UPDATE es_bundles SET bytes = ?, unstored_delete_after = NULL, unstored_ranges = NULL
 WHERE log_index = ?
```
Binds: blob, int.

**E34** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT 1 FROM {quote_identifier(table)} WHERE delete_after < {cutoff} LIMIT 1
```
**E35** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT 1 FROM es_bundles WHERE unstored_delete_after < {cutoff} LIMIT 1
```
Both run by `any_row(conn, sql: &str)`: prepare + rows, no binds, value not read. `{cutoff}` (`i64`) is interpolated. In E34 the table is `es_events` or a projection table; `table_exists` (E27) is called first with the name bound.

**E36** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT
```sql
INSERT INTO es_evict_purges (log_index, part, request_id, start_of_chain, link_key) VALUES (?, ?, ?, ?, ?)
```
Binds: int, int, text, text, text.

**E37** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT ⟨PURGE_COLUMNS⟩ FROM es_evict_purges ORDER BY log_index, part
```
**E38** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT ⟨PURGE_COLUMNS⟩ FROM es_evict_purges ORDER BY log_index, part LIMIT 1
```
**E39** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT ⟨PURGE_COLUMNS⟩ FROM es_evict_purges WHERE request_id = ? ORDER BY log_index, part LIMIT 1
```
All three run by `select_purges(conn, sql: Sql, request_id: Option<&str>)`: prepare + rows; E39 binds one text. Reads: int, int, text, text, text.

**E40** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE
```sql
DELETE FROM es_evict_purges WHERE log_index = ? AND part = ?
```
Binds: int, int.

**E41** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_evict_purges` — execute.

**E42** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT
```sql
INSERT INTO es_ttl_recalcs (⟨RECALC_COLUMNS⟩) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
```
Binds (13): int, int, text, text, int (bool as 0/1), text, int?, int?, int?, int?, int?, int?, text?.

**E43** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT, three shapes from one site
```sql
SELECT ⟨RECALC_COLUMNS⟩ FROM es_ttl_recalcs {filter}
```
`select_recalcs(conn, filter: &str, key: Option<Position>)` appends a raw SQL fragment:
- `ORDER BY log_index, part` (no binds)
- `ORDER BY log_index, part LIMIT 1` (no binds)
- `WHERE log_index = ? AND part = ?` (binds int, int; no `ORDER BY`)

Reads: the 13 recalc columns with the types above; the nullable ones are read through `nullable_int_at` or a `Value::Null`/`Value::Text` match.

**E44** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE
```sql
UPDATE es_ttl_recalcs SET cursor_log_index = ?, cursor_part = ?
 WHERE log_index = ? AND part = ? AND as_projection = 0
```
Binds: int, int, int, int. Integer literal `0` inline.

**E45** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE
```sql
UPDATE es_ttl_recalcs SET cursor_id = ?
 WHERE log_index = ? AND part = ? AND as_projection = 1
```
Binds: text, int, int.

**E46** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE
```sql
DELETE FROM es_ttl_recalcs WHERE log_index = ? AND part = ?
```
Binds: int, int.

**E47** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_ttl_recalcs` — execute.

**E48** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT id, log_index, part, headers, ingested_at FROM es_events
 WHERE topic = ?1 AND deleted_by IS NULL
   AND (log_index < ?2 OR (log_index = ?2 AND part < ?3))
   [AND (log_index > ?5 OR (log_index = ?5 AND part > ?6))]
 ORDER BY log_index, part LIMIT ?4
```
Binds: `?1` text, `?2` int (twice), `?3` int, `?4` int, optional `?5` int (twice) and `?6` int. Reads: text, int, int, blob, int.

**E49** `event-sorcerer-sdk/src/storage/event_store.rs` — production — UPDATE
```sql
UPDATE es_events SET delete_after = ? WHERE id = ?
```
Binds: int? (a bound `Null` sets the column to NULL), text.

**E50** `event-sorcerer-sdk/src/storage/event_store.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO es_group_config (key, value) VALUES (?, ?)
```
Binds: text, text.

**E51** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT value FROM es_group_config WHERE key = ?
```
Bind: text. Reads: text.

**E52** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT
```sql
SELECT key, value FROM es_group_config
```
No binds, no `ORDER BY` (the rows go into a `BTreeMap`). Reads: text, text.

**E53** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE — `DELETE FROM es_group_config` — execute.

**E54** `event-sorcerer-sdk/src/storage/event_store.rs` — production — SELECT behind a recursive CTE
```sql
WITH RECURSIVE chain(id) AS (
  SELECT ?1
  UNION
  SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id
   WHERE e.link_key = ?2
)
SELECT count(*) FROM es_events
 WHERE id IN (SELECT id FROM chain) AND deleted_by IS NULL
```
Run: prepare + rows. Binds: `?1` text, `?2` text. Reads: int. Here `e` aliases `es_link_edges`, not `es_events`.

**E55** `event-sorcerer-sdk/src/storage/event_store.rs` (inner text `DOOMED`) — production — SELECT behind a recursive CTE, subselects nested two deep
```sql
⟨CHAIN_CTE⟩
SELECT log_index, part_start, part_end FROM es_events WHERE id IN (
  SELECT id FROM es_events
   WHERE id IN (SELECT id FROM chain) AND deleted_by IS NULL
   ORDER BY log_index DESC, part DESC LIMIT ?3)
```
Run: prepare + rows. Binds: `?1` text, `?2` text, `?3` int. Reads: int, int, int.

**E56** `event-sorcerer-sdk/src/storage/event_store.rs` — production — DELETE behind a recursive CTE
```sql
⟨CHAIN_CTE⟩
DELETE FROM es_events WHERE id IN (
  SELECT id FROM es_events
   WHERE id IN (SELECT id FROM chain) AND deleted_by IS NULL
   ORDER BY log_index DESC, part DESC LIMIT ?3)
```
Run: prepare + bind + run_ignore_rows. Binds as E55 (one closure binds both statements). The comment at `:2329@840631dfed67` says `ORDER BY`/`LIMIT` sit in a subselect "because turso's translator refuses them directly on a `DELETE`", and at `:2326@840631dfed67` that the statement is the one that `turso-conformance/tests/claim_recursive_cte_chain_delete.rs` measures.

### Tests (`mod tests`, from line 1981)

**Et1** `event-sorcerer-sdk/src/storage/event_store.rs` — test — multi-statement DDL derived from production text
The init script with `.replace(ranges, "body BLOB NOT NULL,")`, then `.split_inclusive(';')` and a filter that drops every statement containing `_bundles`. Passed to `turso_db::open` as `init_sql` (`:2447@840631dfed67`). The test edits and **splits the SQL as text**.

**Et2** `event-sorcerer-sdk/src/storage/event_store.rs` — test — DELETE — `DELETE FROM es_bundles WHERE log_index = 1` — execute.

**Et3** `event-sorcerer-sdk/src/storage/event_store.rs` — test — INSERT with inline literals
```sql
INSERT INTO es_ttl_recalcs (⟨RECALC_COLUMNS⟩) VALUES
 (5, 0, 'request', 't', {as_projection}, 'relative', 1000, NULL, NULL, NULL,
  {cursor_log_index}, {cursor_part}, {cursor_id})
```
Run: execute. The interpolated pieces are an integer and the strings `1`, `0`, `NULL`, `'row'`.

`event_store.rs` runs `INIT_SQL` alone (without the log's and the state machine's tables) as `init_sql`.

---

## 8. `event-sorcerer-sdk/src/storage/projection.rs` and `demux.rs`

### `projection.rs` production

**P1 + P2** `event-sorcerer-sdk/src/storage/projection.rs` (executed) — production — **one string holding two statements**: CREATE TABLE then CREATE INDEX
```sql
CREATE TABLE IF NOT EXISTS {ptable} (
    id TEXT PRIMARY KEY,
    source_index INTEGER NOT NULL,
    headers BLOB NOT NULL,
    body BLOB NOT NULL,
    delete_after INTEGER,
    deleted_by TEXT,
    upserted_at INTEGER NOT NULL,
    upserted_log_index INTEGER NOT NULL,
    upserted_part INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS {pindex} ON {ptable} (delete_after, id);
```
Run: execute (a single call for both statements). Interpolated: the quoted table name (twice) and the quoted index name.

**P3** `event-sorcerer-sdk/src/storage/projection.rs` — production — DROP TABLE
```sql
DROP TABLE IF EXISTS {ptable}
```
Run: execute. The index is not dropped separately.

**P4** `event-sorcerer-sdk/src/storage/projection.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO {ptable} (⟨ROW_COLUMNS⟩) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
```
Run: prepare + bind + run_ignore_rows. Binds (9): text, int, blob, blob, int?, text?, int, int, int.

**P5** `event-sorcerer-sdk/src/storage/projection.rs` — production — INSERT ... ON CONFLICT DO UPDATE ... WHERE ... RETURNING
```sql
INSERT INTO {ptable} (⟨ROW_COLUMNS⟩) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
    source_index = excluded.source_index, headers = excluded.headers, body = excluded.body,
    delete_after = excluded.delete_after, deleted_by = excluded.deleted_by,
    upserted_at = excluded.upserted_at, upserted_log_index = excluded.upserted_log_index,
    upserted_part = excluded.upserted_part
WHERE excluded.source_index > {ptable}.source_index
RETURNING id
```
Run: prepare + bind + **run_with_row_callback**; the callback ignores the row and only records that one arrived (that is how the code learns whether the write won; the comment at `:372@840631dfed67` says the turso wrapper exposes no rows-changed count). Binds as P4. The `SET` list is generated by `set_every_column()`, which splits the `ROW_COLUMNS` **string** on `", "` and drops `id`. The `WHERE` qualifies a column with the quoted dynamic table name: `"metrics.health_projections".source_index`.

**P6** `event-sorcerer-sdk/src/storage/projection.rs` — production — DELETE
```sql
DELETE FROM {ptable} WHERE id = ? AND source_index < ?
```
Binds: text, int.

**P7** `event-sorcerer-sdk/src/storage/projection.rs` — production — SELECT
```sql
SELECT 1 FROM {ptable} WHERE id = ?
```
Run: prepare + rows; bind text; value not read. No `LIMIT`.

**P8** `event-sorcerer-sdk/src/storage/projection.rs` (subselect text) — production — SELECT with `IN (subselect)`
```sql
SELECT id, source_index FROM {ptable}
 WHERE id IN (
   SELECT id FROM {ptable}
    WHERE delete_after < {cutoff}
    ORDER BY delete_after, id
    LIMIT {limit}) AND deleted_by IS NULL
 ORDER BY delete_after, id
```
Run: prepare + rows, no binds. `{cutoff}` and `{limit}` (both `i64`) are interpolated. Reads: text, int.

**P9** `event-sorcerer-sdk/src/storage/projection.rs` — production — DELETE with `IN (subselect)` and optional `NOT (...)`
```sql
DELETE FROM {ptable} WHERE id IN (
   SELECT id FROM {ptable}
    WHERE delete_after < {cutoff}
    ORDER BY delete_after, id
    LIMIT {limit})[ AND NOT (deleted_by IS NULL)]
```
Run: execute, no binds. The `AND NOT (...)` tail is present when the type keeps tombstones.

**P10** `event-sorcerer-sdk/src/storage/projection.rs` — production — SELECT
```sql
SELECT id, upserted_at, deleted_by FROM {ptable}
 WHERE (upserted_log_index < ?2
        OR (upserted_log_index = ?2 AND upserted_part < ?3))
   [ AND deleted_by IS NULL | AND NOT (deleted_by IS NULL) ]
   [ AND id > ?4 ]
 ORDER BY id LIMIT ?1
```
Run: prepare + rows. Binds: `?1` int (the limit, appears last in the text), `?2` int (twice), `?3` int, optional `?4` text. Reads: text, int, text? (only tested for NULL).

**P11** `event-sorcerer-sdk/src/storage/projection.rs` — production — UPDATE
```sql
UPDATE {ptable} SET delete_after = ? WHERE id = ?
```
Binds: int?, text.

**P12** `event-sorcerer-sdk/src/storage/projection.rs` — production — SELECT
```sql
SELECT ⟨ROW_COLUMNS⟩ FROM {ptable} WHERE id = ? AND deleted_by IS NULL
```
Bind: text. Reads (9): text, int, blob, blob, int?, text?, int, int, int.

**P13** `event-sorcerer-sdk/src/storage/projection.rs` — production — SELECT, four shapes
```sql
SELECT ⟨ROW_COLUMNS⟩ FROM {ptable} [WHERE [id > ?2] [AND] [deleted_by IS NULL]] ORDER BY id LIMIT ?1
```
Binds: `?1` int, optional `?2` text. Reads as P12.

**P14** `event-sorcerer-sdk/src/storage/projection.rs` — production — SELECT
```sql
SELECT count(*) FROM {ptable} WHERE deleted_by IS NULL
```
No binds. Reads: int.

**P15** `event-sorcerer-sdk/src/storage/projection.rs` — production — CREATE TABLE (created lazily, not in the init script)
```sql
CREATE TABLE IF NOT EXISTS es_checkpoint_projection_staging (
    projection_type TEXT NOT NULL,
    id TEXT NOT NULL,
    source_index INTEGER NOT NULL,
    headers BLOB NOT NULL,
    body BLOB NOT NULL,
    delete_after INTEGER,
    deleted_by TEXT,
    upserted_at INTEGER NOT NULL,
    upserted_log_index INTEGER NOT NULL,
    upserted_part INTEGER NOT NULL,
    PRIMARY KEY (projection_type, id)
)
```
Run: execute.

**P16** `event-sorcerer-sdk/src/storage/projection.rs` — production — INSERT OR REPLACE
```sql
INSERT OR REPLACE INTO es_checkpoint_projection_staging (projection_type, ⟨ROW_COLUMNS⟩)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
```
Binds (10): text, then the 9 row values as P4.

**P17** `event-sorcerer-sdk/src/storage/projection.rs` — production — DELETE — `DELETE FROM es_checkpoint_projection_staging` — execute (guarded by `table_exists`).

**P18** `event-sorcerer-sdk/src/storage/projection.rs` — production — DELETE — `DELETE FROM {ptable}` — execute.

**P19** `event-sorcerer-sdk/src/storage/projection.rs` — production — INSERT ... SELECT with a bound filter
```sql
INSERT INTO {ptable} (⟨ROW_COLUMNS⟩)
SELECT ⟨ROW_COLUMNS⟩ FROM es_checkpoint_projection_staging WHERE projection_type = ?
```
Run: prepare + bind + run_ignore_rows. Bind: text.

`projection.rs` tests (from line 802) contain no SQL of their own.

### `demux.rs`

Production code has no SQL. Tests (`mod tests`, from line 1682):

| Citation | SQL | Kind | How run |
|---|---|---|---|
| `event-sorcerer-sdk/src/storage/demux.rs:2951@840631dfed67` | `SELECT COUNT(*) FROM es_link_edges` | SELECT | prepare + rows; reads int. Upper-case `COUNT`. |
| `event-sorcerer-sdk/src/storage/demux.rs:4051@840631dfed67` | `SELECT name FROM sqlite_master WHERE type = 'index'` | SELECT | prepare + rows; reads text |
| `event-sorcerer-sdk/src/storage/demux.rs:4169@840631dfed67` | `DELETE FROM es_events` | DELETE | execute |

`demux.rs` runs `state_machine::init_sql()` alone as `init_sql`. `demux.rs:2583@840631dfed67` and `:5033@840631dfed67` pass the hostile table name `es_events"; DROP TABLE es_events--` to production code; it reaches SQL only as a bound value (E27), and `quote_identifier` would double the `"` if it went further.

---

## 9. `turso-conformance/` (separate crate, excluded from the workspace)

Everything here is test code that calls `turso_core::Connection` directly (`execute`, `query`, `prepare`); none of it goes through `Sql`/`Conn`. The crate pins turso behaviours that the production statements rely on. Listed by distinct statement text per file.

**`turso-conformance/src/lib.rs`**
- `:23@840631dfed67` `PRAGMA journal_mode = mvcc`

**`turso-conformance/tests/smoke.rs`**
- `:11@840631dfed67`, `:38@840631dfed67` `CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)`
- `:13@840631dfed67`, `:44@840631dfed67` `INSERT INTO t (k, v) VALUES (1, 'a')`
- `:17@840631dfed67` `SELECT v FROM t WHERE k = 1`
- `:40@840631dfed67` `BEGIN CONCURRENT`; `:46@840631dfed67` `COMMIT`

**`turso-conformance/tests/claim_bounded_eviction_chunk.rs`**
- `:236@840631dfed67` `CREATE TABLE events (id INTEGER PRIMARY KEY, delete_after INTEGER)`
- `:240@840631dfed67` `CREATE INDEX events_delete_after ON events ({columns})` where `{columns}` is `delete_after, id` or `delete_after, id DESC` (`:214@840631dfed67`, `:215@840631dfed67`)
- `:254@840631dfed67` `INSERT INTO events (id, delete_after) VALUES ({id}, NULL)`; `:272@840631dfed67` `... VALUES ({id}, {delete_after})`
- `:280@840631dfed67` `SELECT id FROM events ORDER BY id`
- `:311@840631dfed67` `SELECT 1 FROM events WHERE delete_after < {cutoff} LIMIT 1`
- `:122@840631dfed67` `DELETE FROM events WHERE delete_after < {cutoff} ORDER BY delete_after, id LIMIT {limit}` (expected to be **refused** by turso; the test is a tripwire)
- `DELETE FROM events WHERE id IN (SELECT id FROM events WHERE delete_after < {cutoff} ORDER BY delete_after, id LIMIT {limit})` (the production spelling of E28/P8/P9's pick)
- the same without `ORDER BY`; the same with `ORDER BY delete_after` only (controls)
- `:450@840631dfed67` `SELECT id FROM events WHERE delete_after < {cutoff} ORDER BY delete_after, id LIMIT {limit}` (made with `replacen("DELETE FROM", "SELECT id FROM", 1)`)

**`turso-conformance/tests/claim_checkpoint_failed_is_durable.rs`**
- `:378@840631dfed67` `CREATE TABLE t (k INTEGER PRIMARY KEY, v BLOB)`
- `:382@840631dfed67` `PRAGMA wal_checkpoint(TRUNCATE)`
- `:391@840631dfed67` `BEGIN`; `:396@840631dfed67` `COMMIT`
- `:393@840631dfed67` `INSERT INTO t (k, v) VALUES (1, randomblob({blob}))`
- `:439@840631dfed67` `SELECT count(*) FROM t WHERE k = 1`

**`turso-conformance/tests/claim_conditional_upsert.rs`**
- `:29@840631dfed67` `CREATE TABLE widgets_projections (id TEXT PRIMARY KEY, source_index INTEGER NOT NULL, body TEXT NOT NULL)`
- `:42@840631dfed67` `INSERT INTO widgets_projections (id, source_index, body) VALUES ('{id}', {source_index}, '{body}') ON CONFLICT(id) DO UPDATE SET source_index = excluded.source_index, body = excluded.body WHERE excluded.source_index > widgets_projections.source_index`
- `:147@840631dfed67` the same with `RETURNING id` (the shape of P5)
- `:55@840631dfed67` `SELECT id, source_index, body FROM widgets_projections ORDER BY id`
- `:129@840631dfed67`, `:208@840631dfed67` `BEGIN`; `:133@840631dfed67`, `:224@840631dfed67` `COMMIT`

**`turso-conformance/tests/claim_mvcc_granularity.rs`**
- `:25@840631dfed67` `CREATE TABLE events (k INTEGER PRIMARY KEY, payload TEXT)`
- `:34@840631dfed67` `INSERT INTO events (k, payload) VALUES ({k}, 'p{k}')`
- `:175@840631dfed67` `INSERT INTO events (k, payload) VALUES ({k}, 'upserted{k}') ON CONFLICT(k) DO UPDATE SET payload = 'upserted{k}'` (a `DO UPDATE` with no `WHERE` and a literal on the right)
- `:49@840631dfed67` (and `:50@840631dfed67`, `:80@840631dfed67`, `:81@840631dfed67`, `:119@840631dfed67`, `:120@840631dfed67`, `:152@840631dfed67`, `:153@840631dfed67`) `BEGIN CONCURRENT`; `:55@840631dfed67` (and `:56@840631dfed67`, `:88@840631dfed67`, `:89@840631dfed67`, `:125@840631dfed67`, `:126@840631dfed67`, `:158@840631dfed67`, `:159@840631dfed67`) `COMMIT`

**`turso-conformance/tests/claim_on_delete_cascade.rs`**
- `:22@840631dfed67` `PRAGMA foreign_keys = ON`
- `:24@840631dfed67` `CREATE TABLE events (id TEXT PRIMARY KEY, payload TEXT)`
- `:27@840631dfed67` `CREATE TABLE link_edges (link_key TEXT NOT NULL, target_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE, source_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE, PRIMARY KEY (link_key, target_id, source_id))`
- `:39@840631dfed67`, `:41@840631dfed67` `INSERT INTO events (id, payload) VALUES ('A', 'caused')` / `('C', 'causing')`
- `:45@840631dfed67` `INSERT INTO link_edges (link_key, target_id, source_id) VALUES ('physical', 'A', 'C')`
- `:54@840631dfed67` `SELECT COUNT(*) FROM link_edges`
- `:75@840631dfed67` `DELETE FROM events WHERE id = 'A'`; `:95@840631dfed67` `... = 'C'`

**`turso-conformance/tests/claim_orphan_wal_policy.rs`**
- `:59@840631dfed67` `SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name`
- `:80@840631dfed67` `CREATE TABLE old_t (x, b); CREATE TABLE old_v (w);` (two statements, typeless columns)
- `:84@840631dfed67` `INSERT INTO old_t VALUES ({i}, randomblob(200)); INSERT INTO old_v VALUES (randomblob(300));` (two statements, **no column list**)
- `:160@840631dfed67` `BEGIN; CREATE TABLE z (q); ROLLBACK;` (transaction control inside a multi-statement string)

**`turso-conformance/tests/claim_query_only_refuses_writes.rs`**
- `:33@840631dfed67` `CREATE TABLE t (k INTEGER PRIMARY KEY)`; `:86@840631dfed67` `CREATE TABLE u (x)`
- `:35@840631dfed67` (and `:63@840631dfed67`, `:65@840631dfed67`, `:83@840631dfed67`, `:123@840631dfed67`, `:154@840631dfed67`, `:159@840631dfed67`) `INSERT INTO t (k) VALUES ({1|2|3})`
- `:41@840631dfed67` `SELECT k FROM t ORDER BY k`
- `:69@840631dfed67`, `:87@840631dfed67` `PRAGMA user_version = 7`; `:144@840631dfed67` `PRAGMA foreign_keys = ON`
- `:84@840631dfed67` `UPDATE t SET k = 3 WHERE k = 1`; `:85@840631dfed67` `DELETE FROM t`
- `:158@840631dfed67` `BEGIN`; `:161@840631dfed67` `COMMIT`

**`turso-conformance/tests/claim_quoted_dotted_table_names.rs`**
- `:19@840631dfed67` `CREATE TABLE "metrics.health_projections" (id TEXT PRIMARY KEY, delete_after INTEGER, body TEXT NOT NULL); CREATE INDEX "metrics.health_projections_delete_after_id" ON "metrics.health_projections" (delete_after, id)` (two statements)
- `:113@840631dfed67` the same with `IF NOT EXISTS` on both
- `:59@840631dfed67` `INSERT OR REPLACE INTO "metrics.health_projections" (id, delete_after, body) VALUES ('a', 10, 'first'), ('b', 500, 'second')` (**multi-row VALUES**)
- `:143@840631dfed67` `INSERT INTO "metrics.health_projections" (id, delete_after, body) VALUES ('a', 10, 'first')`
- `:40@840631dfed67` `SELECT body FROM "metrics.health_projections" WHERE delete_after < 100 ORDER BY delete_after, id`
- `:68@840631dfed67` `SELECT count(*) FROM "metrics.health_projections"`
- `:75@840631dfed67` `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'metrics.health_projections'`
- `:84@840631dfed67` `SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'metrics.health_projections_delete_after_id'`
- `:98@840631dfed67`, `:126@840631dfed67` `SELECT count(*) FROM sqlite_master WHERE name LIKE 'metrics.%'`
- `:91@840631dfed67` `DELETE FROM "metrics.health_projections" WHERE id = 'a'`
- `:93@840631dfed67` `DROP TABLE "metrics.health_projections"`

**`turso-conformance/tests/claim_recursive_cte_chain_delete.rs`**
- `:232@840631dfed67` `PRAGMA foreign_keys = ON`
- `:235@840631dfed67` `CREATE TABLE es_events (id TEXT PRIMARY KEY, log_index INTEGER NOT NULL, part INTEGER NOT NULL, topic TEXT NOT NULL, delete_after INTEGER)`
- `:244@840631dfed67` `CREATE TABLE es_link_edges (...)` identical to production's
- `:242@840631dfed67`, `:243@840631dfed67`, `:249@840631dfed67` the three `CREATE INDEX` statements (without `IF NOT EXISTS`)
- `:256@840631dfed67` `INSERT INTO es_events (id, log_index, part, topic, delete_after) VALUES ('{id}', {log_index}, {part}, 't', NULL)`
- `:263@840631dfed67` `INSERT INTO es_link_edges (link_key, target_id, source_id) VALUES ('{key}', '{target}', '{source}')`
- `:334@840631dfed67` `SELECT id FROM es_events ORDER BY id`
- `:349@840631dfed67` `SELECT link_key, target_id, source_id FROM es_link_edges ORDER BY 1, 2, 3` (**ORDER BY ordinals**)
- `CHUNK_SQL`: `WITH RECURSIVE chain(id) AS (SELECT ?1 UNION SELECT e.source_id FROM es_link_edges e JOIN chain c ON e.target_id = c.id WHERE e.link_key = ?2) DELETE FROM es_events WHERE id IN (SELECT id FROM es_events WHERE id IN (SELECT id FROM chain) ORDER BY log_index DESC, part DESC LIMIT ?3)` (E56 without `AND deleted_by IS NULL`)
- `COUNT_SQL`: the same CTE, then `SELECT count(*) FROM es_events WHERE id IN (SELECT id FROM chain)`
- `:95@840631dfed67` `ONE_LEVEL_CHUNK_SQL`: a **non-recursive** `WITH chain(id) AS (SELECT ?1 UNION SELECT e.source_id FROM es_link_edges e WHERE e.target_id = ?1 AND e.link_key = ?2) DELETE ...` (control)
- `:107@840631dfed67` `ANY_KEY_CHUNK_SQL`: the recursive CTE with `WHERE ?2 IS NOT NULL` (control; **`IS NOT NULL` on a placeholder**)
- `:120@840631dfed67` `UNION_ALL_COUNT_SQL`: `WITH RECURSIVE chain(id, depth) AS (SELECT ?1, 0 UNION ALL SELECT e.source_id, c.depth + 1 FROM es_link_edges e JOIN chain c ON e.target_id = c.id WHERE e.link_key = ?2 AND c.depth < ?3) SELECT count(*) FROM chain` (control)
- Binds (`:304@840631dfed67`): prepare + `bind_at` with text, text, int.

**`turso-conformance/tests/claim_savepoint_rollback_to.rs`**
- `:50@840631dfed67` `CREATE TABLE events (k INTEGER PRIMARY KEY, payload TEXT)`
- `:58@840631dfed67` `INSERT INTO events (k, payload) VALUES ({k}, 'p{k}')`
- `:66@840631dfed67` `SELECT k FROM events ORDER BY k`
- `:43@840631dfed67` `BEGIN`; `:45@840631dfed67` `BEGIN CONCURRENT`; `:93@840631dfed67` `SAVEPOINT entry_7`; `:95@840631dfed67` `RELEASE entry_7`; `:118@840631dfed67` `ROLLBACK TO entry_7`; `:96@840631dfed67` `COMMIT` (also `entry_1`, `entry_2`, `entry_3` at `:257@840631dfed67` to `:269@840631dfed67`)

**`turso-conformance/tests/claim_wal_through_supplied_io.rs`**
- `:33@840631dfed67` `CREATE TABLE t (k INTEGER PRIMARY KEY, v BLOB)`
- `:35@840631dfed67` `INSERT INTO t (k, v) VALUES (1, randomblob(100))`

---

## 10. Values interpolated into SQL text instead of bound

### Integers and other values

| Citation | What is interpolated | Reason given in the code |
|---|---|---|
| `event-sorcerer-sdk/src/storage/event_store.rs` (E28) | `cutoff: i64` after `delete_after <`; `max_events: u64` after `LIMIT` | Doc comment: "`cutoff` and `max_events` are interpolated rather than bound so the pick is textually the one the conformance test measures." |
| `event-sorcerer-sdk/src/storage/projection.rs` (P8, P9) | `cutoff: i64`, `limit: i64` | No comment at the site. `event_store.rs:1604@840631dfed67` says that `projection::expire` "picks its rows with the same predicate and order". |
| `event-sorcerer-sdk/src/storage/event_store.rs` (E34) | `cutoff: i64` | No comment about binding. The doc at `:1758@840631dfed67` says the predicate "must match [`chunk`]'s exactly". |
| `event-sorcerer-sdk/src/storage/event_store.rs` (E35) | `cutoff: i64` | None. (The matching query in the chunk itself, E32, binds the same value.) |
| `event-sorcerer-sdk/src/storage/log.rs` (L4) | `LIMIT {n}`, `n: u64` (only ever `1`) | None. |
| `event-sorcerer-sdk/src/storage/log.rs` (L4) | the keyword `ASC` or `DESC`, from a `&str` argument | None. |
| `event-sorcerer-sdk/src/storage/turso_db.rs:947@840631dfed67` (used at `:948@840631dfed67`, `:1003@840631dfed67`, `:1062@840631dfed67`, `:1063@840631dfed67`) | savepoint name `sp_{counter}` | None; a savepoint name cannot be a parameter. |
| `event-sorcerer-sdk/src/storage/turso_db.rs:1224@840631dfed67` (test) | `k: i64` in `VALUES ({k})` | None. |
| `event-sorcerer-sdk/src/storage/log.rs:518@840631dfed67` (test) | a hand-escaped string literal, `X'..'` blob literals, `NULL` | None; the test needs rows that the production writer cannot produce. |
| `event-sorcerer-sdk/src/storage/event_store.rs` (test) | integers, `NULL`, `'row'` | Same. |

Literals that are written inline (not interpolated, but not bound either): `'table'` (`turso_db.rs`, `event_store.rs`), `'index'` (`demux.rs:4051@840631dfed67`, test), `as_projection = 0` / `= 1` (`event_store.rs`), `SELECT 1`, `LIMIT 1`, `LIMIT 0`, `e.body_start + 1`, `= NULL` in `SET`.

### Identifiers

| Citation | What is interpolated | Quoted? |
|---|---|---|
| `projection.rs`; `state_machine.rs:2737@840631dfed67` (test) | projection table name (`ProjectionTable` `Display`) | Yes, by `quote_identifier` inside `Display`. |
| `projection.rs` | index name `{name}_delete_after_id` | Yes (`delete_after_index()`). |
| `event_store.rs` (E13) (E34) | table name from an unquoted `&str` | Yes, `quote_identifier(table)` at the site. |
| `event_store.rs` (E4) (E5) (E14) | table name from a `&str` argument | **No.** Callers pass only the constants `es_bundles`, `es_checkpoint_staging_bundles`, `es_events`, `es_checkpoint_staging`. |
| `event_store.rs` | `{EVENTS_TABLE}` constant | No (constant). |
| `projection.rs` | `{STAGING_TABLE}` constant | No (constant). |
| `event_store.rs` (E31) | **column name** `source_id` / `target_id` | No (literal array). |
| `turso_db.rs:1516@840631dfed67` (test) | `quote_identifier(table)` for each optional core table | Yes. |
| Column lists `EVENT_COLUMNS`, `BUNDLE_COLUMNS`, `PURGE_COLUMNS`, `RECALC_COLUMNS`, `ROW_COLUMNS`; `projection.rs` builds `col = excluded.col` from a split of `ROW_COLUMNS` | column names | No (constants). |

### SQL fragments passed between functions as strings

- `event_store.rs` `exists(conn, sql: &'static str, id)`; `log.rs` `delete_entries(conn, sql: &'static str, index)`; `event_store.rs` `any_row(conn, sql: &str)`: whole statements as arguments.
- `event_store.rs` `select_purges(conn, sql: Sql, ...)`: an `Sql` value as an argument, with an optional bind.
- `event_store.rs` `select_recalcs(conn, filter: &str, ...)`: the tail (`WHERE ...` or `ORDER BY ... [LIMIT 1]`) as an argument.
- `event_store.rs` `after_sql(select: &str, topic)`: the `SELECT ... FROM ...` head as an argument.
- `event_store.rs` `DOOMED` `CHAIN_CTE`: a subselect and a CTE prefix shared by a `SELECT` and a `DELETE`.
- `event_store.rs` and `projection.rs` `doomed_ids`: a subselect built once and spliced into two statements (`projection.rs`) or one (`event_store.rs`).
- `turso_db.rs:171@840631dfed67` `open(storage, tables, init_sql: &str, layout_probes: &[&str], on_open)`: the public signature takes a script and a list of statements as strings.

---

## 11. Required SQL features (deduplicated checklist)

Each item has one example citation. "(test)" or "(conformance)" marks a feature that production code does not use.

### Statements and how they are run
- [ ] A statement with no parameters run by `execute` — `event_store.rs`
- [ ] A statement prepared, bound by 1-based position, and run with rows ignored — `event_store.rs`
- [ ] A statement prepared, bound, and run with a row callback that reads typed columns by position — `event_store.rs`
- [ ] A row-returning statement whose rows are only counted as "at least one" (existence checks) — `event_store.rs`
- [ ] A **write** statement that returns rows (`RETURNING`) and is run with the row callback — `projection.rs`
- [ ] A statement that is prepared and never run (`LIMIT 0` layout probes; success of `prepare` is the result) — `turso_db.rs`, text at `event_store.rs`
- [ ] A **multi-statement string** run by one `execute`: the 16-statement init script — `mod.rs`; and `CREATE TABLE ...; CREATE INDEX ...;` — `projection.rs`
- [ ] A statement whose shape is decided at runtime (optional `WHERE` terms, optional `LIMIT`, optional trailing condition) with a matching variable number of binds — `event_store.rs`, `log.rs`, `projection.rs`
- [ ] One SQL fragment shared by two statements (same subselect in a `SELECT` and a `DELETE`; same CTE prefix; same tail behind two different `SELECT` heads) — `event_store.rs`, `event_store.rs`

### Placeholders
- [ ] Anonymous `?`, bound in text order — `log.rs`
- [ ] Numbered `?1`, `?2`, ... — `event_store.rs`
- [ ] The same numbered placeholder used more than once — `event_store.rs` (`?1` twice), `event_store.rs` (`?2` twice, `?5` twice)
- [ ] Numbered placeholders that appear out of numeric order in the text (`LIMIT ?1` at the end; `?4` before `?3`) — `projection.rs`, `event_store.rs`
- [ ] Optional highest-numbered placeholders (`?4`, or `?5` and `?6`, present only in some shapes) — `event_store.rs`
- [ ] A placeholder as a **selected value** in `INSERT ... SELECT ?, id, ?` — `event_store.rs`
- [ ] A placeholder as the whole select list of a `SELECT` with no `FROM` (CTE seed `SELECT ?1`) — `event_store.rs`
- [ ] `LIMIT` as a bound parameter — `event_store.rs`; `LIMIT` as an inlined integer — `event_store.rs`; `LIMIT 1` / `LIMIT 0` literals — `event_store.rs`, `log.rs`
- [ ] No statement mixes `?` and `?N`.
- [ ] Bound value types: text, integer (i64), blob, NULL; nullable integer, nullable text, nullable blob — `event_store.rs`, `log.rs`
- [ ] A boolean stored and bound as integer 0/1 — `event_store.rs`
- [ ] `IS NOT NULL` applied to a placeholder (conformance) — `turso-conformance/tests/claim_recursive_cte_chain_delete.rs:112@840631dfed67`

### Identifiers
- [ ] Plain unquoted table and column names — everywhere
- [ ] Column names that are SQLite non-reserved keywords, unquoted: `key`, `value`, `mode`, `part`, `topic`, `bytes` — `event_store.rs`
- [ ] Quoted identifiers that contain a dot (`"metrics.health_projections"`, `"es.topics_projections"`), for tables and for an index — `projection.rs`, rule at `event-sorcerer-wire/src/topic.rs:258@840631dfed67`
- [ ] The `quote_identifier` rule: wrap in `"`, double each embedded `"`, nothing else
- [ ] Table names chosen at runtime (projection type; one of two fixed tables) — `projection.rs`, `event_store.rs`
- [ ] An index name derived at runtime — `projection.rs`
- [ ] A column name chosen at runtime from a fixed set — `event_store.rs`
- [ ] A column qualified by a **quoted dynamic table name** (`"t".source_index`) — `projection.rs`
- [ ] Table aliases without `AS` (`es_events e`, `es_bundles b`, `es_link_edges l`, `chain c`) — `event_store.rs`, `event_store.rs`
- [ ] The same alias letter for different tables in different statements (`e` is `es_events` in most, `es_link_edges` in the CTE) — `event_store.rs`
- [ ] Alias-qualified columns (`e.id`, `b.bytes`, `l.link_key`, `c.id`) — `event_store.rs`
- [ ] The `excluded` pseudo-table in an upsert — `projection.rs`
- [ ] Reads of the catalog: `sqlite_schema` — `turso_db.rs`; `sqlite_master` — `event_store.rs`; with columns `name`, `type`
- [ ] Bare savepoint names `sp_{n}` — `turso_db.rs:947@840631dfed67`

### SELECT
- [ ] Column list; `SELECT 1`; `SELECT count(*)` — `event_store.rs`, `event_store.rs`
- [ ] A boolean expression as a selected column (`deleted_by IS NULL`), read back as integer — `event_store.rs`
- [ ] A function call with arithmetic arguments as a selected column: `substr(b.bytes, e.body_start + 1, e.part_end - e.body_start)` (blob `substr`, `+`, `-`) — `event_store.rs`
- [ ] `JOIN ... ON` (inner, written as bare `JOIN`) — `event_store.rs`
- [ ] `LEFT JOIN ... ON` — `event_store.rs`
- [ ] Two joins in one statement — `event_store.rs`
- [ ] A join against a CTE name — `event_store.rs`
- [ ] `WHERE` with `AND` — `event_store.rs`; `OR` — `event_store.rs`; `NOT (...)` — `projection.rs`; parenthesised groups, nested two deep — `event_store.rs`
- [ ] Comparison operators `=`, `<`, `<=`, `>`, `>=` — `log.rs`, `log.rs`, `event_store.rs`, `projection.rs`
- [ ] Column compared with column across tables (join conditions) and `excluded.x > "t".x` — `projection.rs`
- [ ] Column compared with a string literal (`type = 'table'`) and with an integer literal (`as_projection = 0`) — `event_store.rs`, `event_store.rs`
- [ ] `IS NULL` — `event_store.rs`; `IS NULL OR col < ?` — `event_store.rs`
- [ ] `IS NOT NULL` — not used in production; `NOT (x IS NULL)` is used instead — `projection.rs`
- [ ] `IN (subselect)` — `event_store.rs`; nested `IN (subselect)` inside an `IN (subselect)` — `event_store.rs`; `IN (SELECT id FROM <cte>)` — `event_store.rs`
- [ ] `NOT EXISTS (subselect)` correlated only through a shared placeholder — `event_store.rs`
- [ ] A subselect with its own `WHERE`, `ORDER BY` and `LIMIT` — `event_store.rs`
- [ ] `SELECT ... FROM (subquery)` with **no alias** on the subquery — `event_store.rs`
- [ ] `ORDER BY` one column — `projection.rs`; two columns — `event_store.rs`; three columns across two aliases — `event_store.rs`
- [ ] `ORDER BY ... ASC` / `DESC` chosen at runtime — `log.rs`; `ORDER BY a DESC, b DESC` — `event_store.rs`
- [ ] `ORDER BY` + `LIMIT` with no `OFFSET` (keyset paging throughout) — `event_store.rs`
- [ ] `WITH RECURSIVE name(col) AS (seed UNION recursive-select)` in front of a `SELECT` — `event_store.rs`
- [ ] The same CTE in front of a `DELETE` — `event_store.rs`
- [ ] `UNION` (deduplicating; the code relies on it to end cycles) — `event_store.rs`
- [ ] `UNION ALL`, a non-recursive `WITH`, a two-column CTE, arithmetic on a CTE column (conformance) — `turso-conformance/tests/claim_recursive_cte_chain_delete.rs:120@840631dfed67`, `:95@840631dfed67`
- [ ] `ORDER BY 1, 2, 3` ordinals (conformance) — `turso-conformance/tests/claim_recursive_cte_chain_delete.rs:349@840631dfed67`
- [ ] `LIKE` (conformance) — `turso-conformance/tests/claim_quoted_dotted_table_names.rs:98@840631dfed67`
- [ ] `COUNT(*)` in upper case (test) — `demux.rs:2951@840631dfed67`

### INSERT
- [ ] `INSERT INTO t (cols) VALUES (?, ...)` with 2 to 13 values — `event_store.rs`
- [ ] `INSERT OR REPLACE INTO ...` — `log.rs`
- [ ] `INSERT ... ON CONFLICT (id) DO NOTHING` — `event_store.rs`
- [ ] `INSERT ... ON CONFLICT(id) DO UPDATE SET col = excluded.col, ... WHERE excluded.x > "t".x RETURNING id` — `projection.rs`
- [ ] `INSERT INTO t (cols) SELECT cols FROM other` — `event_store.rs`
- [ ] `INSERT INTO t (cols) SELECT cols FROM other WHERE col = ?` — `projection.rs`
- [ ] `INSERT INTO t (cols) SELECT ?, col, ? FROM other WHERE ...` — `event_store.rs`
- [ ] Inline literals in `VALUES`: integers, strings, `NULL`, `CAST('..' AS BLOB)`, `X'0102'` (test) — `log.rs:517@840631dfed67`, `event_store.rs`
- [ ] `DO UPDATE SET col = 'literal'` with no `WHERE`; multi-row `VALUES`; `INSERT INTO t VALUES (...)` with no column list; `randomblob(n)` (conformance) — `turso-conformance/tests/claim_mvcc_granularity.rs:175@840631dfed67`, `claim_quoted_dotted_table_names.rs:59@840631dfed67`, `claim_orphan_wal_policy.rs:84@840631dfed67`

### UPDATE
- [ ] `UPDATE t SET col = ? WHERE col = ?` — `event_store.rs`
- [ ] `SET` with two and three columns — `event_store.rs`, `event_store.rs`
- [ ] `SET col = NULL` as a literal — `event_store.rs`; setting NULL through a bound value — `event_store.rs`
- [ ] `WHERE` with three `AND` terms, one of them an integer literal — `event_store.rs`
- [ ] `UPDATE` on a quoted dynamic table — `projection.rs`

### DELETE
- [ ] `DELETE FROM t` with no `WHERE` — `event_store.rs`
- [ ] `DELETE FROM t WHERE col = ?` and with `AND` — `event_store.rs`
- [ ] `DELETE ... WHERE id IN (subselect with ORDER BY and LIMIT)`, optionally followed by `AND NOT (...)` — `projection.rs`
- [ ] `DELETE ... WHERE ... AND (... OR ...) AND NOT EXISTS (...)` — `event_store.rs`
- [ ] `WITH RECURSIVE ... DELETE ...` — `event_store.rs`
- [ ] `DELETE ... ORDER BY ... LIMIT` directly on the `DELETE` is **not** used and is expected to be refused by turso (conformance tripwire) — `turso-conformance/tests/claim_bounded_eviction_chunk.rs:122@840631dfed67`

### DDL
- [ ] `CREATE TABLE IF NOT EXISTS` — `event_store.rs`; plain `CREATE TABLE` (test) — `turso_db.rs`
- [ ] Column types `INTEGER`, `TEXT`, `BLOB` only — `event_store.rs`; a column with no type (test) — `turso_db.rs`
- [ ] `NOT NULL`; nullable columns by omission — `event_store.rs`
- [ ] Column-level `PRIMARY KEY` on `INTEGER` (rowid alias) and on `TEXT` — `event_store.rs`, `event_store.rs`
- [ ] Table-level composite `PRIMARY KEY (a, b)` and `(a, b, c)` — `event_store.rs`, `event_store.rs`
- [ ] Column-level `REFERENCES t(col) ON DELETE CASCADE`, twice in one table, combined with `NOT NULL` — `event_store.rs`
- [ ] `REFERENCES t (col) DEFERRABLE INITIALLY DEFERRED` (test) — `turso_db.rs`
- [ ] `CREATE INDEX IF NOT EXISTS name ON t (a)` and `(a, b)` — `event_store.rs`, `event_store.rs`
- [ ] `CREATE INDEX` with a quoted index name on a quoted table — `projection.rs`
- [ ] `CREATE INDEX ... (a, b DESC)` (conformance) — `turso-conformance/tests/claim_bounded_eviction_chunk.rs:215@840631dfed67`
- [ ] `DROP TABLE IF EXISTS "t"` — `projection.rs`; `DROP TABLE t` (test) — `turso_db.rs:1453@840631dfed67`
- [ ] Not used anywhere: `UNIQUE`, `CHECK`, `DEFAULT`, `AUTOINCREMENT`, table-level `FOREIGN KEY`, `WITHOUT ROWID`, `STRICT`, `ALTER TABLE`, `DROP INDEX`, views, triggers.

### Transaction control and PRAGMA
- [ ] `BEGIN`, `COMMIT`, `ROLLBACK` — `turso_db.rs:881@840631dfed67`, `:907@840631dfed67`, `:846@840631dfed67`
- [ ] `SAVEPOINT name`, `RELEASE name`, `ROLLBACK TO name` — `turso_db.rs:948@840631dfed67`, `:1003@840631dfed67`, `:1062@840631dfed67`
- [ ] `BEGIN CONCURRENT` (conformance; production only mentions it in a comment) — `turso-conformance/tests/smoke.rs:40@840631dfed67`
- [ ] Transaction control inside a multi-statement string (conformance) — `turso-conformance/tests/claim_orphan_wal_policy.rs:160@840631dfed67`
- [ ] `PRAGMA name = ON` — `turso_db.rs`
- [ ] `PRAGMA name = 7`, `PRAGMA name = mvcc`, `PRAGMA name(ARG)` (conformance) — `turso-conformance/tests/claim_query_only_refuses_writes.rs:69@840631dfed67`, `turso-conformance/src/lib.rs:23@840631dfed67`, `turso-conformance/tests/claim_checkpoint_failed_is_durable.rs:382@840631dfed67`
- [ ] The rule that `Sql::new` enforces today: a checked statement must not start with `BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT` or `RELEASE` — `turso_db.rs:416@840631dfed67`

### Not used in production (so the builder does not need them for the event-sorcerer-sdk inventory)
`GROUP BY`, `HAVING`, `DISTINCT`, `OFFSET`, `BETWEEN`, `CASE`, `LIKE`, `<>`/`!=`, `IS NOT NULL`, `IN (list)`, `EXISTS` (only `NOT EXISTS`), aggregates other than `count(*)`, scalar functions other than `substr`, `CAST`, blob/hex literals, `||`, column aliases (`AS`), window functions, `UNION ALL`, `RIGHT`/`FULL`/`CROSS JOIN`, multi-row `VALUES`, `UPDATE ... FROM`, `REPLACE INTO`, `INSERT OR IGNORE`, named parameters (`:x`, `@x`, `$x`).

---

## 12. Things that a typed single-statement builder would have trouble with

1. **Multi-statement strings are part of the API.** `turso_db::open` takes `init_sql: &str` (16 statements in production) and `layout_probes: &[&str]` (`turso_db.rs:171@840631dfed67`). `projection::create_sql` returns two statements in one string (`projection.rs`).
2. **Tests edit production SQL as text.** `log.rs` calls `INIT_SQL.replace(...)`; `event_store.rs` calls `.replace(...)`, `.split_inclusive(';')` and filters statements by substring to rebuild an older schema.
3. **Prepare-only probes.** Five `SELECT ... LIMIT 0` statements exist so that `prepare` fails on an older layout (`turso_db.rs`). They must be allowed to name columns that the current schema type says nothing special about, and they are never executed.
4. **A write that returns rows.** The upsert (`projection.rs`) is run with `run_with_row_callback`, and the presence of a row is the result.
5. **Text identity with the conformance crate.** `event_store.rs` says the cutoff and limit are inlined so that the pick "is textually the one the conformance test measures". A builder that always binds, or that renders differently (quoting, whitespace, `ASC`), changes that text. The conformance statements themselves are raw strings in a crate outside the workspace.
6. **CTE in front of a `DELETE`, with subselects nested two deep, each with its own `ORDER BY`/`LIMIT`** (`event_store.rs`), and the same CTE and subselect reused by a `SELECT` with the same binds (`event_store.rs`).
7. **Placeholders with no type context**: `SELECT ?1` as a CTE seed (`event_store.rs`) and `SELECT ?, id, ?` in an `INSERT ... SELECT` (`event_store.rs`).
8. **Runtime-shaped statements with numbered placeholders**: optional `?4`, or `?5`/`?6`, and placeholder numbers that do not follow text order (`event_store.rs`, `event_store.rs`, `projection.rs`).
9. **Helpers that take SQL fragments**: a `SELECT` head (`after_sql`), a tail (`select_recalcs`), a whole statement (`exists`, `any_row`, `delete_entries`, `select_purges`). See section 10.
10. **Identifiers chosen at runtime in every position**: table (quoted and unquoted), index name, a column name (`event_store.rs`), a quoted table name as a column qualifier (`projection.rs`), and a sort direction (`log.rs`).
11. **A `SET` list derived by splitting a column-list string** (`projection.rs`).
12. **An unaliased subquery in `FROM`** (`event_store.rs`) and a **boolean expression as a selected column** read as an integer (`event_store.rs`).
13. **A `LEFT JOIN` whose NULL result is deliberately read as a non-null blob** so that a missing bundle row fails the read (`event_store.rs:1098@840631dfed67`).
14. **SQL that bypasses `Sql`/`Conn`**: the production `PRAGMA foreign_keys = ON` on the raw connection (`turso_db.rs`), the nine transaction-control calls through `Conn::control`, and the test helpers `prepopulate` (`turso_db.rs:1311@840631dfed67`) and `raw_execute` (`mod.rs:161@840631dfed67`).
15. **Statements that are expected to fail**: a `DELETE` prepared through a query-only `Read` (`turso_db.rs:1645@840631dfed67`), an `INSERT` executed through one (`turso_db.rs:1641@840631dfed67`), and the 25 strings fed only to `Sql::new` (`turso_db.rs:1719@840631dfed67`, `:1748@840631dfed67`).
16. **Inconsistent binding of the same value**: the cutoff is inlined in E28, E34, E35, P8 and P9 but bound in E32 (`event_store.rs`). Table names from `&str` are quoted at two sites and unquoted at three (section 10).

---

## 13. Counts

Counting rule: one count per distinct SQL statement at one source site. Each statement inside a multi-statement string counts separately. A statement whose shape varies at runtime counts once. A helper that is called with several SQL texts counts once per text. Transaction control counts call sites.

### `event-sorcerer-sdk` production

| Kind | Count | Where |
|---|---|---|
| SELECT | 43 | turso_db 1; layout probes 5 (log 1, event_store 4); log 2; state_machine 1; projection 6; event_store 28 |
| INSERT (all forms) | 15 | log 2; state_machine 1; projection 4; event_store 8 |
| UPDATE | 7 | projection 1; event_store 6 |
| DELETE | 21 | log 2; state_machine 1; projection 4; event_store 14 |
| CREATE TABLE | 13 | init script 11 (log 2, state_machine 1, event_store 8); projection 2 |
| CREATE INDEX | 6 | init script 5 (event_store); projection 1 |
| DROP TABLE | 1 | projection |
| PRAGMA | 1 | turso_db |
| Transaction control | 9 | turso_db: BEGIN 2, COMMIT 1, ROLLBACK 2, SAVEPOINT 1, RELEASE 2, ROLLBACK TO 1 |
| **Total** | **116** | |

INSERT breakdown: plain `VALUES` 3 (E18, E36, E42), `INSERT OR REPLACE` 7 (L7, L8, S2, P4, P16, E4, E50), `ON CONFLICT DO NOTHING` 1 (E3), `ON CONFLICT DO UPDATE ... RETURNING` 1 (P5), `INSERT ... SELECT` 3 (P19, E24, E25).

How the 116 are run:
- `execute` with no parameters: 32. These are the 10 bare `DELETE FROM t` statements (E19 to E23, E41, E47, E53, P17, P18), P9, E24, P3, and the 19 DDL statements (16 in the init script, P1, P2, P15).
- prepare only: 5 (the layout probes).
- `Conn::control`: 9 (transaction control).
- raw connection: 1 (the PRAGMA).
- prepare + bind + `run_ignore_rows`: 30 (13 INSERTs, which is all of them except E24 and P5; 7 UPDATEs; 10 DELETEs).
- prepare + `run_with_row_callback`: 39 (38 SELECTs, and the upsert P5).

### `event-sorcerer-sdk` tests (`#[cfg(test)]`, statements that reach a database)

| Kind | Count | Where |
|---|---|---|
| CREATE TABLE | 20 | turso_db 19; mod 1 |
| INSERT | 5 | turso_db 3; log 1; event_store 1 |
| SELECT | 5 | turso_db 2; state_machine 1; demux 2 |
| DELETE | 6 | turso_db 1 (prepare only); mod 1; state_machine 2; event_store 1; demux 1 |
| DROP TABLE | 2 | turso_db 1; state_machine 1 |
| PRAGMA | 1 | turso_db |
| Init scripts derived from production text | 2 | log 1; event_store 1 |
| **Total** | **41** | |

Plus 25 strings that only reach `Sql::new` (18 refused, 7 accepted and not executed), and the fake backend's recorded transaction-control strings.

### `turso-conformance` (all test code; distinct statement texts per file)

| Kind | Count |
|---|---|
| CREATE TABLE | 18 |
| CREATE INDEX | 6 |
| INSERT | 20 |
| SELECT | 19 |
| UPDATE | 1 |
| DELETE | 11 |
| DROP TABLE | 1 |
| PRAGMA | 6 |
| Transaction control | 18 |
| **Total** | **100** |

### Production versus test

- Production: 116 (all in `event-sorcerer-sdk/src/storage/`).
- Test, in the workspace: 41.
- Test, in `turso-conformance/`: 100.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
