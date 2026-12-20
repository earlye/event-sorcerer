# Replace millisecond and second durations with ISO 8601 duration strings

## Context

The user noticed `ttlMillis` and `tombstoneTtlMillis` while fixing a
test on PR #71 (durable consumers), 2026-12-09, and dislikes a bare
`Millis` suffix: it invites humans to get the arithmetic wrong. Every
duration parameter, everywhere, should instead be an ISO 8601 duration
string such as `"PT30S"`.

"Everywhere" covers wire bodies, headers, CLI flags, environment
variables and config. A grep of the `.rs` files on 2026-12-09 found
these names, with the count of occurrences:

- Topic body fields: `ttlMillis` (100), `tombstoneTtlMillis` (84).
- Headers whose values are milliseconds: `es-ttl` ("the retention this
  event asks for, in milliseconds from ingestion") and
  `es-governing-ttl` (`--governing-ttl-millis` in tests).
- CLI flags and their environment variables:
  - `--heartbeat-interval-millis` / `EVENT_SORCERER_HEARTBEAT_INTERVAL_MILLIS`
  - `--election-timeout-min-millis` / `EVENT_SORCERER_ELECTION_TIMEOUT_MIN_MILLIS`
  - `--election-timeout-max-millis` / `EVENT_SORCERER_ELECTION_TIMEOUT_MAX_MILLIS`
  - `--ws-until-grace-millis` / `EVENT_SORCERER_WS_UNTIL_GRACE_MILLIS`
  - `--metrics-interval-secs` / `EVENT_SORCERER_METRICS_INTERVAL_SECS`
  - `EVENT_SORCERER_METRICS_TTL_SECS`, `EVENT_SORCERER_TTL_INTERVAL_SECS`,
    `EVENT_SORCERER_EVICT_INTERVAL_SECS`
- Constants: `MAX_TTL_MILLIS`, `MAX_RAFT_TIMEOUT_MILLIS`,
  `DEFAULT_WS_UNTIL_GRACE_MILLIS`,
  `DEFAULT_MAX_BUNDLE_BYTES_MEASURED_AT_HEARTBEAT_MILLIS`. Internal
  constants are in scope only where they reach a user-facing name or
  value.
- Benchmarks: `ES_BENCH_SECS`, `DEFAULT_SECS`.

The grep covered only Rust source, and only names ending in
millis/ms/secs. Docs (`vision.md`, `CONTEXT.md`, ADRs, `api/` protocol
docs), other clients, and durations named without a unit suffix
(`until` grace values, intervals) still need a sweep.

There is no production deployment, so this needs no migration and no
compatibility period.

## Decisions (settled by the 2026-12-13 grill)

- **"Never".** In JSON bodies, `null` means never and the field stays
  required. Internally `Option<Duration>`; no `i64::MAX` sentinel, so the
  saturating-sum code becomes an explicit `None` branch. The same rule
  holds everywhere: never is written as an explicit `null` (the literal
  text `null` in headers, flags and env vars), and a missing value is an
  error. This replaces the documented "absent `es-ttl` is infinity" and
  "absent `es-governing-ttl` is unlimited" (`vision.md`, `vision.md`),
  which must be rewritten.
- **Units.** Accept `W` (7 days), `D` (24 hours), `H`, `M` (minutes,
  after `T`) and `S`. Reject years and months with a clear error.
- **Precision.** A fraction is allowed on the seconds component only,
  with `.` as the separator, down to a millisecond. Finer precision is an
  error; never round.
- **Names.** Hard rename, no compatibility: `ttl`, `tombstoneTtl`,
  `governing-ttl` (group config key), and flags and env vars without
  `-millis`/`-secs`. Header names are unchanged. Old names are rejected.
- **Scope.** Every user-facing duration: wire bodies, headers, flags,
  env vars, config, benchmarks (`ES_BENCH_SECS`), and docs (`vision.md`,
  `CONTEXT.md`, ADRs, `api/` protocol docs, other clients). Internal
  constants change only where they reach a user-facing name or value.
  Durations named without a unit suffix still need a sweep.

## Relevant files

- `event-sorcerer-wire/src/topic.rs` — `TopicCreatedBody`,
  `topic.changed` decoding, and the `ttlMillis`/`tombstoneTtlMillis`
  fields.
- `event-sorcerer-wire/src/lib.rs` — `ES_TTL`, `ES_GOVERNING_TTL`.
- `api/src/routes/ws.rs` — `--ws-until-grace-millis`.
- `event-sorcerer-sdk/src/storage/registry.rs` — writes `i64::MAX` as
  "never" for the `es.consumers` entry.

## Grill Log

### 2026-12-13

- Q: How does a duration say "never"? — A: Explicit `null` with the
  field still required (a missing field stays an error). Internally
  `Option<Duration>` with no `i64::MAX` sentinel. Chosen because it is
  easier to relax later to also accept an absent field than to tighten
  the other way. Headers and flags have no `null`, so they need their
  own answer (Q5 below).
- Q: Which units are allowed? — A: Accept `W` (7 days), `D` (24 hours),
  `H`, `M` (minutes, after `T`) and `S`. Reject years and months
  (`P1Y`, `P1M`) with a clear error; write `P30D` for roughly a month.
  Durations are elapsed time from ingestion, so a day of exactly 24
  hours is safe.
- Q: Precision? — A: Accept a fraction on the seconds component only
  (`PT0.5S`), with `.` as the separator, down to millisecond precision.
  Reject anything finer (`PT0.0005S`) with an error; never round.
  Microseconds were considered and declined: timestamps and stored
  durations are integer milliseconds (`CONTEXT.md:575@840631dfed67`, `vision.md:168@840631dfed67`),
  so finer input would have nothing to act on. The rule can be relaxed
  later if timestamps ever move to microseconds.
- Q: Field and flag names? — A: Hard rename, no compatibility: `ttlMillis`
  becomes `ttl`, `tombstoneTtlMillis` becomes `tombstoneTtl`, and every
  CLI flag and env var drops `-millis`/`-secs` (for example
  `--heartbeat-interval`, `EVENT_SORCERER_HEARTBEAT_INTERVAL`). The
  group-configuration key `governing-ttl-millis` becomes `governing-ttl`.
  Headers `es-ttl` and `es-governing-ttl` keep their names; only the
  value format changes. The old names are rejected as unknown fields.
- Q5: How do headers and flags say "never"? — A: Same as bodies: an
  explicit `null`, and a missing value is an error. (My first proposal,
  keeping "absent means unlimited" for headers, was overruled: it is easy
  to relax to accept absence later, and impossible to tighten.) The user
  was interrupted mid-run to correct this.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*

*Note: the citations in this file were converted after the fact. Their commit shas were replaced by the commit that the repository history was flattened into, and their line numbers were remapped so that each still points at the same text.*
