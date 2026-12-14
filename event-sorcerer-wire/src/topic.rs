//! Topic control events and projection-type names: `topic.created` and `topic.changed`, their
//! bodies, the rules for projection-type names, and the mapping from a projection type to its
//! table. Everything here reads only its arguments, so Gate 1 and `apply()` reach the same
//! verdict from the same bytes.
//!
//! The registry state that these events maintain is in `event_sorcerer_sdk::storage::registry`,
//! and the projection tables are in `event_sorcerer_sdk::storage::projection`. The registry is the projection type
//! [`REGISTRY_TYPE`], which only a group's first application entry, normally its bootstrap
//! bundle, can declare (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`).

use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};

use crate as bundle;
use crate::duration::{self, check_ttl_or_never};
use crate::validate::Rejection;
use crate::Bundle;

pub use crate::kinds::{
    PROJECTION_ENTRY_DELETED, PROJECTION_ENTRY_UPSERTED, TOPIC_CHANGED, TOPIC_CREATED,
};

/// The headers that a stored projection row leaves out, because every read of the row writes
/// them again from the row itself (`api`'s `topics::projection_entry_headers`).
pub const REBUILT_HEADERS: [&str; 4] = [
    bundle::ES_ID,
    bundle::ES_TOPIC,
    bundle::ES_EVENT_KIND,
    bundle::ES_SOURCE_INDEX,
];

/// Is `kind` a projection write?
pub fn is_projection_entry(kind: &str) -> bool {
    kind == PROJECTION_ENTRY_UPSERTED || kind == PROJECTION_ENTRY_DELETED
}

/// A part's [`bundle::ES_SOURCE_INDEX`]; the error is a rejection reason. The largest accepted
/// value is `i64::MAX`, the largest that a projection table stores.
pub fn source_index(headers: &bundle::Headers) -> Result<u64, String> {
    let Some(value) = headers.get(bundle::ES_SOURCE_INDEX) else {
        return Err(format!(
            "a {PROJECTION_ENTRY_UPSERTED} or {PROJECTION_ENTRY_DELETED} part needs {}",
            bundle::ES_SOURCE_INDEX
        ));
    };
    match value.trim().parse::<i64>() {
        Ok(index) if index >= 0 => Ok(index as u64),
        _ => Err(format!(
            "{} must be a non-negative integer of at most {}, got {value:?}",
            bundle::ES_SOURCE_INDEX,
            i64::MAX
        )),
    }
}

/// A `projection-entry.deleted` part's [`bundle::ES_DELETED_BY`], as a hyphenated lowercase
/// UUID; the error is a rejection reason.
pub fn deleted_by(headers: &bundle::Headers) -> Result<String, String> {
    let Some(value) = headers.get(bundle::ES_DELETED_BY) else {
        return Err(format!(
            "a {PROJECTION_ENTRY_DELETED} part needs {}",
            bundle::ES_DELETED_BY
        ));
    };
    uuid::Uuid::parse_str(value.trim())
        .map(|id| id.to_string())
        .map_err(|_| format!("{} must be a UUID, got {value:?}", bundle::ES_DELETED_BY))
}

/// The separator between a topic's namespace and its name: `{namespace}.{name}`
/// (`docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`). A name without one is in the
/// user's default namespace.
pub const NAMESPACE_SEPARATOR: char = '.';

/// The core's namespace. Only the core's own topics may be in it ([`is_core_topic`]).
pub const CORE_NAMESPACE: &str = "es";

/// The topic registry's projection type, in the core's namespace. Only
/// [`ProjectionType::registry`] and [`ProjectionType::new_or_reserved`] name it.
pub const REGISTRY_TYPE: &str = "es.topics";

/// The topic registry's table, `projection_table(REGISTRY_TYPE)`. Unquoted, as `sqlite_master`
/// names it; [`ProjectionTable`]'s `Display` gives the quoted identifier for SQL.
pub const REGISTRY_TABLE: &str = "es.topics_projections";

/// The reserved projection type that holds each consumer's position, one row per consumer UUID
/// (`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`). Like the acks topic
/// [`crate::kinds::ACKS_TOPIC`], it exists in every group without being declared. Only `apply()`
/// writes it, from acks: Gate 1 refuses every part on it, and every `topic.created` or
/// `topic.changed` that names it. A row's body is a [`ConsumerPosition`].
pub const CONSUMERS_TYPE: &str = "es.consumers";

/// [`CONSUMERS_TYPE`]'s table, `projection_table(CONSUMERS_TYPE)`. Unquoted, as `sqlite_master`
/// names it; [`ProjectionTable`]'s `Display` gives the quoted identifier for SQL.
pub const CONSUMERS_TABLE: &str = "es.consumers_projections";

/// The body of a [`CONSUMERS_TYPE`] row: the group-log position of the highest event that the
/// consumer acked, which a subscription would take as `since` and `since-part`. Positions order
/// by `index`, then `part`, as the log does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ConsumerPosition {
    pub index: u64,
    pub part: u32,
}

/// From a position written as `(index, part)`.
impl From<(u64, u32)> for ConsumerPosition {
    fn from((index, part): (u64, u32)) -> Self {
        Self { index, part }
    }
}

/// To a position written as `(index, part)`.
impl From<ConsumerPosition> for (u64, u32) {
    fn from(position: ConsumerPosition) -> Self {
        (position.index, position.part)
    }
}

/// The suffix that [`projection_table`] appends to a projection type's name.
pub const PROJECTION_TABLE_SUFFIX: &str = "_projections";

/// The longest projection-type name, namespace and separator included: 63 characters.
pub const MAX_PROJECTION_TYPE_LEN: usize = 63;

/// The name of the table that holds `projection_type`'s rows: `{projection_type}_projections`,
/// unquoted, as `sqlite_master` names it. A namespaced type's table has a dot in its name
/// (`metrics.health_projections`), so SQL must name it through [`ProjectionType::table`], which
/// quotes it.
///
/// This does not check the name. Use [`ProjectionType`] for a name that has been checked.
pub fn projection_table(projection_type: &str) -> String {
    format!("{projection_type}{PROJECTION_TABLE_SUFFIX}")
}

/// Does `segment` match `^[a-z][a-z0-9_]*$`?
fn is_name_segment(segment: &str) -> bool {
    let mut chars = segment.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Is `segment` `prefix` itself, or `prefix` followed by `_`?
fn is_reserved(segment: &str, prefix: &str) -> bool {
    segment
        .strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('_'))
}

/// Checks a projection-type name: `name` or `namespace.name`, where each segment matches
/// `^[a-z][a-z0-9_]*$` and the whole name is at most [`MAX_PROJECTION_TYPE_LEN`] characters.
///
/// The namespace of a dotted name, or an undotted name itself, must not be `es` or start with
/// `es_`, which are the core's, and must not be `sqlite` or start with `sqlite_`, a prefix the
/// storage engine reserves for its tables. Since the table name starts with that segment, no
/// user type can name a table under `es_`, `es.` or `sqlite_`. The name after a namespace is not
/// checked for these prefixes: `metrics.es_x` names the table `metrics.es_x_projections`.
/// [`REGISTRY_TYPE`] and [`CONSUMERS_TYPE`] are refused here too; only
/// [`ProjectionType::registry`], [`ProjectionType::consumers`] and
/// [`ProjectionType::new_or_reserved`] name them.
pub fn check_projection_type_name(name: &str) -> Result<(), String> {
    let (namespace, local) = match name.split_once(NAMESPACE_SEPARATOR) {
        Some((namespace, local)) => (Some(namespace), local),
        None => (None, name),
    };
    let well_formed = namespace.is_none_or(is_name_segment)
        && is_name_segment(local)
        && name.len() <= MAX_PROJECTION_TYPE_LEN;
    if !well_formed {
        return Err(format!(
            "projection type {name:?} must be name or namespace.name, each segment matching \
             ^[a-z][a-z0-9_]*$, at most {MAX_PROJECTION_TYPE_LEN} characters in all"
        ));
    }
    let owner = namespace.unwrap_or(local);
    if is_reserved(owner, CORE_NAMESPACE) {
        return Err(format!(
            "projection type {name:?} is under es or es_, which are reserved for the core"
        ));
    }
    // The storage engine refuses to create a table under `sqlite_`, and a failure there would
    // stop `apply()` rather than reject the part.
    if is_reserved(owner, "sqlite") {
        return Err(format!(
            "projection type {name:?} would name a table under SQLite's reserved sqlite_ prefix"
        ));
    }
    Ok(())
}

/// Is `name` one of the core's own topics in the [`CORE_NAMESPACE`]: the registry, the evict
/// topic ([`crate::kinds::EVICT_TOPIC`]), the acks topic ([`crate::kinds::ACKS_TOPIC`]) or the
/// consumer positions ([`CONSUMERS_TYPE`])? Every core topic under `es.` belongs here. One that
/// is never declared also belongs in `undeclared_core_topic` in
/// `event_sorcerer_sdk::storage::demux`, which lists the topics that never get a registry row.
pub fn is_core_topic(name: &str) -> bool {
    name == REGISTRY_TYPE
        || name == CONSUMERS_TYPE
        || name == crate::kinds::EVICT_TOPIC
        || name == crate::kinds::ACKS_TOPIC
}

/// Does `name` start with `es.`, the [`CORE_NAMESPACE`] and the separator? This holds for
/// topics and for table names alike: the registry's table `es.topics_projections` is in it.
pub fn is_in_core_namespace(name: &str) -> bool {
    name.split_once(NAMESPACE_SEPARATOR)
        .is_some_and(|(namespace, _)| namespace == CORE_NAMESPACE)
}

/// Checks a plain topic's name, as a `topic.created` or `topic.changed` body or a stored event's
/// `es-topic` gives it: any non-empty string, except a name in the [`CORE_NAMESPACE`] that is
/// not one of the core's own topics ([`is_core_topic`]).
pub fn check_topic_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("a topic name must not be empty".to_string());
    }
    if is_in_core_namespace(name) && !is_core_topic(name) {
        return Err(format!(
            "topic {name:?} is in the {CORE_NAMESPACE} namespace, which is reserved for the core's \
             own topics"
        ));
    }
    Ok(())
}

/// The table of a [`ProjectionType`]. Its `Display` is the table's quoted SQL identifier, such as
/// `"metrics.health_projections"`, so that `format!` interpolates it safely; [`Self::name`] is
/// the name as `sqlite_master` holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionTable(String);

impl ProjectionTable {
    /// The table's name, unquoted.
    pub fn name(&self) -> &str {
        &self.0
    }

    /// The name, unquoted, of the table's index on `(delete_after, id)`.
    pub fn delete_after_index_name(&self) -> String {
        format!("{}_delete_after_id", self.0)
    }

    /// The quoted SQL identifier of the table's index on `(delete_after, id)`.
    pub fn delete_after_index(&self) -> String {
        quote_identifier(&self.delete_after_index_name())
    }
}

impl std::fmt::Display for ProjectionTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&quote_identifier(&self.0))
    }
}

/// `name` as a quoted SQL identifier: wrapped in double quotes, with each `"` in it doubled, so
/// that it names exactly the identifier `name` whatever characters it holds.
pub fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A projection-type name that has passed [`check_projection_type_name`], or one of the reserved
/// names [`REGISTRY_TYPE`] and [`CONSUMERS_TYPE`]. SQL names its table through [`Self::table`],
/// which quotes it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProjectionType(String);

impl ProjectionType {
    /// A user projection type. Refuses any name that [`check_projection_type_name`] refuses,
    /// [`REGISTRY_TYPE`] included.
    pub fn new(name: impl Into<String>) -> Result<Self, String> {
        let name = name.into();
        check_projection_type_name(&name)?;
        Ok(Self(name))
    }

    /// The topic registry, [`REGISTRY_TYPE`].
    pub fn registry() -> Self {
        Self(REGISTRY_TYPE.to_string())
    }

    /// `es.consumers` ([`CONSUMERS_TYPE`]), which holds each consumer's position.
    pub fn consumers() -> Self {
        Self(CONSUMERS_TYPE.to_string())
    }

    /// [`Self::new`], except that [`REGISTRY_TYPE`] is accepted as the registry, and
    /// [`CONSUMERS_TYPE`] as `es.consumers`.
    pub fn new_or_reserved(name: impl Into<String>) -> Result<Self, String> {
        let name = name.into();
        if name == REGISTRY_TYPE {
            return Ok(Self::registry());
        }
        if name == CONSUMERS_TYPE {
            return Ok(Self::consumers());
        }
        Self::new(name)
    }

    pub fn is_registry(&self) -> bool {
        self.0 == REGISTRY_TYPE
    }

    pub fn is_consumers(&self) -> bool {
        self.0 == CONSUMERS_TYPE
    }

    /// Whether only `apply()` writes this type: [`REGISTRY_TYPE`] or [`CONSUMERS_TYPE`]. Neither
    /// takes guarded writes, and neither one's rows expire.
    pub fn is_reserved(&self) -> bool {
        self.is_registry() || self.is_consumers()
    }

    pub fn name(&self) -> &str {
        &self.0
    }

    /// The table that holds this type's rows; see [`projection_table`]. Interpolate it into SQL
    /// with `format!`; its `Display` is the quoted identifier.
    pub fn table(&self) -> ProjectionTable {
        ProjectionTable(projection_table(&self.0))
    }
}

impl std::fmt::Display for ProjectionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether writes to a projection type go through the RAFT log (`required`, the default), skip it
/// (`bypass`: each write is a **Bypassed write**; ADR 0010 decision 1 and
/// `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`), or let each write choose
/// with [`bundle::ES_CONSENSUS`] (`optional`;
/// `docs/adr/0024-optional-consensus-lets-each-write-choose.md`). Set by `topic.created` and
/// never changed afterwards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Consensus {
    #[default]
    Required,
    Bypass,
    Optional,
}

impl Consensus {
    pub fn is_required(&self) -> bool {
        *self == Consensus::Required
    }

    /// The setting as `topic.created` spells it.
    pub fn as_str(&self) -> &'static str {
        match self {
            Consensus::Required => "required",
            Consensus::Bypass => "bypass",
            Consensus::Optional => "optional",
        }
    }
}

/// The path that a projection write asks for with [`bundle::ES_CONSENSUS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsensusRequest {
    /// [`bundle::ES_CONSENSUS_BYPASS`]: skip the RAFT log.
    Bypass,
    /// [`bundle::ES_CONSENSUS_REQUIRED`]: go through the RAFT log, as with no header.
    Required,
}

/// The path that a projection write asks for with [`bundle::ES_CONSENSUS`], `None` when it does
/// not carry the header. The error, for any other value, is a rejection reason. Whether the
/// write's type lets it ask is checked on the publish path, which has the registry.
pub fn consensus_request(headers: &bundle::Headers) -> Result<Option<ConsensusRequest>, String> {
    match headers.get(bundle::ES_CONSENSUS) {
        None => Ok(None),
        Some(bundle::ES_CONSENSUS_BYPASS) => Ok(Some(ConsensusRequest::Bypass)),
        Some(bundle::ES_CONSENSUS_REQUIRED) => Ok(Some(ConsensusRequest::Required)),
        Some(value) => Err(format!(
            "{} on a projection write must be {:?} or {:?}, got {value:?}",
            bundle::ES_CONSENSUS,
            bundle::ES_CONSENSUS_BYPASS,
            bundle::ES_CONSENSUS_REQUIRED
        )),
    }
}

/// A `topic.created` event's body. `ttl` and `tombstone_ttl` are required on every
/// topic, as ISO 8601 durations or an explicit `null` for never. On [`REGISTRY_TYPE`] they are required by this shape but have no effect: registry rows
/// never expire.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TopicCreatedBody {
    pub name: String,
    #[serde(default)]
    pub as_projection: bool,
    /// How long the topic keeps an event or a projection row from its ingestion, before a TTL
    /// chunk turns it into a tombstone, or deletes it when `tombstone_ttl` is zero. `None`
    /// (JSON `null`) means never: the topic itself does not expire it. An event's own `es-ttl`
    /// and the group's governing TTL can still expire it sooner.
    #[serde(with = "duration::nullable")]
    pub ttl: Option<Duration>,
    /// How long a tombstone of the topic is kept: from the delete's ingestion for a projection
    /// delete, and from the TTL chunk's cutoff when expiry made the tombstone. Zero means that a
    /// TTL chunk, or a projection delete, removes the event or row outright and leaves no
    /// tombstone. `None` (JSON `null`) means that a tombstone is never purged.
    #[serde(with = "duration::nullable")]
    pub tombstone_ttl: Option<Duration>,
    /// Absent means [`Consensus::Required`].
    #[serde(default, skip_serializing_if = "Consensus::is_required")]
    pub consensus: Consensus,
}

impl TopicCreatedBody {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a topic body is always serializable")
    }

    /// Parses and checks a body; the error is a rejection reason. Refuses:
    ///
    /// - a body that is not `{ name, asProjection?, ttl, tombstoneTtl, consensus? }`, or has
    ///   other fields, or lacks `ttl` or `tombstoneTtl` (which may each be `null`, but not
    ///   missing);
    /// - a name that [`check_topic_name`] refuses;
    /// - a `ttl` or `tombstoneTtl` that is not an ISO 8601 duration of at most
    ///   [`duration::MAX_TTL`];
    /// - a `consensus` other than `"required"` without `asProjection: true`;
    /// - a `consensus` other than `"required"` on [`REGISTRY_TYPE`];
    /// - with `asProjection: true`, a name that [`ProjectionType::new_or_reserved`] refuses;
    /// - [`REGISTRY_TYPE`] without `asProjection: true`.
    ///
    /// Whether [`REGISTRY_TYPE`] may be declared here depends on the rest of the bundle, so it
    /// is not checked here. [`CONSUMERS_TYPE`] passes too: Gate 1 refuses a declaration of it,
    /// and `apply()` refuses one that reaches the log.
    pub fn decode(body: &[u8]) -> Result<TopicCreated, String> {
        let body: Self = serde_json::from_slice(body)
            .map_err(|e| format!("malformed {TOPIC_CREATED} body: {e}"))?;
        check_topic_name(&body.name)?;
        check_ttl_or_never("ttl", body.ttl)?;
        check_ttl_or_never("tombstoneTtl", body.tombstone_ttl)?;
        if !body.consensus.is_required() {
            if !body.as_projection {
                return Err(format!(
                    "consensus {:?} needs a projection type, and topic {:?} is not one",
                    body.consensus.as_str(),
                    body.name
                ));
            }
            if body.name == REGISTRY_TYPE {
                return Err(format!(
                    "{REGISTRY_TYPE} is written only through the log, so its consensus must be \
                     \"required\""
                ));
            }
        }
        let projection_type = if body.as_projection {
            Some(ProjectionType::new_or_reserved(body.name.as_str())?)
        } else if body.name == REGISTRY_TYPE {
            return Err(format!(
                "{REGISTRY_TYPE} is reserved for the topic registry, which is a projection type"
            ));
        } else {
            None
        };
        Ok(TopicCreated {
            name: body.name,
            projection_type,
            ttl: body.ttl,
            tombstone_ttl: body.tombstone_ttl,
            consensus: body.consensus,
        })
    }
}

/// A `topic.created` body that [`TopicCreatedBody::decode`] has checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicCreated {
    pub name: String,
    /// The topic's projection type, when the body has `asProjection: true`.
    pub projection_type: Option<ProjectionType>,
    pub ttl: Option<Duration>,
    pub tombstone_ttl: Option<Duration>,
    pub consensus: Consensus,
}

/// A `topic.changed` event's body. `ttl` is required, and `null` means never. `tombstone_ttl` is
/// optional: `None` (absent) leaves the topic's tombstone TTL unchanged, `Some(None)` (`null`)
/// sets it to never, and `Some(Some(_))` sets it.
///
/// There is no `asProjection` or `consensus` field: neither can change after `topic.created`, and
/// a body that carries one is refused rather than ignored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TopicChangedBody {
    pub name: String,
    #[serde(with = "duration::nullable")]
    pub ttl: Option<Duration>,
    #[serde(
        default,
        with = "duration::nullable_optional",
        skip_serializing_if = "Option::is_none"
    )]
    pub tombstone_ttl: Option<Option<Duration>>,
    /// Absent means the change applies only to rows written after it. `null` is refused.
    #[serde(
        default,
        deserialize_with = "present_not_null",
        skip_serializing_if = "Option::is_none"
    )]
    pub recalculate_existing: Option<RecalculateExisting>,
}

/// How a `topic.changed` recalculates the `delete_after` of the rows already stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecalcMode {
    /// Recompute each row from the new TTLs and the row's own base time.
    Relative,
    /// Set fixed epoch-millisecond timestamps. An event's is capped by the governing TTL.
    Absolute,
}

impl RecalcMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Relative => "relative",
            Self::Absolute => "absolute",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "relative" => Some(Self::Relative),
            "absolute" => Some(Self::Absolute),
            _ => None,
        }
    }
}

/// A `topic.changed` body's `recalculateExisting`: `{ "mode": "relative" }`, or
/// `{ "mode": "absolute", "deleteAfter"?, "tombstonePurgeAfter"? }`.
///
/// In relative mode, each row is recomputed from its own base time as if it were written under
/// the new TTLs: an event gets `ingested_at + min(es-ttl, ttl, governing TTL)`, a live
/// projection row `upserted_at + ttl`, and a projection tombstone `upserted_at` plus the
/// resulting tombstone TTL. In absolute mode, an event gets
/// `min(deleteAfter, ingested_at + governing TTL)`, a live projection row `deleteAfter`, and a
/// projection tombstone `tombstonePurgeAfter`, which only a projection type takes. Both are epoch
/// milliseconds, and an absent one leaves that class of rows alone. Neither mode changes an event
/// tombstone: it keeps the purge time that its TTL chunk gave it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecalculateExisting {
    pub mode: RecalcMode,
    #[serde(
        default,
        deserialize_with = "present_not_null",
        skip_serializing_if = "Option::is_none"
    )]
    pub delete_after: Option<i64>,
    #[serde(
        default,
        deserialize_with = "present_not_null",
        skip_serializing_if = "Option::is_none"
    )]
    pub tombstone_purge_after: Option<i64>,
}

impl RecalculateExisting {
    /// Relative mode refuses both timestamps. Absolute mode needs at least one, and each must be
    /// non-negative. [`TopicChangedBody::decode`] refuses a body that fails this, and
    /// [`TopicChangedBody::encode`] asserts it in debug builds, since the fields are public and a
    /// struct literal can build any shape.
    pub fn check(&self) -> Result<(), String> {
        match self.mode {
            RecalcMode::Relative => {
                if self.delete_after.is_some() || self.tombstone_purge_after.is_some() {
                    return Err(
                        "recalculateExisting in relative mode takes neither deleteAfter \
                                nor tombstonePurgeAfter"
                            .to_string(),
                    );
                }
            }
            RecalcMode::Absolute => {
                if self.delete_after.is_none() && self.tombstone_purge_after.is_none() {
                    return Err("recalculateExisting in absolute mode needs deleteAfter, \
                                tombstonePurgeAfter, or both"
                        .to_string());
                }
                for (field, value) in [
                    ("deleteAfter", self.delete_after),
                    ("tombstonePurgeAfter", self.tombstone_purge_after),
                ] {
                    if value.is_some_and(|value| value < 0) {
                        return Err(format!(
                            "{field} must be a non-negative epoch-millisecond timestamp"
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// An optional field that refuses `null`: with `default`, an absent field is `None`, and a present
/// one must hold a value.
fn present_not_null<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl TopicChangedBody {
    /// Encodes the body. Debug builds assert that its `recalculateExisting` passes
    /// [`RecalculateExisting::check`], since every member would reject one that does not.
    pub fn encode(&self) -> Vec<u8> {
        if let Some(recalc) = &self.recalculate_existing {
            debug_assert_eq!(recalc.check(), Ok(()), "an invalid recalculateExisting");
        }
        serde_json::to_vec(self).expect("a topic body is always serializable")
    }

    /// Parses and checks a body; the error is a rejection reason. Refuses a body that is not
    /// `{ name, ttl, tombstoneTtl?, recalculateExisting? }`, a name that
    /// [`check_topic_name`] refuses, a `ttl` or `tombstoneTtl` that is not an ISO 8601 duration of
    /// at most [`duration::MAX_TTL`] or `null`, a missing `ttl`, and a
    /// `recalculateExisting` that [`RecalculateExisting::check`] refuses. Whether the topic is a
    /// projection type, which `tombstonePurgeAfter` needs, is the registry's to say, so `apply()`
    /// checks it ([`Self::needs_projection_type`]).
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        let body: Self = serde_json::from_slice(body)
            .map_err(|e| format!("malformed {TOPIC_CHANGED} body: {e}"))?;
        check_topic_name(&body.name)?;
        check_ttl_or_never("ttl", body.ttl)?;
        if let Some(tombstone_ttl) = body.tombstone_ttl {
            check_ttl_or_never("tombstoneTtl", tombstone_ttl)?;
        }
        if let Some(recalc) = &body.recalculate_existing {
            recalc.check()?;
        }
        Ok(body)
    }

    /// The first field of the body that only a projection type takes, if any. A
    /// `tombstoneTtl` is not one: every topic has a tombstone TTL.
    pub fn needs_projection_type(&self) -> Option<&'static str> {
        self.recalculate_existing
            .as_ref()
            .and_then(|recalc| recalc.tombstone_purge_after)
            .map(|_| "tombstonePurgeAfter")
    }
}

/// The reason for refusing `field`, which only a projection type takes, on topic `name`, which is
/// not one.
pub fn field_needs_projection_type(field: &str, name: &str) -> String {
    format!("{field} needs a projection type, and topic {name:?} is not one")
}

/// Gate 1's checks on the topic control events in `bundle`: each `topic.created` and
/// `topic.changed` body must decode, and must not name [`CONSUMERS_TYPE`], which only `apply()`
/// writes. Every other part's `es-topic` must pass [`check_topic_name`], so that the leader
/// refuses an event under `es.` before it takes a log entry; `apply()` checks it again for
/// entries that never passed Gate 1.
///
/// Whether a `topic.created` of [`REGISTRY_TYPE`] may be declared is not checked here. It
/// depends on whether the entry will be the group's first application entry, which only
/// `apply()` knows: the leader cannot tell which entries are ahead of this one in the log.
pub fn gate_one_checks(bundle: &Bundle) -> Vec<Rejection> {
    let mut out = Vec::new();
    for (index, part) in bundle.parts.iter().enumerate() {
        let kind = part.headers.get(bundle::ES_EVENT_KIND);
        let decoded = match kind {
            Some(TOPIC_CREATED) => TopicCreatedBody::decode(&part.body).map(|body| Some(body.name)),
            Some(TOPIC_CHANGED) => TopicChangedBody::decode(&part.body).map(|body| Some(body.name)),
            // A missing or empty `es-topic` is refused by Gate 1's structural checks.
            _ => part
                .headers
                .get(bundle::ES_TOPIC)
                .filter(|topic| !topic.is_empty())
                .map_or(Ok(()), check_topic_name)
                .map(|()| None),
        };
        match decoded {
            Err(e) => out.push(Rejection::part(index, e)),
            Ok(Some(name)) if name == CONSUMERS_TYPE => out.push(Rejection::part(
                index,
                format!(
                    "{} cannot name {CONSUMERS_TYPE}, which exists without being declared and is \
                     written only by apply()",
                    kind.unwrap_or_default()
                ),
            )),
            Ok(_) => {}
        }
    }
    out
}

/// The reason for refusing a declaration of the registry after the group's first application
/// entry.
pub fn registry_after_first_entry() -> String {
    format!(
        "{REGISTRY_TYPE} may be declared only in the group's first entry, which is normally its \
         bootstrap bundle"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Headers, Part};

    /// Refusal messages name a setting with [`Consensus::as_str`], so it must match the spelling
    /// that `topic.created` accepts.
    #[test]
    fn consensus_as_str_matches_its_serde_spelling() {
        for consensus in [Consensus::Required, Consensus::Bypass, Consensus::Optional] {
            assert_eq!(
                serde_json::to_value(consensus).expect("serialize"),
                serde_json::json!(consensus.as_str())
            );
        }
    }

    #[test]
    fn projection_type_names_follow_the_pattern_and_avoid_the_reserved_prefix() {
        for good in [
            "a",
            "orders",
            "order_lines2",
            &"a".repeat(63),
            "e",
            "esx",
            "e_s",
            "metrics.health",
            "a.b",
            "metrics.es_x",
            "metrics.sqlite_x",
            "esx.topics",
            &format!("{}.{}", "a".repeat(31), "b".repeat(31)),
        ] {
            assert_eq!(check_projection_type_name(good), Ok(()), "{good:?}");
        }
        for bad in [
            "",
            "Orders",
            "1orders",
            "_orders",
            "order-lines",
            "order lines",
            "ordérs",
            &"a".repeat(64),
            "es",
            "sqlite",
            "sqlite_x",
            "es_",
            "es_foo",
            REGISTRY_TYPE,
            "es_topics",
            "a.b.c",
            "a..b",
            ".a",
            "a.",
            ".",
            "A.b",
            "a.B",
            "1a.b",
            "a.1b",
            "es.foo",
            "es_x.foo",
            "sqlite.x",
            "sqlite_x.y",
            &format!("{}.{}", "a".repeat(32), "b".repeat(31)),
        ] {
            assert!(check_projection_type_name(bad).is_err(), "{bad:?}");
        }
        assert!(ProjectionType::new(REGISTRY_TYPE).is_err());
        assert!(ProjectionType::new_or_reserved(REGISTRY_TYPE)
            .expect("the registry")
            .is_registry());
        assert!(ProjectionType::new_or_reserved("es_other").is_err());
        assert!(ProjectionType::new_or_reserved("es.other").is_err());
    }

    #[test]
    fn the_mapping_appends_the_suffix() {
        assert_eq!(projection_table("orders"), "orders_projections");
        assert_eq!(ProjectionType::registry().table().name(), REGISTRY_TABLE);
        let health = ProjectionType::new("metrics.health").expect("valid");
        assert_eq!(health.table().name(), "metrics.health_projections");
        assert_eq!(
            health.table().to_string(),
            r#""metrics.health_projections""#
        );
        assert_eq!(
            health.table().delete_after_index(),
            r#""metrics.health_projections_delete_after_id""#
        );
    }

    #[test]
    fn quoting_doubles_embedded_quotes() {
        assert_eq!(quote_identifier("a.b"), r#""a.b""#);
        assert_eq!(quote_identifier(r#"a"b"#), r#""a""b""#);
    }

    #[test]
    fn the_consumer_positions_are_a_reserved_core_type() {
        assert!(check_projection_type_name(CONSUMERS_TYPE).is_err());
        assert!(ProjectionType::new(CONSUMERS_TYPE).is_err());
        let consumers = ProjectionType::new_or_reserved(CONSUMERS_TYPE).expect("es.consumers");
        assert_eq!(consumers, ProjectionType::consumers());
        assert!(consumers.is_consumers());
        assert!(!consumers.is_registry());
        assert_eq!(consumers.name(), CONSUMERS_TYPE);
        assert_eq!(consumers.table().name(), CONSUMERS_TABLE);
        assert_eq!(CONSUMERS_TABLE, projection_table(CONSUMERS_TYPE));
        assert!(is_core_topic(CONSUMERS_TYPE));
    }

    #[test]
    fn gate_one_refuses_topic_events_that_name_the_consumer_positions() {
        let bundle = Bundle::new(
            Headers::new(),
            vec![
                part(
                    TOPIC_CREATED,
                    br#"{"name":"es.consumers","ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
                ),
                part(
                    TOPIC_CREATED,
                    br#"{"name":"es.consumers","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
                ),
                part(TOPIC_CHANGED, br#"{"name":"es.consumers","ttl":"PT0.001S"}"#),
                part(
                    TOPIC_CREATED,
                    br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
                ),
            ],
        );
        let rejections = gate_one_checks(&bundle);
        let scopes: Vec<_> = rejections.iter().map(|r| r.scope).collect();
        assert_eq!(
            scopes,
            vec![
                crate::validate::VerdictScope::Part(0),
                crate::validate::VerdictScope::Part(1),
                crate::validate::VerdictScope::Part(2),
            ]
        );
        assert!(
            rejections.iter().all(|r| r.reason.contains(CONSUMERS_TYPE)),
            "{rejections:?}"
        );
    }

    #[test]
    fn topic_created_bodies_are_checked() {
        assert_eq!(
            TopicCreatedBody::decode(
                br#"{"name":"any string at all","ttl":"PT0S","tombstoneTtl":"PT0S"}"#
            ),
            Ok(TopicCreated {
                name: "any string at all".to_string(),
                projection_type: None,
                ttl: Some(Duration::ZERO),
                tombstone_ttl: Some(Duration::ZERO),
                consensus: Consensus::Required,
            })
        );
        assert_eq!(
            TopicCreatedBody::decode(
                br#"{"name":"orders","asProjection":true,"ttl":"PT0.005S","tombstoneTtl":"PT0.007S"}"#
            ),
            Ok(TopicCreated {
                name: "orders".to_string(),
                projection_type: Some(ProjectionType::new("orders").expect("valid")),
                ttl: Some(Duration::from_millis(5)),
                tombstone_ttl: Some(Duration::from_millis(7)),
                consensus: Consensus::Required,
            })
        );
        // An explicit `null` is never.
        assert_eq!(
            TopicCreatedBody::decode(br#"{"name":"orders","ttl":null,"tombstoneTtl":null}"#)
                .map(|created| (created.ttl, created.tombstone_ttl)),
            Ok((None, None))
        );
        assert_eq!(
            TopicCreatedBody::decode(br#"{"name":"orders","ttl":"P7D","tombstoneTtl":"PT1H30M"}"#)
                .map(|created| (created.ttl, created.tombstone_ttl)),
            Ok((
                Some(Duration::from_secs(7 * 86_400)),
                Some(Duration::from_secs(5_400))
            ))
        );
        for good in [
            &br#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#[..],
            br#"{"name":"metrics.health","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
            br#"{"name":"es_x","ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
            br#"{"name":"es","ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
            br#"{"name":"es.evict","ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
            br#"{"name":"es.acks","ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
        ] {
            assert!(
                TopicCreatedBody::decode(good).is_ok(),
                "{}",
                String::from_utf8_lossy(good)
            );
        }
        for (body, consensus) in [
            (
                &br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"bypass"}"#[..],
                Consensus::Bypass,
            ),
            (
                br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"required"}"#,
                Consensus::Required,
            ),
            (
                br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"optional"}"#,
                Consensus::Optional,
            ),
        ] {
            assert_eq!(
                TopicCreatedBody::decode(body).map(|created| created.consensus),
                Ok(consensus),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
        for bad in [
            &br#"{"name":"","ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#[..],
            br#"{"name":"Orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"es_x","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"es.topics","ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"es.anything","ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"es.anything","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"orders"}"#,
            br#"{"name":"orders","ttl":"PT0.001S"}"#,
            br#"{"name":"orders","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S"}"#,
            br#"{"name":"orders","ttl":"PT-0.001S","tombstoneTtl":"PT0.001S"}"#,
            br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT-0.001S"}"#,
            br#"{"name":"orders","ttl":1000,"tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":1000}"#,
            br#"{"name":"orders","ttl":"1000","tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"P1M"}"#,
            br#"{"name":"orders","ttl":"P1Y","tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttl":"PT0.0005S","tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"null"}"#,
            br#"{"name":"orders","ttl":"P365001D","tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttlMillis":1,"tombstoneTtlMillis":1}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"PT1S","ttlMillis":1}"#,
            br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.001S","fields":{}}"#,
            br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"bypass"}"#,
            br#"{"name":"orders","asProjection":false,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"bypass"}"#,
            br#"{"name":"es.topics","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"bypass"}"#,
            br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"maybe"}"#,
            br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"optional"}"#,
            br#"{"name":"es.topics","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S","consensus":"optional"}"#,
            b"not json",
        ] {
            assert!(
                TopicCreatedBody::decode(bad).is_err(),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    /// A tombstone TTL is allowed on a topic that is not a projection type: its events become
    /// tombstones too.
    #[test]
    fn a_tombstone_ttl_is_allowed_on_any_topic() {
        assert_eq!(
            TopicCreatedBody::decode(
                br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.005S"}"#
            )
            .map(|created| created.tombstone_ttl),
            Ok(Some(Duration::from_millis(5)))
        );
    }

    #[test]
    fn topic_changed_needs_a_ttl_and_takes_null_as_never() {
        assert_eq!(
            TopicChangedBody::decode(br#"{"name":"orders","ttl":"PT0S"}"#),
            Ok(TopicChangedBody {
                name: "orders".to_string(),
                ttl: Some(Duration::ZERO),
                tombstone_ttl: None,
                recalculate_existing: None,
            })
        );
        assert_eq!(
            TopicChangedBody::decode(
                br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT0.009S"}"#
            )
            .map(|b| (b.ttl, b.tombstone_ttl)),
            Ok((
                Some(Duration::from_millis(1)),
                Some(Some(Duration::from_millis(9)))
            ))
        );
        assert_eq!(
            TopicChangedBody::decode(br#"{"name":"orders","ttl":null,"tombstoneTtl":null}"#)
                .map(|b| (b.ttl, b.tombstone_ttl)),
            Ok((None, Some(None)))
        );
        // An encoded body decodes to itself.
        let changed = TopicChangedBody {
            name: "orders".to_string(),
            ttl: None,
            tombstone_ttl: Some(None),
            recalculate_existing: None,
        };
        assert_eq!(
            String::from_utf8(changed.encode()).expect("utf-8"),
            r#"{"name":"orders","ttl":null,"tombstoneTtl":null}"#
        );
        assert_eq!(TopicChangedBody::decode(&changed.encode()), Ok(changed));
        for bad in [
            &br#"{"name":"orders"}"#[..],
            br#"{"name":"orders","tombstoneTtl":"PT1S"}"#,
            br#"{"name":"orders","ttl":"P1M"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"PT0.0005S"}"#,
            br#"{"name":"orders","ttl":"P366000D"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"P366000D"}"#,
            br#"{"name":"orders","ttl":"PT1S","tombstoneTtl":"null"}"#,
            br#"{"name":"orders","ttlMillis":1}"#,
            br#"{"name":"orders","ttl":"PT0.001S","asProjection":true}"#,
            br#"{"name":"orders","ttl":"PT0.001S","consensus":"required"}"#,
            br#"{"name":"orders","ttl":"PT-0.005S"}"#,
            br#"{"name":"orders","ttl":"PT0.001S","tombstoneTtl":"PT-0.005S"}"#,
            br#"{"name":"es.anything","ttl":"PT0.001S"}"#,
        ] {
            assert!(
                TopicChangedBody::decode(bad).is_err(),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn recalculate_existing_is_checked() {
        let decode = |recalc: &str| {
            TopicChangedBody::decode(
                format!(r#"{{"name":"orders","ttl":"PT0.005S","recalculateExisting":{recalc}}}"#)
                    .as_bytes(),
            )
        };
        assert_eq!(
            decode(r#"{"mode":"relative"}"#).map(|b| b.recalculate_existing),
            Ok(Some(RecalculateExisting {
                mode: RecalcMode::Relative,
                delete_after: None,
                tombstone_purge_after: None,
            }))
        );
        assert_eq!(
            decode(r#"{"mode":"absolute","deleteAfter":1767225600000}"#)
                .map(|b| b.recalculate_existing),
            Ok(Some(RecalculateExisting {
                mode: RecalcMode::Absolute,
                delete_after: Some(1_767_225_600_000),
                tombstone_purge_after: None,
            }))
        );
        assert_eq!(
            decode(r#"{"mode":"absolute","tombstonePurgeAfter":2}"#)
                .map(|b| b.recalculate_existing.and_then(|r| r.tombstone_purge_after)),
            Ok(Some(2))
        );
        let both = decode(r#"{"mode":"absolute","deleteAfter":1,"tombstonePurgeAfter":2}"#)
            .expect("both fields");
        assert_eq!(both.needs_projection_type(), Some("tombstonePurgeAfter"));
        assert_eq!(
            decode(r#"{"mode":"absolute","deleteAfter":1}"#)
                .expect("deleteAfter only")
                .needs_projection_type(),
            None
        );
        // An encoded body decodes to itself.
        assert_eq!(TopicChangedBody::decode(&both.encode()), Ok(both));
        for bad in [
            "null",
            r#"{}"#,
            r#"{"mode":"sideways"}"#,
            r#"{"mode":"relative","deleteAfter":1}"#,
            r#"{"mode":"relative","tombstonePurgeAfter":1}"#,
            r#"{"mode":"absolute"}"#,
            r#"{"mode":"absolute","deleteAfter":null}"#,
            r#"{"mode":"absolute","deleteAfter":1,"tombstonePurgeAfter":null}"#,
            r#"{"mode":"absolute","deleteAfter":-1}"#,
            r#"{"mode":"absolute","deleteAfter":1,"extra":true}"#,
            r#""relative""#,
        ] {
            assert!(decode(bad).is_err(), "{bad}");
        }
    }

    fn part(kind: &str, body: &[u8]) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind.to_string());
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, "g");
        Part::new(headers, body.to_vec())
    }

    #[test]
    fn gate_one_checks_the_bodies_and_leaves_the_registry_to_apply() {
        // Only `apply()` knows whether this will be the group's first entry.
        let registry =
            br#"{"name":"es.topics","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#;
        let alone = Bundle::new(Headers::new(), vec![part(TOPIC_CREATED, registry)]);
        assert_eq!(gate_one_checks(&alone), vec![]);

        let bad = Bundle::new(
            Headers::new(),
            vec![
                part(
                    TOPIC_CREATED,
                    br#"{"name":"es_x","asProjection":true,"ttl":"PT0S","tombstoneTtl":"PT0S"}"#,
                ),
                part(TOPIC_CHANGED, br#"{"name":"orders"}"#),
            ],
        );
        let scopes: Vec<_> = gate_one_checks(&bad).into_iter().map(|r| r.scope).collect();
        assert_eq!(
            scopes,
            vec![
                crate::validate::VerdictScope::Part(0),
                crate::validate::VerdictScope::Part(1)
            ]
        );
    }

    #[test]
    fn gate_one_refuses_an_event_in_the_core_namespace_unless_its_topic_is_the_cores() {
        let event = |topic: &str| {
            let mut headers = Headers::new();
            headers.push(bundle::ES_EVENT_KIND, "order.placed".to_string());
            headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
            headers.push(bundle::ES_TOPIC, topic.to_string());
            Part::new(headers, b"{}".to_vec())
        };
        let bundle = Bundle::new(
            Headers::new(),
            vec![
                event("es.orders"),
                event("es.evict"),
                event("es.acks"),
                event("es_orders"),
                event("metrics.samples"),
            ],
        );
        let scopes: Vec<_> = gate_one_checks(&bundle)
            .into_iter()
            .map(|r| r.scope)
            .collect();
        assert_eq!(scopes, vec![crate::validate::VerdictScope::Part(0)]);
    }
}
