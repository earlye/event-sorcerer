//! Topic control events and projection-type names: `topic.created` and `topic.changed`, their
//! bodies, the rules for projection-type names, and the mapping from a projection type to its
//! table. Everything here reads only its arguments, so Gate 1 and `apply()` reach the same
//! verdict from the same bytes.
//!
//! The registry state that these events maintain is in `event_sorcerer_sdk::storage::registry`,
//! and the projection tables are in `event_sorcerer_sdk::storage::projection`. The registry is the projection type
//! [`REGISTRY_TYPE`], which only a group's first application entry, normally its bootstrap
//! bundle, can declare (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`).

use serde::{Deserialize, Deserializer, Serialize};

use crate as bundle;
use crate::validate::{Rejection, MAX_TTL_MILLIS};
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

/// The topic registry's projection type. Its name is reserved: it is the one projection-type
/// name under the `es_` prefix.
pub const REGISTRY_TYPE: &str = "es_topics";

/// The topic registry's table, `projection_table(REGISTRY_TYPE)`.
pub const REGISTRY_TABLE: &str = "es_topics_projections";

/// The reserved projection type that holds each consumer's position, one row per consumer UUID
/// (`docs/adr/0021-consumer-positions-are-derived-from-acks-in-apply.md`). Like the acks topic
/// [`crate::kinds::ACKS_TOPIC`], it exists in every group without being declared. Only `apply()`
/// writes it, from acks: Gate 1 refuses every part on it, and every `topic.created` or
/// `topic.changed` that names it. A row's body is a [`ConsumerPosition`].
pub const CONSUMERS_TYPE: &str = "es.consumers";

/// [`CONSUMERS_TYPE`]'s table. Not `projection_table(CONSUMERS_TYPE)`, because a plain table name
/// cannot hold the dot.
pub const CONSUMERS_TABLE: &str = "es_consumers_projections";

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

/// The longest projection-type name: 63 characters, from `^[a-z][a-z0-9_]{0,62}$`.
pub const MAX_PROJECTION_TYPE_LEN: usize = 63;

/// The table that holds `projection_type`'s rows: `{projection_type}_projections`.
///
/// This does not check the name. Use [`ProjectionType`] for a name that has been checked.
pub fn projection_table(projection_type: &str) -> String {
    format!("{projection_type}{PROJECTION_TABLE_SUFFIX}")
}

/// Checks a projection-type name: it must match `^[a-z][a-z0-9_]{0,62}$`, and must not be `es`
/// or start with `es_`, so that its table can never collide with a core table, and must not be
/// `sqlite` or start with `sqlite_`, a prefix the storage engine reserves. [`REGISTRY_TYPE`]
/// is refused here too; [`ProjectionType::registry`] is the only way to name it.
/// [`CONSUMERS_TYPE`] does not match the pattern; [`ProjectionType::consumers`] names it.
pub fn check_projection_type_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let well_formed = chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && name.len() <= MAX_PROJECTION_TYPE_LEN;
    if !well_formed {
        return Err(format!(
            "projection type {name:?} must match ^[a-z][a-z0-9_]{{0,62}}$"
        ));
    }
    if name == "es" || name.starts_with("es_") {
        return Err(format!(
            "projection type {name:?} is under the reserved es_ prefix"
        ));
    }
    // The storage engine refuses to create a table under `sqlite_`, and a failure there would
    // stop `apply()` rather than reject the part.
    if name == "sqlite" || name.starts_with("sqlite_") {
        return Err(format!(
            "projection type {name:?} would name a table under SQLite's reserved sqlite_ prefix"
        ));
    }
    Ok(())
}

/// A projection-type name that has passed [`check_projection_type_name`], or one of the reserved
/// names [`REGISTRY_TYPE`] and [`CONSUMERS_TYPE`]. Its table name is safe to interpolate into SQL.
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

    /// The table that holds this type's rows: [`CONSUMERS_TABLE`] for [`CONSUMERS_TYPE`], and
    /// otherwise [`projection_table`] of the name.
    pub fn table(&self) -> String {
        if self.is_consumers() {
            return CONSUMERS_TABLE.to_string();
        }
        projection_table(&self.0)
    }
}

impl std::fmt::Display for ProjectionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether writes to a projection type go through the RAFT log (`required`, the default) or skip
/// it (`bypass`: each write is a **Bypassed write**; ADR 0010 decision 1 and
/// `docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`). Set by `topic.created`
/// and never changed afterwards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Consensus {
    #[default]
    Required,
    Bypass,
}

impl Consensus {
    pub fn is_required(&self) -> bool {
        *self == Consensus::Required
    }
}

/// A `topic.created` event's body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TopicCreatedBody {
    pub name: String,
    #[serde(default)]
    pub as_projection: bool,
    /// The topic's TTL in milliseconds. Absent or `null` means no TTL.
    #[serde(default)]
    pub ttl_millis: Option<i64>,
    /// How long a tombstone of the projection type is kept, in milliseconds from its delete's
    /// ingestion. Absent or `null` means forever.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tombstone_ttl_millis: Option<i64>,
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
    /// - a body that is not `{ name, asProjection?, ttlMillis?, tombstoneTtlMillis?, consensus? }`,
    ///   or has other fields;
    /// - an empty name;
    /// - a `ttlMillis` or `tombstoneTtlMillis` outside `0..=MAX_TTL_MILLIS`;
    /// - a `tombstoneTtlMillis`, or `consensus: "bypass"`, without `asProjection: true`;
    /// - `consensus: "bypass"` on [`REGISTRY_TYPE`];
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
        check_ttl_millis("ttlMillis", body.ttl_millis)?;
        check_ttl_millis("tombstoneTtlMillis", body.tombstone_ttl_millis)?;
        if body.tombstone_ttl_millis.is_some() && !body.as_projection {
            return Err(not_a_projection_type(&body.name));
        }
        if body.consensus == Consensus::Bypass {
            if !body.as_projection {
                return Err(format!(
                    "consensus \"bypass\" needs a projection type, and topic {:?} is not one",
                    body.name
                ));
            }
            if body.name == REGISTRY_TYPE {
                return Err(format!(
                    "{REGISTRY_TYPE} is written only through the log and cannot bypass consensus"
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
            ttl_millis: body.ttl_millis,
            tombstone_ttl_millis: body.tombstone_ttl_millis,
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
    pub ttl_millis: Option<i64>,
    pub tombstone_ttl_millis: Option<i64>,
    pub consensus: Consensus,
}

/// A `topic.changed` event's body. `ttl_millis` is required; `None` clears the TTL.
/// `tombstone_ttl_millis` is optional: `None` keeps the tombstone TTL, and `Some(None)` clears it.
///
/// There is no `asProjection` or `consensus` field: neither can change after `topic.created`, and
/// a body that carries one is refused rather than ignored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TopicChangedBody {
    pub name: String,
    #[serde(deserialize_with = "required_nullable")]
    pub ttl_millis: Option<i64>,
    #[serde(
        default,
        deserialize_with = "present_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub tombstone_ttl_millis: Option<Option<i64>>,
}

/// Makes a field required while still accepting `null`: serde treats a missing `Option` field as
/// `None` unless a `deserialize_with` is given and no `default` is.
fn required_nullable<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    Option::<i64>::deserialize(d)
}

/// Tells a present `null` from an absent field: with `default`, an absent field is `None`, and a
/// present one, `null` included, is `Some`.
fn present_nullable<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<i64>>, D::Error> {
    Option::<i64>::deserialize(d).map(Some)
}

impl TopicChangedBody {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a topic body is always serializable")
    }

    /// Parses and checks a body; the error is a rejection reason. Refuses a body that is not
    /// `{ name, ttlMillis, tombstoneTtlMillis? }`, an empty name, and a `ttlMillis` or
    /// `tombstoneTtlMillis` outside `0..=MAX_TTL_MILLIS`. Whether the topic is a projection type,
    /// which `tombstoneTtlMillis` needs, is the registry's to say, so `apply()` checks it.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        let body: Self = serde_json::from_slice(body)
            .map_err(|e| format!("malformed {TOPIC_CHANGED} body: {e}"))?;
        check_topic_name(&body.name)?;
        check_ttl_millis("ttlMillis", body.ttl_millis)?;
        check_ttl_millis("tombstoneTtlMillis", body.tombstone_ttl_millis.flatten())?;
        Ok(body)
    }
}

/// The reason for refusing a `tombstoneTtlMillis` on a topic that is not a projection type.
pub fn not_a_projection_type(name: &str) -> String {
    format!("tombstoneTtlMillis needs a projection type, and topic {name:?} is not one")
}

/// A plain topic's name may be any non-empty string.
fn check_topic_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("a topic name must not be empty".to_string());
    }
    Ok(())
}

fn check_ttl_millis(field: &str, ttl: Option<i64>) -> Result<(), String> {
    match ttl {
        Some(ttl) if !(0..=MAX_TTL_MILLIS).contains(&ttl) => Err(format!(
            "{field} must be a non-negative integer of at most {MAX_TTL_MILLIS}, got {ttl}"
        )),
        _ => Ok(()),
    }
}

/// Gate 1's checks on the topic control events in `bundle`: each `topic.created` and
/// `topic.changed` body must decode, and must not name [`CONSUMERS_TYPE`], which only `apply()`
/// writes.
///
/// Whether a `topic.created` of [`REGISTRY_TYPE`] may be declared is not checked here. It
/// depends on whether the entry will be the group's first application entry, which only
/// `apply()` knows: the leader cannot tell which entries are ahead of this one in the log.
pub fn gate_one_checks(bundle: &Bundle) -> Vec<Rejection> {
    let mut out = Vec::new();
    for (index, part) in bundle.parts.iter().enumerate() {
        let (kind, decoded) = match part.headers.get(bundle::ES_EVENT_KIND) {
            Some(TOPIC_CREATED) => (
                TOPIC_CREATED,
                TopicCreatedBody::decode(&part.body).map(|body| body.name),
            ),
            Some(TOPIC_CHANGED) => (
                TOPIC_CHANGED,
                TopicChangedBody::decode(&part.body).map(|body| body.name),
            ),
            _ => continue,
        };
        match decoded {
            Err(e) => out.push(Rejection::part(index, e)),
            Ok(name) if name == CONSUMERS_TYPE => out.push(Rejection::part(
                index,
                format!(
                    "{kind} cannot name {CONSUMERS_TYPE}, which exists without being declared \
                     and is written only by apply()"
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
        ] {
            assert!(check_projection_type_name(bad).is_err(), "{bad:?}");
        }
        assert!(ProjectionType::new(REGISTRY_TYPE).is_err());
        assert!(ProjectionType::new_or_reserved(REGISTRY_TYPE)
            .expect("the registry")
            .is_registry());
        assert!(ProjectionType::new_or_reserved("es_other").is_err());
    }

    #[test]
    fn the_mapping_appends_the_suffix() {
        assert_eq!(projection_table("orders"), "orders_projections");
        assert_eq!(ProjectionType::registry().table(), REGISTRY_TABLE);
    }

    #[test]
    fn the_consumer_positions_are_reserved_and_have_a_plain_table_name() {
        assert!(check_projection_type_name(CONSUMERS_TYPE).is_err());
        assert!(ProjectionType::new(CONSUMERS_TYPE).is_err());
        let consumers = ProjectionType::new_or_reserved(CONSUMERS_TYPE).expect("es.consumers");
        assert_eq!(consumers, ProjectionType::consumers());
        assert!(consumers.is_consumers());
        assert!(!consumers.is_registry());
        assert_eq!(consumers.name(), CONSUMERS_TYPE);
        assert_eq!(consumers.table(), CONSUMERS_TABLE);
    }

    #[test]
    fn gate_one_refuses_topic_events_that_name_the_consumer_positions() {
        let bundle = Bundle::new(
            Headers::new(),
            vec![
                part(TOPIC_CREATED, br#"{"name":"es.consumers"}"#),
                part(
                    TOPIC_CREATED,
                    br#"{"name":"es.consumers","asProjection":true}"#,
                ),
                part(TOPIC_CHANGED, br#"{"name":"es.consumers","ttlMillis":1}"#),
                part(TOPIC_CREATED, br#"{"name":"orders"}"#),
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
            rejections[0].reason.contains(CONSUMERS_TYPE),
            "{rejections:?}"
        );
    }

    #[test]
    fn topic_created_bodies_are_checked() {
        assert_eq!(
            TopicCreatedBody::decode(br#"{"name":"any string at all"}"#),
            Ok(TopicCreated {
                name: "any string at all".to_string(),
                projection_type: None,
                ttl_millis: None,
                tombstone_ttl_millis: None,
                consensus: Consensus::Required,
            })
        );
        assert_eq!(
            TopicCreatedBody::decode(
                br#"{"name":"orders","asProjection":true,"ttlMillis":5,"tombstoneTtlMillis":7}"#
            ),
            Ok(TopicCreated {
                name: "orders".to_string(),
                projection_type: Some(ProjectionType::new("orders").expect("valid")),
                ttl_millis: Some(5),
                tombstone_ttl_millis: Some(7),
                consensus: Consensus::Required,
            })
        );
        assert!(TopicCreatedBody::decode(br#"{"name":"es_topics","asProjection":true}"#).is_ok());
        for (body, consensus) in [
            (
                &br#"{"name":"orders","asProjection":true,"consensus":"bypass"}"#[..],
                Consensus::Bypass,
            ),
            (
                br#"{"name":"orders","asProjection":true,"consensus":"required"}"#,
                Consensus::Required,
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
            &br#"{"name":""}"#[..],
            br#"{"name":"Orders","asProjection":true}"#,
            br#"{"name":"es_x","asProjection":true}"#,
            br#"{"name":"es_topics"}"#,
            br#"{"name":"orders","ttlMillis":-1}"#,
            br#"{"name":"orders","asProjection":true,"tombstoneTtlMillis":-1}"#,
            br#"{"name":"orders","tombstoneTtlMillis":5}"#,
            br#"{"name":"orders","asProjection":false,"tombstoneTtlMillis":5}"#,
            br#"{"name":"orders","fields":{}}"#,
            br#"{"name":"orders","consensus":"bypass"}"#,
            br#"{"name":"orders","asProjection":false,"consensus":"bypass"}"#,
            br#"{"name":"es_topics","asProjection":true,"consensus":"bypass"}"#,
            br#"{"name":"orders","asProjection":true,"consensus":"maybe"}"#,
            b"not json",
        ] {
            assert!(
                TopicCreatedBody::decode(bad).is_err(),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn topic_changed_needs_ttl_millis_and_refuses_as_projection() {
        assert_eq!(
            TopicChangedBody::decode(br#"{"name":"orders","ttlMillis":null}"#),
            Ok(TopicChangedBody {
                name: "orders".to_string(),
                ttl_millis: None,
                tombstone_ttl_millis: None,
            })
        );
        for (body, tombstone_ttl_millis) in [
            (
                &br#"{"name":"orders","ttlMillis":null,"tombstoneTtlMillis":null}"#[..],
                Some(None),
            ),
            (
                br#"{"name":"orders","ttlMillis":null,"tombstoneTtlMillis":9}"#,
                Some(Some(9)),
            ),
        ] {
            assert_eq!(
                TopicChangedBody::decode(body).map(|b| b.tombstone_ttl_millis),
                Ok(tombstone_ttl_millis),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
        assert_eq!(
            TopicChangedBody::decode(br#"{"name":"orders","ttlMillis":60000}"#)
                .map(|b| b.ttl_millis),
            Ok(Some(60_000))
        );
        for bad in [
            &br#"{"name":"orders"}"#[..],
            br#"{"name":"orders","ttlMillis":1,"asProjection":true}"#,
            br#"{"name":"orders","ttlMillis":1,"consensus":"required"}"#,
            br#"{"name":"orders","ttlMillis":-5}"#,
            br#"{"name":"orders","ttlMillis":null,"tombstoneTtlMillis":-5}"#,
        ] {
            assert!(
                TopicChangedBody::decode(bad).is_err(),
                "{}",
                String::from_utf8_lossy(bad)
            );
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
        let registry = br#"{"name":"es_topics","asProjection":true}"#;
        let alone = Bundle::new(Headers::new(), vec![part(TOPIC_CREATED, registry)]);
        assert_eq!(gate_one_checks(&alone), vec![]);

        let bad = Bundle::new(
            Headers::new(),
            vec![
                part(TOPIC_CREATED, br#"{"name":"es_x","asProjection":true}"#),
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
}
