//! Group configuration as replicated state: `group.configured {key, value}` events on the
//! group-topic, applied into the `es_group_config` table (see `storage::event_store`) and read
//! back from there. Gate 2 rejects a `group.configured` event on any other topic (see
//! [`check_configured`]).
//!
//! The table is a `map<string,string>`, the minimal shape of the group-configuration projection;
//! a fuller shape is not designed yet. A key's meaning belongs to whoever reads it. The SDK
//! reads [`GOVERNING_TTL_KEY`] when it stamps a bundle, `apply()` reads
//! [`UNSTORED_PART_RETENTION_KEY`] when it stores a bundle, and nothing reads [`NAME_KEY`] yet.
//!
//! One key is not set by `group.configured`: `apply()` writes [`BOOTSTRAPPED_KEY`] itself, and
//! [`check_value`] refuses it.

use serde::{Deserialize, Serialize};

use crate::bundle;
use crate::bundle::validate::MAX_TTL_MILLIS;
use crate::bundle::Part;
use crate::types::GroupId;

/// Sets one configuration key. Stored like any event, and upserts its key when it lands.
pub const GROUP_CONFIGURED: &str = "group.configured";

/// Records a group's creation. Its `es-id` is the group's own id; nothing in the SDK reads it.
pub const GROUP_CREATED: &str = "group.created";

/// The group's governing TTL ceiling, in milliseconds as a decimal string. Unset means unlimited.
pub const GOVERNING_TTL_KEY: &str = "governing-ttl-millis";

/// How long `apply()` keeps the bytes of a bundle's parts that never become events (control parts,
/// projection writes, rejected parts of a non-atomic bundle, duplicates, and every part of an
/// atomic bundle that a rejection rolled back), in milliseconds from the bundle's `es-ingested-at` as a decimal string,
/// clamped by the bundle's governing TTL. Unset means that they are overwritten when the bundle
/// is applied. Keeping them is useful for debugging. The value that `apply()` reads is the one in
/// force when it applies the bundle, so every member decides the same way; see
/// `crate::storage::event_store::BundleRow`.
pub const UNSTORED_PART_RETENTION_KEY: &str = "unstored-part-retention-millis";

/// The group's human-readable name. Metadata, not an identifier.
pub const NAME_KEY: &str = "name";

/// Present once the group has applied its first application entry, with that entry's log index
/// as a decimal string. `apply()` writes it at the end of that entry, whatever the entry
/// contained, and the topic registry can be declared only while it is absent
/// (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`). Reserved:
/// a `group.configured` that sets it is rejected.
pub const BOOTSTRAPPED_KEY: &str = "bootstrapped";

/// A `group.configured` event's body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupConfiguredBody {
    pub key: String,
    pub value: String,
}

impl GroupConfiguredBody {
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a config body is always serializable")
    }

    /// Parse a body from an entry that has already committed, so the error is a rejection reason
    /// rather than a failure.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(body).map_err(|e| format!("malformed {GROUP_CONFIGURED} body: {e}"))
    }
}

/// Checks a `group.configured` part for `group`, returning its body. Gate 2 rejects the part
/// when this refuses it, and `api` runs the same check on a bootstrap bundle before it creates
/// the group. It refuses:
///
/// - a part whose `es-topic` is not the group-topic, the group id in its canonical form;
/// - a body that is not `{"key": string, "value": string}`;
/// - a value that [`check_value`] refuses for its key.
///
/// It reads only the part and the group id, so every member reaches the same verdict.
pub fn check_configured(group: GroupId, part: &Part<'_>) -> Result<GroupConfiguredBody, String> {
    let group_topic = group.to_string();
    match part.headers.get(bundle::ES_TOPIC) {
        Some(topic) if topic == group_topic => {}
        Some(topic) => {
            return Err(format!(
                "{GROUP_CONFIGURED} must be on the group-topic {group_topic}, not {topic:?}"
            ))
        }
        None => {
            return Err(format!(
                "{GROUP_CONFIGURED} must be on the group-topic {group_topic}, but has no {}",
                bundle::ES_TOPIC
            ))
        }
    }
    let body = GroupConfiguredBody::decode(&part.body)?;
    check_value(&body.key, &body.value)?;
    Ok(body)
}

/// Refuses a value that the SDK cannot read for `key`. Only a key the SDK reads is checked:
/// [`GOVERNING_TTL_KEY`] and [`UNSTORED_PART_RETENTION_KEY`] must be whole numbers of
/// milliseconds, and [`BOOTSTRAPPED_KEY`] cannot be set at all, because only `apply()` writes it.
/// Every other key is accepted as is.
pub fn check_value(key: &str, value: &str) -> Result<(), String> {
    if key == BOOTSTRAPPED_KEY {
        return Err(format!(
            "{BOOTSTRAPPED_KEY} is written by the group itself and cannot be configured"
        ));
    }
    if key == GOVERNING_TTL_KEY || key == UNSTORED_PART_RETENTION_KEY {
        parse_millis(value).map_err(|e| {
            format!("{key} must be a whole number of milliseconds, got {value:?}: {e}")
        })?;
    }
    Ok(())
}

/// A whole number of milliseconds, as [`GOVERNING_TTL_KEY`] and [`UNSTORED_PART_RETENTION_KEY`]
/// take.
fn parse_millis(value: &str) -> Result<u64, std::num::ParseIntError> {
    value.trim().parse()
}

/// The governing TTL ceiling that a stored [`GOVERNING_TTL_KEY`] value gives, `None` meaning
/// unlimited.
///
/// Gate 2 stores only values that [`check_value`] accepts. An unparseable value is still read
/// as unlimited, with a warning, rather than failing: this runs on the leader's write path, where
/// an error would stop every write to the group.
///
/// Clamped to [`MAX_TTL_MILLIS`]: the ceiling is stamped as a decimal string and read back as an
/// `i64` at Gate 2, so a value above `i64::MAX` would fail to parse there and reject every bundle
/// the group accepts, on every member. A ceiling beyond the clamp is indistinguishable from
/// unlimited anyway.
pub fn governing_ttl(value: Option<&str>) -> Option<u64> {
    let value = value?;
    match parse_millis(value) {
        Ok(ttl) => Some(ttl.min(MAX_TTL_MILLIS as u64)),
        Err(e) => {
            tracing::warn!(
                key = GOVERNING_TTL_KEY,
                value,
                error = %e,
                "group configuration value is not a whole number of milliseconds; treating the \
                 governing TTL as unlimited"
            );
            None
        }
    }
}

/// The retention that a stored [`UNSTORED_PART_RETENTION_KEY`] value gives, in milliseconds,
/// `None` meaning unset.
///
/// Gate 2 stores only values that [`check_value`] accepts, and `apply()` reads this, so an
/// unparseable value cannot fail it: it reads as unset, with a warning, which every member
/// decides alike. Clamped to [`MAX_TTL_MILLIS`], so that adding it to `es-ingested-at` cannot
/// overflow.
pub fn unstored_part_retention(value: Option<&str>) -> Option<i64> {
    let value = value?;
    match parse_millis(value) {
        Ok(ttl) => Some(ttl.min(MAX_TTL_MILLIS as u64) as i64),
        Err(e) => {
            tracing::warn!(
                key = UNSTORED_PART_RETENTION_KEY,
                value,
                error = %e,
                "group configuration value is not a whole number of milliseconds; treating the \
                 unstored part retention as unset"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unstored_part_retention_is_unset_parsed_clamped_or_ignored() {
        assert_eq!(unstored_part_retention(None), None);
        assert_eq!(unstored_part_retention(Some("60000")), Some(60_000));
        assert_eq!(
            unstored_part_retention(Some(&u64::MAX.to_string())),
            Some(MAX_TTL_MILLIS)
        );
        assert_eq!(unstored_part_retention(Some("an hour")), None);
        assert!(check_value(UNSTORED_PART_RETENTION_KEY, "an hour").is_err());
        assert!(check_value(UNSTORED_PART_RETENTION_KEY, "0").is_ok());
    }

    #[test]
    fn a_governing_ttl_is_unset_parsed_clamped_or_ignored() {
        assert_eq!(governing_ttl(None), None);
        assert_eq!(governing_ttl(Some("60000")), Some(60_000));
        assert_eq!(governing_ttl(Some(" 5 ")), Some(5));
        assert_eq!(
            governing_ttl(Some(&u64::MAX.to_string())),
            Some(MAX_TTL_MILLIS as u64)
        );
        for garbage in ["", "-1", "an hour", "1.5"] {
            assert_eq!(governing_ttl(Some(garbage)), None, "{garbage:?}");
        }
    }

    #[test]
    fn a_configured_part_must_be_on_the_group_topic() {
        let group = GroupId::from_u128(7);
        let part = |topic: Option<&str>| {
            let mut headers = bundle::Headers::new();
            headers.push(bundle::ES_EVENT_KIND, GROUP_CONFIGURED);
            if let Some(topic) = topic {
                headers.push(bundle::ES_TOPIC, topic.to_string());
            }
            Part::new(
                headers,
                GroupConfiguredBody::new(NAME_KEY, "orders").encode(),
            )
        };

        assert_eq!(
            check_configured(group, &part(Some(&group.to_string()))),
            Ok(GroupConfiguredBody::new(NAME_KEY, "orders"))
        );
        let elsewhere = check_configured(group, &part(Some("orders"))).unwrap_err();
        assert!(elsewhere.ends_with("not \"orders\""), "{elsewhere}");
        let missing = check_configured(group, &part(None)).unwrap_err();
        assert!(missing.contains("has no es-topic"), "{missing}");
    }

    #[test]
    fn the_bootstrapped_key_cannot_be_configured() {
        let refused = check_value(BOOTSTRAPPED_KEY, "1").unwrap_err();
        assert!(refused.contains(BOOTSTRAPPED_KEY), "{refused}");
        assert_eq!(check_value(NAME_KEY, "1"), Ok(()));
    }

    #[test]
    fn a_body_needs_a_string_key_and_value() {
        assert_eq!(
            GroupConfiguredBody::decode(br#"{"key":"name","value":"orders"}"#),
            Ok(GroupConfiguredBody::new("name", "orders"))
        );
        for bad in [
            &br#"{"key":"name"}"#[..],
            br#"{"key":"governing-ttl-millis","value":60000}"#,
            b"not json",
        ] {
            assert!(GroupConfiguredBody::decode(bad).is_err());
        }
    }
}
