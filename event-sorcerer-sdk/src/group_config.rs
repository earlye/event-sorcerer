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

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::bundle;
use crate::bundle::duration;
use crate::bundle::Part;
use crate::types::GroupId;

pub use crate::bundle::kinds::{GROUP_CONFIGURED, GROUP_CREATED};

/// The group's governing TTL ceiling, as an ISO 8601 duration (`P90D`) or the text `null` for no
/// ceiling. A group that has not set the key has no ceiling either, and the leader stamps
/// `es-governing-ttl: null` for it, so the stamp on a bundle is never missing.
pub const GOVERNING_TTL_KEY: &str = "governing-ttl";

/// How long `apply()` keeps the bytes of a bundle's parts that never become events (control parts,
/// projection writes, rejected parts of a non-atomic bundle, duplicates, and every part of an
/// atomic bundle that a rejection rolled back), as an ISO 8601 duration from the bundle's
/// `es-ingested-at`, clamped by the bundle's governing TTL. Unset means that they are overwritten when the bundle
/// is applied. Keeping them is useful for debugging. The value that `apply()` reads is the one in
/// force when it applies the bundle, so every member decides the same way; see
/// `crate::storage::event_store::BundleRow`.
pub const UNSTORED_PART_RETENTION_KEY: &str = "unstored-part-retention";

/// The group's human-readable name. Metadata, not an identifier.
pub const NAME_KEY: &str = "name";

/// Present once the group has applied its first application entry, with that entry's log index
/// as a decimal string. `apply()` writes it at the end of that entry, whatever the entry
/// contained, and the topic registry can be declared only while it is absent
/// (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`). Reserved:
/// a `group.configured` that sets it is rejected.
pub const BOOTSTRAPPED_KEY: &str = "bootstrapped";

/// Keys that took milliseconds and now take ISO 8601 durations under a new name. [`check_value`]
/// refuses the old name.
const RENAMED_KEYS: [(&str, &str); 2] = [
    ("governing-ttl-millis", GOVERNING_TTL_KEY),
    (
        "unstored-part-retention-millis",
        UNSTORED_PART_RETENTION_KEY,
    ),
];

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
/// [`GOVERNING_TTL_KEY`] must be an ISO 8601 duration of at most [`duration::MAX_TTL`] or `null`,
/// [`UNSTORED_PART_RETENTION_KEY`] must be such a duration (it has no `null`: a retention that
/// never ends is not one that this key offers), and [`BOOTSTRAPPED_KEY`] cannot be set at all,
/// because only `apply()` writes it. Every other key is accepted as is.
pub fn check_value(key: &str, value: &str) -> Result<(), String> {
    if key == BOOTSTRAPPED_KEY {
        return Err(format!(
            "{BOOTSTRAPPED_KEY} is written by the group itself and cannot be configured"
        ));
    }
    // Keys are otherwise free-form, so without this an operator who still sets an old name would
    // see it accepted and ignored, and believe that the ceiling is set.
    for (old, new) in RENAMED_KEYS {
        if key == old {
            return Err(format!(
                "{old} was renamed to {new}, whose value is an ISO 8601 duration"
            ));
        }
    }
    if key == GOVERNING_TTL_KEY {
        let ttl = duration::parse_nullable(value).map_err(|e| {
            format!("{key} must be an ISO 8601 duration such as P90D, or null, got {value:?}: {e}")
        })?;
        duration::check_ttl_or_never(key, ttl)?;
    }
    if key == UNSTORED_PART_RETENTION_KEY {
        let retention = duration::parse(value).map_err(|e| {
            format!("{key} must be an ISO 8601 duration such as PT1H, got {value:?}: {e}")
        })?;
        duration::check_ttl(key, Some(retention))?;
    }
    Ok(())
}

/// The governing TTL ceiling that a stored [`GOVERNING_TTL_KEY`] value gives, `None` meaning
/// unlimited: the key is unset, or its value is `null`.
///
/// Gate 2 stores only values that [`check_value`] accepts. An unparseable value is still read
/// as unlimited, with a warning, rather than failing: this runs on the leader's write path, where
/// an error would stop every write to the group. A value above [`duration::MAX_TTL`] is read as
/// that, so that the stamp the leader writes passes the check at Gate 2.
pub fn governing_ttl(value: Option<&str>) -> Option<Duration> {
    let value = value?;
    match duration::parse_nullable(value) {
        Ok(ttl) => ttl.map(|ttl| ttl.min(duration::MAX_TTL)),
        Err(e) => {
            tracing::warn!(
                key = GOVERNING_TTL_KEY,
                value,
                error = %e,
                "group configuration value is not an ISO 8601 duration; treating the governing \
                 TTL as unlimited"
            );
            None
        }
    }
}

/// The retention that a stored [`UNSTORED_PART_RETENTION_KEY`] value gives, `None` meaning unset.
///
/// Gate 2 stores only values that [`check_value`] accepts, and `apply()` reads this, so an
/// unparseable value cannot fail it: it reads as unset, with a warning, which every member
/// decides alike. Clamped to [`duration::MAX_TTL`], so that adding it to `es-ingested-at` cannot
/// overflow.
pub fn unstored_part_retention(value: Option<&str>) -> Option<Duration> {
    let value = value?;
    match duration::parse(value) {
        Ok(retention) => Some(retention.min(duration::MAX_TTL)),
        Err(e) => {
            tracing::warn!(
                key = UNSTORED_PART_RETENTION_KEY,
                value,
                error = %e,
                "group configuration value is not an ISO 8601 duration; treating the unstored \
                 part retention as unset"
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
        assert_eq!(
            unstored_part_retention(Some("PT1M")),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            unstored_part_retention(Some("P999999D")),
            Some(duration::MAX_TTL)
        );
        for garbage in ["an hour", "60000", "null", "P1M"] {
            assert_eq!(unstored_part_retention(Some(garbage)), None, "{garbage:?}");
            assert!(
                check_value(UNSTORED_PART_RETENTION_KEY, garbage).is_err(),
                "{garbage:?}"
            );
        }
        assert!(check_value(UNSTORED_PART_RETENTION_KEY, "PT0S").is_ok());
        assert!(check_value(UNSTORED_PART_RETENTION_KEY, "P999999D").is_err());
    }

    #[test]
    fn a_governing_ttl_is_unset_null_parsed_clamped_or_ignored() {
        assert_eq!(governing_ttl(None), None);
        assert_eq!(governing_ttl(Some("null")), None);
        assert_eq!(governing_ttl(Some("PT1M")), Some(Duration::from_secs(60)));
        assert_eq!(
            governing_ttl(Some("P90D")),
            Some(Duration::from_secs(90 * 86_400))
        );
        assert_eq!(governing_ttl(Some("P999999D")), Some(duration::MAX_TTL));
        for garbage in ["", "-1", "an hour", "1.5", "60000", "P1Y", " PT5S "] {
            assert_eq!(governing_ttl(Some(garbage)), None, "{garbage:?}");
            assert!(
                check_value(GOVERNING_TTL_KEY, garbage).is_err(),
                "{garbage:?}"
            );
        }
        assert!(check_value(GOVERNING_TTL_KEY, "null").is_ok());
        assert!(check_value(GOVERNING_TTL_KEY, "PT1H").is_ok());
        assert!(check_value(GOVERNING_TTL_KEY, "P999999D").is_err());
    }

    #[test]
    fn the_old_millisecond_key_names_are_refused() {
        for (old, new) in RENAMED_KEYS {
            let refused = check_value(old, "60000").unwrap_err();
            assert!(refused.contains(new), "{refused}");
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
            br#"{"key":"governing-ttl","value":60000}"#,
            b"not json",
        ] {
            assert!(GroupConfiguredBody::decode(bad).is_err());
        }
    }
}
