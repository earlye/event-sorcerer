//! Group configuration as replicated state: `group.configured {key, value}` events on the
//! group-topic, applied into the `es_group_config` table (see `storage::event_store`) and read
//! back from there. Gate 2 rejects a `group.configured` event on any other topic.
//!
//! The table is a `map<string,string>`, the minimal shape of the group-configuration projection;
//! a fuller shape is not designed yet. A key's meaning belongs to whoever reads it. The SDK
//! reads [`GOVERNING_TTL_KEY`] when it stamps a bundle, and nothing reads [`NAME_KEY`] yet.

use serde::{Deserialize, Serialize};

use crate::bundle::validate::MAX_TTL_MILLIS;

/// Sets one configuration key. Stored like any event, and upserts its key when it lands.
pub const GROUP_CONFIGURED: &str = "group.configured";

/// Records a group's creation. Its `es-id` is the group's own id; nothing in the SDK reads it.
pub const GROUP_CREATED: &str = "group.created";

/// The group's governing TTL ceiling, in milliseconds as a decimal string. Unset means unlimited.
pub const GOVERNING_TTL_KEY: &str = "governing-ttl-millis";

/// The group's human-readable name. Metadata, not an identifier.
pub const NAME_KEY: &str = "name";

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

/// Refuses a value that the SDK cannot read for `key`. Gate 2 rejects a `group.configured` event
/// whose value this refuses, so only a key the SDK reads is checked: [`GOVERNING_TTL_KEY`] must
/// be a whole number of milliseconds. Every other key is accepted as is.
pub fn check_value(key: &str, value: &str) -> Result<(), String> {
    if key == GOVERNING_TTL_KEY {
        value.trim().parse::<u64>().map_err(|e| {
            format!(
                "{GOVERNING_TTL_KEY} must be a whole number of milliseconds, got {value:?}: {e}"
            )
        })?;
    }
    Ok(())
}

/// The governing TTL ceiling that a stored [`GOVERNING_TTL_KEY`] value gives, `None` meaning
/// unlimited.
///
/// Gate 2 stores only values that [`check_value`] accepts, so an unparseable value should never
/// reach here. If one does, it is read as unlimited, with a warning.
///
/// Clamped to [`MAX_TTL_MILLIS`]: the ceiling is stamped as a decimal string and read back as an
/// `i64` at Gate 2, so a value above `i64::MAX` would fail to parse there and reject every bundle
/// the group accepts, on every member. A ceiling beyond the clamp is indistinguishable from
/// unlimited anyway.
pub fn governing_ttl(value: Option<&str>) -> Option<u64> {
    let value = value?;
    match value.trim().parse::<u64>() {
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

#[cfg(test)]
mod tests {
    use super::*;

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
