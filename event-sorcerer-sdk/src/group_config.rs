//! Group configuration as replicated state: `group.configured {key, value}` events on the
//! group-topic, applied into the `es_group_config` table (see `storage::event_store`) and read
//! back from there.
//!
//! The table is a `map<string,string>`, the minimal shape of the group-configuration projection;
//! its fuller shape is a separate issue. A key's meaning belongs to whoever reads it. The SDK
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

/// The governing TTL ceiling that a stored [`GOVERNING_TTL_KEY`] value gives, `None` meaning
/// unlimited.
///
/// An unparseable value is unlimited too, with a warning. It is read at stamp time rather than
/// checked at apply time, so a bad value cannot reject anything that has already committed, and
/// the next `group.configured` for the key replaces it.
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
