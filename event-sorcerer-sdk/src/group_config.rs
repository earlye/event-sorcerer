//! Group configuration as replicated state: `group.configured {key, value}` events on the
//! group-topic, applied into the `es_group_config` table (see `storage::event_store`) and read
//! back from there. Gate 2 rejects a `group.configured` event on any other topic (see
//! [`check_configured`]).
//!
//! The table is a `map<string,string>`, the minimal shape of the group-configuration projection;
//! a fuller shape is not designed yet. A key's meaning belongs to whoever reads it. The SDK
//! reads [`GOVERNING_TTL_KEY`] when it stamps a bundle, `apply()` reads
//! [`UNSTORED_PART_RETENTION_KEY`] when it stores a bundle, a node reads [`RAFT_TIMEOUTS_KEY`]
//! when it starts, and nothing reads [`NAME_KEY`] yet.
//!
//! One key is not set by `group.configured`: `apply()` writes [`BOOTSTRAPPED_KEY`] itself, and
//! [`check_value`] refuses it.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::bundle;
use crate::bundle::duration;
use crate::bundle::Part;
use crate::node::RaftTimeouts;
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

/// The openraft timeouts that the group's members run with. The value is either the text `null`
/// or a JSON object with all three of `heartbeat-interval`, `election-timeout-min` and
/// `election-timeout-max` as ISO 8601 durations:
/// `{"heartbeat-interval":"PT0.1S","election-timeout-min":"PT0.3S","election-timeout-max":"PT0.6S"}`.
/// With `null`, each member uses the timeouts that its host gave it (in the `api` binary, its
/// startup flags). A configured object wins over the host's. A member reads the key only when it
/// starts (`docs/adr/0036-configured-raft-timeouts-take-effect-at-restart.md`).
///
/// A value can pass the check and still be unworkable, for example a heartbeat that is far too
/// short for the network. No host setting overrides it. To recover, configure a new value while a
/// leader that still runs the old timeouts can commit it, and restart no more members until then.
pub const RAFT_TIMEOUTS_KEY: &str = "raft-timeouts";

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
/// [`UNSTORED_PART_RETENTION_KEY`] must be such a duration (it takes no `null`: the key has no
/// way to say never), [`RAFT_TIMEOUTS_KEY`] must be `null` or an object of three durations with
/// `0 < heartbeat < election min < election max <=` [`RaftTimeouts::MAX_TIMEOUT`] in whole
/// milliseconds, and [`BOOTSTRAPPED_KEY`] cannot be set at all,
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
    if key == RAFT_TIMEOUTS_KEY {
        parse_raft_timeouts(value).map_err(|e| {
            format!("{key} must be null or an object of three timeouts, got {value:?}: {e}")
        })?;
    }
    Ok(())
}

/// A [`RAFT_TIMEOUTS_KEY`] value that is not `null`, before its durations are parsed.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
struct RaftTimeoutsValue {
    heartbeat_interval: String,
    election_timeout_min: String,
    election_timeout_max: String,
}

/// Parses and checks a [`RAFT_TIMEOUTS_KEY`] value, `None` meaning `null`.
fn parse_raft_timeouts(value: &str) -> Result<Option<RaftTimeouts>, String> {
    // serde would also read a struct from an array of its fields in order.
    if value.trim_start().starts_with('[') {
        return Err("an array is not an object".to_string());
    }
    let parsed: Option<RaftTimeoutsValue> =
        serde_json::from_str(value).map_err(|e| e.to_string())?;
    let Some(parsed) = parsed else {
        return Ok(None);
    };
    let parse = |name: &str, text: &str| {
        duration::parse(text).map_err(|e| format!("{name}: {e}, got {text:?}"))
    };
    let timeouts = RaftTimeouts {
        heartbeat_interval: parse("heartbeat-interval", &parsed.heartbeat_interval)?,
        election_timeout_min: parse("election-timeout-min", &parsed.election_timeout_min)?,
        election_timeout_max: parse("election-timeout-max", &parsed.election_timeout_max)?,
    };
    // openraft counts whole milliseconds, so compare those.
    let [heartbeat, min, max] = timeouts.millis();
    if !(0 < heartbeat && heartbeat < min && min < max) {
        return Err(
            "needs 0 < heartbeat-interval < election-timeout-min < election-timeout-max, in \
             whole milliseconds"
                .to_string(),
        );
    }
    if timeouts.election_timeout_max > RaftTimeouts::MAX_TIMEOUT {
        return Err("election-timeout-max must be at most PT1H".to_string());
    }
    Ok(Some(timeouts))
}

/// The timeouts that a stored [`RAFT_TIMEOUTS_KEY`] value gives, `None` meaning that the member
/// uses its host's: the key is unset, or its value is `null`.
///
/// Gate 2 stores only values that [`check_value`] accepts. A value that it would refuse is still
/// read as unset, with a warning, so that it cannot stop a member from starting.
pub fn raft_timeouts(group: GroupId, value: Option<&str>) -> Option<RaftTimeouts> {
    let value = value?;
    match parse_raft_timeouts(value) {
        Ok(timeouts) => timeouts,
        Err(e) => {
            tracing::warn!(
                group = %group,
                key = RAFT_TIMEOUTS_KEY,
                value,
                error = %e,
                "group configuration value is not a usable set of RAFT timeouts; ignoring it"
            );
            None
        }
    }
}

/// Watches the [`RAFT_TIMEOUTS_KEY`] value that a running member applies, to tell when a restart
/// would give the member timeouts other than the ones it is running.
pub(crate) struct RaftTimeoutsWatch {
    group: GroupId,
    /// What the member's `Raft` runs with.
    running: RaftTimeouts,
    /// What the member's host gave it, used when the key is unset or `null`.
    host: RaftTimeouts,
    /// The value last seen.
    value: Option<String>,
}

impl RaftTimeoutsWatch {
    pub(crate) fn new(
        group: GroupId,
        running: RaftTimeouts,
        host: RaftTimeouts,
        value: Option<String>,
    ) -> Self {
        Self {
            group,
            running,
            host,
            value,
        }
    }

    /// Takes the value that is now applied. If it changed, and a restart would now give timeouts
    /// that differ from the running ones in whole milliseconds, warns and returns them.
    pub(crate) fn observe(&mut self, value: Option<String>) -> Option<RaftTimeouts> {
        if value == self.value {
            return None;
        }
        self.value = value;
        let next = raft_timeouts(self.group, self.value.as_deref()).unwrap_or(self.host);
        if next.millis() == self.running.millis() {
            return None;
        }
        tracing::warn!(
            group = %self.group,
            key = RAFT_TIMEOUTS_KEY,
            running = ?self.running,
            after_restart = ?next,
            "a restart would change this member's RAFT timeouts; restart it to use the new ones"
        );
        Some(next)
    }

    /// The value last seen.
    #[cfg(test)]
    pub(crate) fn value(&self) -> Option<&str> {
        self.value.as_deref()
    }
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

    fn timeouts_value(heartbeat: &str, min: &str, max: &str) -> String {
        format!(
            r#"{{"heartbeat-interval":"{heartbeat}","election-timeout-min":"{min}","election-timeout-max":"{max}"}}"#
        )
    }

    fn timeouts(heartbeat: u64, min: u64, max: u64) -> RaftTimeouts {
        RaftTimeouts {
            heartbeat_interval: Duration::from_millis(heartbeat),
            election_timeout_min: Duration::from_millis(min),
            election_timeout_max: Duration::from_millis(max),
        }
    }

    #[test]
    fn raft_timeouts_are_unset_null_parsed_or_ignored() {
        let group = GroupId::nil();
        assert_eq!(raft_timeouts(group, None), None);
        assert_eq!(raft_timeouts(group, Some("null")), None);
        assert_eq!(check_value(RAFT_TIMEOUTS_KEY, "null"), Ok(()));
        let good = timeouts_value("PT0.2S", "PT0.7S", "PT0.9S");
        assert_eq!(check_value(RAFT_TIMEOUTS_KEY, &good), Ok(()));
        assert_eq!(
            raft_timeouts(group, Some(&good)),
            Some(timeouts(200, 700, 900))
        );
        let longest = timeouts_value("PT0.1S", "PT0.3S", "PT1H");
        assert_eq!(check_value(RAFT_TIMEOUTS_KEY, &longest), Ok(()));

        for bad in [
            String::new(),
            "PT0.1S".to_string(),
            "{}".to_string(),
            r#"["PT0.1S","PT0.3S","PT0.6S"]"#.to_string(),
            r#"{"heartbeat-interval":"PT0.1S","election-timeout-min":"PT0.3S"}"#.to_string(),
            good.replace('}', r#","extra":"PT1S"}"#),
            timeouts_value("100", "PT0.3S", "PT0.6S"),
            timeouts_value("PT0S", "PT0.3S", "PT0.6S"),
            timeouts_value("PT0.3S", "PT0.3S", "PT0.6S"),
            timeouts_value("PT0.1S", "PT0.6S", "PT0.6S"),
            timeouts_value("PT0.1S", "PT0.3S", "PT2H"),
            timeouts_value("PT0.1S", "PT0.3S", "PT1H0.001S"),
            // Differences finer than a millisecond.
            timeouts_value("PT0.1S", "PT0.1005S", "PT0.6S"),
            timeouts_value("PT0.1S", "PT0.3S", "PT0.3005S"),
        ] {
            assert!(check_value(RAFT_TIMEOUTS_KEY, &bad).is_err(), "{bad:?}");
            assert_eq!(raft_timeouts(group, Some(&bad)), None, "{bad:?}");
        }
    }

    #[test]
    fn a_watch_reports_a_new_value_that_differs_from_the_running_timeouts() {
        let host = RaftTimeouts::DEFAULT;
        let running = timeouts(200, 700, 900);
        let configured = timeouts_value("PT0.2S", "PT0.7S", "PT0.9S");
        let other = timeouts_value("PT0.3S", "PT0.7S", "PT0.9S");
        let mut watch =
            RaftTimeoutsWatch::new(GroupId::nil(), running, host, Some(configured.clone()));

        assert_eq!(watch.observe(Some(configured.clone())), None);
        assert_eq!(
            watch.observe(Some(other.clone())),
            Some(timeouts(300, 700, 900))
        );
        // An unchanged value is reported only once.
        assert_eq!(watch.observe(Some(other)), None);
        assert_eq!(watch.observe(Some(configured)), None);
        assert_eq!(watch.observe(Some("null".to_string())), Some(host));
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
