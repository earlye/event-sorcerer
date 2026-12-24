//! The read modes that `es-read-mode` chooses between, and the durations that go with them. The
//! server parses them from a request, and a client writes them
//! (`docs/adr/0031-es-read-mode-covers-subscriptions-and-keeps-confirming.md`).

use std::time::Duration;

use crate::duration;
use crate::ES_READ_CATCHUP_TIMEOUT;
use crate::ES_READ_IDLE_CHECK;
use crate::ES_READ_MODE;

/// How consistent a topic read or a subscription has to be. Every mode but `Local` promises what
/// it says for writes through consensus only: a follower can lack a bypassed row in any mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadMode {
    /// The serving member answers from its own applied state, which may be stale.
    #[default]
    Local,
    /// The member asks the leader for its read position. It answers if it has applied that far,
    /// and otherwise redirects to the leader.
    NearLinearRedirect,
    /// A follower redirects to the leader at once. The leader checks that it still leads before
    /// it answers.
    LinearRedirect,
    /// The member asks the leader for its read position, waits until it has applied that far,
    /// and then answers.
    LinearCatchup,
}

impl ReadMode {
    pub const ALL: [ReadMode; 4] = [
        ReadMode::Local,
        ReadMode::NearLinearRedirect,
        ReadMode::LinearRedirect,
        ReadMode::LinearCatchup,
    ];

    /// The `es-read-mode` value.
    pub fn as_str(self) -> &'static str {
        match self {
            ReadMode::Local => "local",
            ReadMode::NearLinearRedirect => "near-linear-redirect",
            ReadMode::LinearRedirect => "linear-redirect",
            ReadMode::LinearCatchup => "linear-catchup",
        }
    }

    pub fn parse(value: &str) -> Option<ReadMode> {
        ReadMode::ALL
            .into_iter()
            .find(|mode| mode.as_str() == value)
    }
}

/// The default `es-read-idle-check`, `PT30S`.
pub const DEFAULT_IDLE_CHECK: Duration = Duration::from_secs(30);
/// The default `es-read-catchup-timeout`, `PT5S`.
pub const DEFAULT_CATCHUP_TIMEOUT: Duration = Duration::from_secs(5);
/// The shortest value that either duration takes, `PT1S`.
pub const MIN_DURATION: Duration = Duration::from_secs(1);
/// The longest value that either duration takes, `PT120S`.
pub const MAX_DURATION: Duration = Duration::from_secs(120);

/// A read mode and its two durations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    pub mode: ReadMode,
    /// How long a subscription's topic may be silent before the member checks the leader again.
    /// A `local` subscription never checks, and a one-shot read does not use it.
    pub idle_check: Duration,
    /// How long the leader check and the wait to catch up may take together. A `local` read
    /// does not use it.
    pub catchup_timeout: Duration,
}

impl Default for ReadOptions {
    fn default() -> Self {
        ReadOptions {
            mode: ReadMode::Local,
            idle_check: DEFAULT_IDLE_CHECK,
            catchup_timeout: DEFAULT_CATCHUP_TIMEOUT,
        }
    }
}

impl ReadOptions {
    /// Reads the three headers, each `None` when the request does not carry it. The error says
    /// which header has a bad value. The durations are checked whatever the mode.
    pub fn parse(
        mode: Option<&str>,
        idle_check: Option<&str>,
        catchup_timeout: Option<&str>,
    ) -> Result<ReadOptions, String> {
        let mode = match mode {
            Some(value) => ReadMode::parse(value).ok_or_else(|| {
                let names = ReadMode::ALL.map(ReadMode::as_str).join(", ");
                format!("{ES_READ_MODE} {value:?} is not one of {names}")
            })?,
            None => ReadMode::Local,
        };
        Ok(ReadOptions {
            mode,
            idle_check: bounded(ES_READ_IDLE_CHECK, idle_check, DEFAULT_IDLE_CHECK)?,
            catchup_timeout: bounded(
                ES_READ_CATCHUP_TIMEOUT,
                catchup_timeout,
                DEFAULT_CATCHUP_TIMEOUT,
            )?,
        })
    }
}

fn bounded(name: &str, value: Option<&str>, default: Duration) -> Result<Duration, String> {
    let Some(value) = value else {
        return Ok(default);
    };
    let parsed = duration::parse(value).map_err(|e| format!("{name} {value:?}: {e}"))?;
    if !(MIN_DURATION..=MAX_DURATION).contains(&parsed) {
        return Err(format!(
            "{name} {value:?} is outside {} to {}",
            duration::format(MIN_DURATION),
            duration::format(MAX_DURATION)
        ));
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_headers_mean_a_local_read_with_the_default_durations() {
        assert_eq!(
            ReadOptions::parse(None, None, None),
            Ok(ReadOptions::default())
        );
    }

    #[test]
    fn every_mode_round_trips_through_its_name() {
        for mode in ReadMode::ALL {
            assert_eq!(ReadMode::parse(mode.as_str()), Some(mode));
        }
        assert_eq!(ReadMode::parse("Local"), None);
    }

    #[test]
    fn a_duration_is_accepted_at_both_ends_of_its_range() {
        let options = ReadOptions::parse(Some("linear-catchup"), Some("PT1S"), Some("PT120S"))
            .expect("in range");
        assert_eq!(options.mode, ReadMode::LinearCatchup);
        assert_eq!(options.idle_check, MIN_DURATION);
        assert_eq!(options.catchup_timeout, MAX_DURATION);
    }

    #[test]
    fn a_bad_value_is_rejected_and_names_its_header() {
        for (mode, idle, timeout, name) in [
            (Some("linear"), None, None, ES_READ_MODE),
            (None, Some("PT0.999S"), None, ES_READ_IDLE_CHECK),
            (None, Some("PT121S"), None, ES_READ_IDLE_CHECK),
            (None, None, Some("5"), ES_READ_CATCHUP_TIMEOUT),
            (None, None, Some("null"), ES_READ_CATCHUP_TIMEOUT),
        ] {
            let error = ReadOptions::parse(mode, idle, timeout).expect_err("should reject");
            assert!(error.starts_with(name), "{error}");
        }
    }
}
