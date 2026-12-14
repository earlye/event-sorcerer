//! ISO 8601 durations, the one format that every user-facing duration in event-sorcerer uses:
//! topic bodies (`ttl`, `tombstoneTtl`), headers (`es-ttl`, `es-governing-ttl`), the group
//! configuration, CLI flags and environment variables. `PT30S` is thirty seconds, `P1DT12H` is
//! a day and a half.
//!
//! The accepted grammar is a subset:
//!
//! ```text
//! duration = "P" [ weeks "W" ] [ days "D" ] [ "T" [ hours "H" ] [ minutes "M" ] [ seconds "S" ] ]
//! seconds  = digits [ "." digits ]
//! ```
//!
//! - At least one component must be present, and `T` must be followed by at least one.
//! - `W` is seven days and `D` is exactly 24 hours. A duration here is elapsed time from a
//!   timestamp, so a day has no daylight-saving ambiguity.
//! - Years and months are refused (`P1Y`, `P1M`), because their length depends on a calendar.
//!   Write `P30D` for roughly a month.
//! - Only the seconds component may have a fraction, written with `.` and not `,`, and only down
//!   to a millisecond, because timestamps and stored durations are integer milliseconds. A finer
//!   value (`PT0.0005S`) is an error and is never rounded. Trailing zeros past the third digit
//!   (`PT1.5000S`) are not finer than a millisecond and are accepted.
//! - Letters are upper case, and there is no sign. A negative duration is an error.
//!
//! "Never" is not a duration. A field that can mean never takes the literal text `null`
//! ([`NEVER`]) in headers, flags and environment variables, and JSON `null` in a body, and a
//! missing value is an error everywhere. [`parse_nullable`] and [`format_nullable`] handle the
//! text form, and [`nullable`] and [`nullable_optional`] are the `serde` forms for a body.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The literal text that means "never" in a header, a flag or an environment variable. The JSON
/// body equivalent is `null`.
pub const NEVER: &str = "null";

/// The largest retention a TTL may name: a thousand years.
///
/// A retention beyond this is indistinguishable from never, which is written `null`, so the limit
/// is not an opinion about how long an event should live. It exists so that `ingestion_time +
/// ttl` cannot overflow where the arithmetic happens, and so that a caller who mistypes a
/// retention is told so on the connection.
pub const MAX_TTL: Duration = Duration::from_secs(1_000 * 365 * 24 * 60 * 60);

/// Why a string is not an accepted duration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurationError {
    /// The text is not in the accepted ISO 8601 grammar. The message says where it went wrong.
    Malformed(String),
    /// The text uses years or months.
    CalendarUnit(char),
    /// The seconds fraction has more than three digits.
    SubMillisecond,
    /// The duration is larger than the largest representable number of milliseconds.
    Overflow,
}

impl fmt::Display for DurationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "not an ISO 8601 duration: {why}"),
            Self::CalendarUnit('Y') => f.write_str(
                "years are not accepted in a duration because a year has no fixed length; use \
                 days, as in P365D",
            ),
            Self::CalendarUnit(_) => f.write_str(
                "months are not accepted in a duration because a month has no fixed length; use \
                 days, as in P30D (a month before the T is months, and minutes are written \
                 after the T, as in PT5M)",
            ),
            Self::SubMillisecond => f.write_str(
                "the seconds fraction has more than three digits, which is finer than a millisecond",
            ),
            Self::Overflow => f.write_str("the duration is too large"),
        }
    }
}

impl std::error::Error for DurationError {}

fn malformed(why: impl Into<String>) -> DurationError {
    DurationError::Malformed(why.into())
}

/// Parses an ISO 8601 duration such as `PT30S`. See the module documentation for the accepted
/// subset. `null` is not a duration: use [`parse_nullable`] where never is a legal value.
pub fn parse(text: &str) -> Result<Duration, DurationError> {
    let rest = text
        .strip_prefix('P')
        .ok_or_else(|| malformed("it must start with P"))?;
    if rest.is_empty() {
        return Err(malformed("it has no components after P"));
    }

    // Each unit with the number of milliseconds in it, in the order that they must appear.
    const DATE_UNITS: [(char, u128); 2] = [('W', 7 * 86_400_000), ('D', 86_400_000)];
    const TIME_UNITS: [(char, u128); 3] = [('H', 3_600_000), ('M', 60_000), ('S', 1_000)];

    let (date_part, time_part) = match rest.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (rest, None),
    };
    if time_part == Some("") {
        return Err(malformed("T must be followed by at least one component"));
    }

    let mut total: u128 = 0;
    parse_section(date_part, &DATE_UNITS, false, &mut total)?;
    if let Some(time) = time_part {
        parse_section(time, &TIME_UNITS, true, &mut total)?;
    }
    let millis = u64::try_from(total)
        .ok()
        .filter(|millis| i64::try_from(*millis).is_ok())
        .ok_or(DurationError::Overflow)?;
    Ok(Duration::from_millis(millis))
}

/// Parses one side of the `T`: a run of `<number><unit>` components whose units appear in the
/// order of `units`, adding their milliseconds to `total`. `time` says whether this is the part
/// after `T`, which is the only one that takes a fraction and the only one where `M` is allowed.
fn parse_section(
    section: &str,
    units: &[(char, u128)],
    time: bool,
    total: &mut u128,
) -> Result<(), DurationError> {
    let mut remaining = section;
    let mut next_unit = 0;
    while !remaining.is_empty() {
        let end = remaining
            .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == ','))
            .ok_or_else(|| malformed(format!("{remaining:?} has no unit")))?;
        let (number, after) = remaining.split_at(end);
        let unit = after.chars().next().expect("a unit follows the number");
        remaining = &after[unit.len_utf8()..];

        if !time && unit == 'M' {
            return Err(DurationError::CalendarUnit('M'));
        }
        if unit == 'Y' {
            return Err(DurationError::CalendarUnit('Y'));
        }
        let position = units
            .iter()
            .position(|(candidate, _)| *candidate == unit)
            .ok_or_else(|| {
                malformed(format!(
                    "unexpected {unit:?}; the units are W, D, then T with H, M, S, in that order"
                ))
            })?;
        if position < next_unit {
            return Err(malformed(format!("{unit:?} is out of order or repeated")));
        }
        next_unit = position + 1;

        let unit_millis = units[position].1;
        *total = total
            .checked_add(component_millis(number, unit, unit_millis)?)
            .ok_or(DurationError::Overflow)?;
    }
    Ok(())
}

/// The milliseconds in `number` units of `unit`, which are `unit_millis` long.
fn component_millis(number: &str, unit: char, unit_millis: u128) -> Result<u128, DurationError> {
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (number, None),
    };
    if number.contains(',') {
        return Err(malformed("a fraction is written with '.', not ','"));
    }
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
        return Err(malformed(format!(
            "{number:?} is not a number before {unit}"
        )));
    }
    let whole: u128 = whole.parse().map_err(|_| DurationError::Overflow)?;
    let mut millis = whole
        .checked_mul(unit_millis)
        .ok_or(DurationError::Overflow)?;

    if let Some(fraction) = fraction {
        if unit != 'S' {
            return Err(malformed(format!(
                "only the seconds may have a fraction, and the {unit} component has one"
            )));
        }
        if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return Err(malformed(format!(
                "{number:?} has no digits after the '.' or has other characters there"
            )));
        }
        let (kept, finer) = fraction.split_at(fraction.len().min(3));
        if finer.bytes().any(|b| b != b'0') {
            return Err(DurationError::SubMillisecond);
        }
        // `kept` has one to three digits: scale it to milliseconds.
        let scale = 10u128.pow(3 - kept.len() as u32);
        millis += kept.parse::<u128>().expect("digits") * scale;
    }
    Ok(millis)
}

/// Writes `duration` as an ISO 8601 duration in one canonical form: days, hours, minutes and
/// seconds, each left out when it is zero, and the seconds with only the fraction digits that
/// they need. Zero is `PT0S`. Weeks are never written, so `P7D` is a week. [`parse`] reads the
/// result back to the same duration, with any sub-millisecond part of `duration` dropped.
pub fn format(duration: Duration) -> String {
    let total = duration.as_millis();
    let (days, rest) = (total / 86_400_000, total % 86_400_000);
    let (hours, rest) = (rest / 3_600_000, rest % 3_600_000);
    let (minutes, rest) = (rest / 60_000, rest % 60_000);
    let (seconds, millis) = (rest / 1_000, rest % 1_000);

    let mut out = String::from("P");
    if days > 0 {
        out.push_str(&format!("{days}D"));
    }
    if hours == 0 && minutes == 0 && seconds == 0 && millis == 0 {
        if days == 0 {
            out.push_str("T0S");
        }
        return out;
    }
    out.push('T');
    if hours > 0 {
        out.push_str(&format!("{hours}H"));
    }
    if minutes > 0 {
        out.push_str(&format!("{minutes}M"));
    }
    if seconds > 0 || millis > 0 {
        if millis == 0 {
            out.push_str(&format!("{seconds}S"));
        } else {
            let fraction = format!("{millis:03}");
            out.push_str(&format!("{seconds}.{}S", fraction.trim_end_matches('0')));
        }
    }
    out
}

/// [`parse`], except that the literal text `null` ([`NEVER`]) is `None`: never.
pub fn parse_nullable(text: &str) -> Result<Option<Duration>, DurationError> {
    if text == NEVER {
        return Ok(None);
    }
    parse(text).map(Some)
}

/// [`format`], except that `None` is the literal text `null` ([`NEVER`]).
pub fn format_nullable(duration: Option<Duration>) -> String {
    duration.map_or_else(|| NEVER.to_string(), format)
}

/// Checks that a TTL is no larger than [`MAX_TTL`]. `field` names it in the error, which does
/// not offer `null`, so that it fits a key that refuses it. A caller that accepts `null` uses
/// [`check_ttl_or_never`].
pub fn check_ttl(field: &str, ttl: Option<Duration>) -> Result<(), String> {
    check_ttl_with(field, ttl, "")
}

fn check_ttl_with(field: &str, ttl: Option<Duration>, suffix: &str) -> Result<(), String> {
    match ttl {
        Some(ttl) if ttl > MAX_TTL => Err(format!(
            "{field} must be at most {}{suffix}, got {}",
            format(MAX_TTL),
            format(ttl)
        )),
        _ => Ok(()),
    }
}

/// [`check_ttl`] for a field that accepts `null`: its error adds "or null for never".
pub fn check_ttl_or_never(field: &str, ttl: Option<Duration>) -> Result<(), String> {
    check_ttl_with(field, ttl, ", or null for never")
}

/// `Duration` as the whole milliseconds of `duration`, which [`MAX_TTL`] keeps within `i64`.
/// A duration that [`parse`] returned always fits.
pub fn as_millis_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// A `serde` form for a required `Option<Duration>` body field: an ISO 8601 string, or `null`
/// for never. A missing field is an error, because `with` switches off the way that `serde`
/// otherwise reads a missing `Option` as `None`.
pub mod nullable {
    use super::*;

    pub fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.map(format).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| parse(&text).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// A `serde` form for an optional, nullable body field of type `Option<Option<Duration>>`:
/// absent is `None` (no change), `null` is `Some(None)` (never), and a string is
/// `Some(Some(duration))`. Use it with `default` and `skip_serializing_if = "Option::is_none"`.
pub mod nullable_optional {
    use super::*;

    pub fn serialize<S: Serializer>(
        value: &Option<Option<Duration>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(inner) => inner.map(format).serialize(serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Option<Duration>>, D::Error> {
        nullable::deserialize(deserializer).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    fn ms(m: u64) -> Duration {
        Duration::from_millis(m)
    }

    #[test]
    fn parses_each_unit() {
        for (text, expected) in [
            ("PT30S", secs(30)),
            ("PT5M", secs(300)),
            ("PT2H", secs(7_200)),
            ("P1D", secs(86_400)),
            ("P1W", secs(604_800)),
            ("P2W", secs(1_209_600)),
            ("PT0S", Duration::ZERO),
            ("P0D", Duration::ZERO),
        ] {
            assert_eq!(parse(text), Ok(expected), "{text}");
        }
    }

    #[test]
    fn parses_combined_components() {
        assert_eq!(
            parse("P1DT12H"),
            Ok(secs(86_400 + 12 * 3_600)),
            "a day and a half"
        );
        assert_eq!(parse("PT1H30M"), Ok(secs(5_400)));
        assert_eq!(parse("PT1M30S"), Ok(secs(90)));
        assert_eq!(
            parse("P1W2DT3H4M5S"),
            Ok(secs(604_800 + 2 * 86_400 + 3 * 3_600 + 4 * 60 + 5))
        );
        assert_eq!(parse("P1WT1S"), Ok(secs(604_801)));
    }

    #[test]
    fn a_minute_is_after_the_t_and_a_month_is_before_it() {
        assert_eq!(parse("PT1M"), Ok(secs(60)));
        assert_eq!(parse("P1M"), Err(DurationError::CalendarUnit('M')));
        assert_eq!(parse("P1DT1M"), Ok(secs(86_460)));
        assert_eq!(parse("P1M1D"), Err(DurationError::CalendarUnit('M')));
    }

    #[test]
    fn years_and_months_are_rejected_with_a_clear_error() {
        for text in ["P1Y", "P1Y2M", "P1M", "P0Y", "P1Y1DT1H", "P3M"] {
            let error = parse(text).expect_err(text);
            assert!(matches!(error, DurationError::CalendarUnit(_)), "{text}");
            assert!(error.to_string().contains("days"), "{error}");
        }
        assert!(DurationError::CalendarUnit('Y')
            .to_string()
            .contains("years"));
        assert!(DurationError::CalendarUnit('M')
            .to_string()
            .contains("months"));
    }

    #[test]
    fn a_fraction_on_the_seconds_is_allowed_to_a_millisecond() {
        for (text, expected) in [
            ("PT0.5S", ms(500)),
            ("PT1.5S", ms(1_500)),
            ("PT0.001S", ms(1)),
            ("PT0.05S", ms(50)),
            ("PT12.345S", ms(12_345)),
            ("PT1M0.5S", ms(60_500)),
            ("P1DT0.25S", ms(86_400_250)),
            ("PT1.5000S", ms(1_500)),
            ("PT1.0000S", ms(1_000)),
        ] {
            assert_eq!(parse(text), Ok(expected), "{text}");
        }
    }

    #[test]
    fn a_fraction_finer_than_a_millisecond_is_an_error_and_is_never_rounded() {
        for text in [
            "PT0.0005S",
            "PT0.0001S",
            "PT1.0015S",
            "PT0.9999S",
            "PT1.5000001S",
        ] {
            assert_eq!(parse(text), Err(DurationError::SubMillisecond), "{text}");
        }
    }

    #[test]
    fn only_the_seconds_take_a_fraction() {
        for text in ["PT1.5M", "PT0.5H", "P0.5D", "P1.5W", "PT1.5H30M"] {
            assert!(
                matches!(parse(text), Err(DurationError::Malformed(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn the_fraction_separator_is_a_dot() {
        assert!(matches!(parse("PT0,5S"), Err(DurationError::Malformed(_))));
        for text in ["PT.5S", "PT5.S", "PT.S", "PT1..5S"] {
            assert!(
                matches!(parse(text), Err(DurationError::Malformed(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn malformed_text_is_rejected() {
        for text in [
            "", "P", "PT", "T5S", "30S", "PT30", "PTS", "P1H", "PT1D", "PT1S1M", "P1D1W", "PT1S1S",
            "pt30s", "PT30s", "P-1D", "PT-5S", "-PT5S", "+PT5S", " PT5S", "PT5S ", "PT 5S", "1000",
            "null", "NULL", "PT1S2", "P1DT", "PTT5S", "PT5SS", "PT0x1S",
        ] {
            assert!(
                matches!(parse(text), Err(DurationError::Malformed(_))),
                "{text:?} gave {:?}",
                parse(text)
            );
        }
    }

    #[test]
    fn an_enormous_duration_overflows() {
        assert_eq!(
            parse("PT99999999999999999999999999999999999999999S"),
            Err(DurationError::Overflow)
        );
        assert_eq!(parse("P999999999999999999W"), Err(DurationError::Overflow));
        assert_eq!(
            parse("PT9223372036854775808S"),
            Err(DurationError::Overflow)
        );
        // 9223372036854775 s is 9223372036854775000 ms, which fits.
        assert_eq!(
            parse("PT9223372036854775S"),
            Ok(secs(9_223_372_036_854_775))
        );
    }

    #[test]
    fn formats_canonically() {
        for (duration, text) in [
            (Duration::ZERO, "PT0S"),
            (secs(30), "PT30S"),
            (secs(60), "PT1M"),
            (secs(90), "PT1M30S"),
            (secs(3_600), "PT1H"),
            (secs(86_400), "P1D"),
            (secs(604_800), "P7D"),
            (secs(86_400 + 12 * 3_600), "P1DT12H"),
            (ms(500), "PT0.5S"),
            (ms(1), "PT0.001S"),
            (ms(1_050), "PT1.05S"),
            (ms(60_500), "PT1M0.5S"),
            (ms(86_400_250), "P1DT0.25S"),
        ] {
            assert_eq!(format(duration), text);
        }
    }

    #[test]
    fn format_drops_a_sub_millisecond_part() {
        assert_eq!(format(Duration::from_micros(1_999)), "PT0.001S");
        assert_eq!(format(Duration::from_micros(999)), "PT0S");
    }

    #[test]
    fn what_format_writes_parse_reads_back() {
        for millis in [
            0u64,
            1,
            10,
            999,
            1_000,
            1_001,
            59_999,
            60_000,
            61_000,
            3_599_999,
            3_600_000,
            86_399_999,
            86_400_000,
            90_061_001,
            604_800_000,
            31_536_000_000_000,
        ] {
            let duration = ms(millis);
            assert_eq!(parse(&format(duration)), Ok(duration), "{millis}");
        }
        assert_eq!(parse(&format(MAX_TTL)), Ok(MAX_TTL));
    }

    #[test]
    fn null_is_never_and_only_where_it_is_asked_for() {
        assert_eq!(parse_nullable("null"), Ok(None));
        assert_eq!(parse_nullable("PT5S"), Ok(Some(secs(5))));
        for text in ["", "NULL", "Null", " null", "null ", "none", "never", "~"] {
            assert!(parse_nullable(text).is_err(), "{text:?}");
        }
        assert!(parse("null").is_err());
        assert_eq!(format_nullable(None), "null");
        assert_eq!(format_nullable(Some(secs(5))), "PT5S");
        assert_eq!(parse_nullable(&format_nullable(None)), Ok(None));
        assert_eq!(
            parse_nullable(&format_nullable(Some(ms(1_500)))),
            Ok(Some(ms(1_500)))
        );
    }

    #[test]
    fn a_ttl_is_capped() {
        assert_eq!(check_ttl("ttl", None), Ok(()));
        assert_eq!(check_ttl("ttl", Some(MAX_TTL)), Ok(()));
        let error = check_ttl("ttl", Some(MAX_TTL + ms(1))).expect_err("over the cap");
        assert!(error.contains("ttl"), "{error}");
        assert!(!error.contains("null"), "{error}");
        let error = check_ttl_or_never("ttl", Some(MAX_TTL + ms(1))).expect_err("over the cap");
        assert!(error.contains("or null for never, got"), "{error}");
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        #[serde(with = "nullable")]
        ttl: Option<Duration>,
        #[serde(
            default,
            with = "nullable_optional",
            skip_serializing_if = "Option::is_none"
        )]
        tombstone: Option<Option<Duration>>,
    }

    #[test]
    fn a_body_field_is_a_string_or_explicit_null() {
        assert_eq!(
            serde_json::from_str::<Body>(r#"{"ttl":"PT30S"}"#).expect("string"),
            Body {
                ttl: Some(secs(30)),
                tombstone: None
            }
        );
        assert_eq!(
            serde_json::from_str::<Body>(r#"{"ttl":null,"tombstone":null}"#).expect("null"),
            Body {
                ttl: None,
                tombstone: Some(None)
            }
        );
        assert_eq!(
            serde_json::from_str::<Body>(r#"{"ttl":"PT1S","tombstone":"PT2S"}"#).expect("both"),
            Body {
                ttl: Some(secs(1)),
                tombstone: Some(Some(secs(2)))
            }
        );
    }

    #[test]
    fn a_missing_required_body_field_is_an_error() {
        let error = serde_json::from_str::<Body>(r#"{}"#).expect_err("missing");
        assert!(error.to_string().contains("ttl"), "{error}");
        assert!(serde_json::from_str::<Body>(r#"{"tombstone":"PT1S"}"#).is_err());
    }

    #[test]
    fn a_body_field_rejects_a_number_and_a_bad_string() {
        for body in [
            r#"{"ttl":1000}"#,
            r#"{"ttl":"1000"}"#,
            r#"{"ttl":"P1M"}"#,
            r#"{"ttl":"PT0.0005S"}"#,
            r#"{"ttl":"null"}"#,
            r#"{"ttl":"PT1S","tombstone":5}"#,
        ] {
            assert!(serde_json::from_str::<Body>(body).is_err(), "{body}");
        }
    }

    #[test]
    fn a_body_round_trips_through_json() {
        for body in [
            Body {
                ttl: None,
                tombstone: None,
            },
            Body {
                ttl: Some(ms(1_500)),
                tombstone: Some(None),
            },
            Body {
                ttl: Some(secs(86_400)),
                tombstone: Some(Some(Duration::ZERO)),
            },
        ] {
            let json = serde_json::to_string(&body).expect("encodes");
            assert_eq!(serde_json::from_str::<Body>(&json).expect("decodes"), body);
        }
        assert_eq!(
            serde_json::to_string(&Body {
                ttl: None,
                tombstone: Some(Some(secs(60)))
            })
            .expect("encodes"),
            r#"{"ttl":null,"tombstone":"PT1M"}"#
        );
    }
}
