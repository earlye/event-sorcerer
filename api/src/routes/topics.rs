//! Plain-HTTP topic reads: one event by id, or a bounded page of one topic.
//!
//! Reads live under `/topics/v1`, while writes stay group-scoped (`POST /events/v1/{group}`;
//! until that route exists, `/client/write` serves writes), because one bundle can span topics.
//! See
//! `docs/adr/0010-topics-and-projection-types-are-one-concept.md`.
//!
//! - `GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}` returns one event as its envelope: the stored
//!   part's `es-*` headers (and its own `Content-Type`, if it had one) as response headers, and
//!   its raw payload as the body. 404 when the topic does not hold that id, whether it was never
//!   published or has been evicted. An event past its `delete_after` is still returned until a
//!   TTL chunk removes it.
//! - `GET`/`HEAD /topics/v1/{group}/{topic}` returns the events in a range as a `multipart/mixed`
//!   bundle, one part per event, bounded by the `?since=`, `?until=` and `?length=` query
//!   parameters. Any other query parameter is a 400, so that a misspelled bound is not read as
//!   no bound.
//!
//! Each part carries the same envelope headers as a point lookup, except that a point lookup
//! leaves out a header name that HTTP rejects (see `envelope_response`). A part inside a wrapped
//! bundle may have been published with other headers as well (Gate 1 accepts any token), and
//! those are left out: on a point lookup they would become HTTP response headers, where a
//! publisher could set `content-length`, `set-cookie` and the like on this server's responses.
//!
//! These are one-shot reads, not a replacement for the planned WebSocket subscribe route,
//! `GET /topics/v1/{group}/{topic}/subscribe`, which will stream history and then live events
//! over one connection.
//!
//! `HEAD` is axum's: a `get` route also answers `HEAD` with the same headers and the body
//! removed. vision.md#api-surface-routes describes a range `HEAD` as returning headers-only
//! parts, but an HTTP `HEAD` response carries no body, so this route returns only the `GET`
//! response's own headers. A caller that wants each part's headers uses `GET`.
//!
//! Both read this member's own store. A follower that is behind its leader can answer 404 for an
//! event the leader already has.
//!
//! `{group}` is accepted and not checked. This binary runs exactly one group and has no group id
//! to compare against yet; see
//! `issues/issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`.
//!
//! A topic's sub-resources (`entry/{id}`, `subscribe`) have fixed names that come after the topic
//! segment, so no topic name or event id can take their address: a topic named `subscribe` or
//! `entry` is read like any other.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::HeaderName;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::event_store::EventRange;
use event_sorcerer_sdk::storage::event_store::Until;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::EventSorcererNode;
use serde::Deserialize;

type Rejection = (StatusCode, String);

pub fn router() -> Router<Arc<EventSorcererNode>> {
    Router::new()
        .route("/topics/v1/:group/:topic", get(read_range))
        .route("/topics/v1/:group/:topic/entry/:id", get(read_one))
}

async fn read_one(
    State(node): State<Arc<EventSorcererNode>>,
    Path((_group, topic, id)): Path<(String, String, String)>,
) -> Result<Response, Rejection> {
    let event = node
        .read_event(&topic, &id)
        .await
        .map_err(|e| internal("topics/read_one", &topic, e))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("no event {id:?} in topic {topic:?}"),
            )
        })?;
    envelope_response(event).map_err(|e| internal("topics/read_one", &topic, e))
}

/// One event as an HTTP response: its envelope headers as response headers, its payload as the
/// body.
///
/// Gate 1 accepts some header names that HTTP does not, such as `es-x(y)`. Such a header is
/// omitted, with a warning, rather than failing every lookup of the event; the range route,
/// which writes names into the body as text, still returns it.
fn envelope_response(event: StoredEvent) -> anyhow::Result<Response> {
    let headers = envelope_headers(&event)?;
    let mut response = Response::new(Body::from(event.body));
    for (name, value) in headers.iter() {
        let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
            tracing::warn!(
                event = %event.id,
                header = name,
                "stored header name is not valid in HTTP; omitted from the point lookup"
            );
            continue;
        };
        let header_value = HeaderValue::from_str(value).map_err(|e| {
            anyhow::anyhow!(
                "stored event {}: value of header {name} is not valid in HTTP: {e}",
                event.id
            )
        })?;
        response.headers_mut().append(header_name, header_value);
    }
    Ok(response)
}

/// The range route's query string, kept as text so that each bad value gets its own 400 message
/// rather than serde's generic one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeQuery {
    since: Option<String>,
    until: Option<String>,
    length: Option<String>,
}

async fn read_range(
    State(node): State<Arc<EventSorcererNode>>,
    Path((_group, topic)): Path<(String, String)>,
    Query(query): Query<RangeQuery>,
) -> Result<Response, Rejection> {
    let range = parse_range(&query).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let events = node
        .read_range(&topic, &range)
        .await
        .map_err(|e| internal("topics/read_range", &topic, e))?;
    mixed_response(&events).map_err(|e| internal("topics/read_range", &topic, e))
}

/// Several events as one `multipart/mixed` response, one part per event.
fn mixed_response(events: &[StoredEvent]) -> anyhow::Result<Response> {
    let mut parts = Vec::with_capacity(events.len());
    for event in events {
        parts.push(Part::new(envelope_headers(event)?, event.body.as_slice()));
    }
    let (content_type, body) = bundle::encode_mixed(&parts);
    let mut response = Response::new(Body::from(body));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_str(&content_type)?);
    Ok(response)
}

/// The range parameters: `since` and `length` are non-negative integers, and `until` is either a
/// log index or an RFC 3339 timestamp.
fn parse_range(query: &RangeQuery) -> Result<EventRange, String> {
    let since = query
        .since
        .as_deref()
        .map(|v| parse_count("since", v))
        .transpose()?;
    let length = query
        .length
        .as_deref()
        .map(|v| parse_count("length", v))
        .transpose()?;
    let until = query.until.as_deref().map(parse_until).transpose()?;
    Ok(EventRange {
        since,
        until,
        length,
    })
}

fn parse_count(name: &str, value: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|_| format!("{name} must be a non-negative integer, got {value:?}"))
}

fn parse_until(value: &str) -> Result<Until, String> {
    if let Ok(index) = value.parse() {
        return Ok(Until::Index(index));
    }
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|at| Until::IngestedAt(at.timestamp_millis()))
        .map_err(|_| format!("until must be a log index or an RFC 3339 timestamp, got {value:?}"))
}

/// The envelope headers that `apply()` stored with the event: its `es-*` headers and its
/// `Content-Type`. Any other stored header is left out; see the module doc.
fn envelope_headers(event: &StoredEvent) -> anyhow::Result<Headers<'static>> {
    let stored: Headers<'static> = serde_json::from_slice(&event.headers)
        .map_err(|e| anyhow::anyhow!("corrupt headers on stored event {}: {e}", event.id))?;
    let mut out = Headers::new();
    for (name, value) in stored.iter() {
        if is_envelope_header(name) {
            out.push(name.to_string(), value.to_string());
        }
    }
    Ok(out)
}

fn is_envelope_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("es-") || lower == "content-type"
}

fn internal(op: &str, topic: &str, e: impl std::fmt::Display) -> Rejection {
    tracing::warn!(operation = op, topic, error = %e, "request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(since: Option<&str>, until: Option<&str>, length: Option<&str>) -> RangeQuery {
        RangeQuery {
            since: since.map(str::to_string),
            until: until.map(str::to_string),
            length: length.map(str::to_string),
        }
    }

    #[test]
    fn no_parameters_is_an_unbounded_range() {
        assert_eq!(
            parse_range(&query(None, None, None)),
            Ok(EventRange::default())
        );
    }

    #[test]
    fn until_is_a_log_index_or_a_timestamp() {
        assert_eq!(
            parse_range(&query(Some("3"), Some("7"), Some("2"))),
            Ok(EventRange {
                since: Some(3),
                until: Some(Until::Index(7)),
                length: Some(2),
            })
        );
        assert_eq!(
            parse_range(&query(None, Some("1970-01-01T00:00:01.5Z"), None))
                .map(|range| range.until),
            Ok(Some(Until::IngestedAt(1500)))
        );
        assert_eq!(
            parse_range(&query(None, Some("1970-01-01T02:00:01+02:00"), None))
                .map(|range| range.until),
            Ok(Some(Until::IngestedAt(1000)))
        );
    }

    #[test]
    fn a_malformed_bound_is_rejected_and_named() {
        for (bad, name) in [
            (query(Some("-1"), None, None), "since"),
            (query(None, None, Some("lots")), "length"),
            (query(None, Some("yesterday"), None), "until"),
        ] {
            let error = parse_range(&bad).expect_err("should reject");
            assert!(error.starts_with(name), "{error}");
        }
    }

    #[test]
    fn only_es_headers_and_content_type_are_envelope_headers() {
        for name in ["es-id", "ES-Topic", "content-type", "Content-Type"] {
            assert!(is_envelope_header(name), "{name}");
        }
        for name in ["content-length", "set-cookie", "x-note", "x(y)", "es"] {
            assert!(!is_envelope_header(name), "{name}");
        }
    }
}
