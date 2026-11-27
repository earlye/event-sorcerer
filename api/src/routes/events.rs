//! Plain-HTTP event reads: one event by id, or a bounded page of one topic.
//!
//! - `GET`/`HEAD /events/v1/{group}/{topic}/{id}` returns one event as its envelope: the stored
//!   part's `es-*` headers (and its own `Content-Type`, if it had one) as response headers, and
//!   its raw payload as the body. 404 when the topic does not hold that id, whether it was never
//!   published or has been evicted.
//! - `GET`/`HEAD /events/v1/{group}/{topic}` returns the events in a range as a `multipart/mixed`
//!   bundle, one part per event, bounded by subscribe's `?since=`, `?until=` and `?length=`.
//!
//! These are one-shot reads, not a replacement for the WebSocket subscribe route, which streams
//! history and then live events over one connection.
//!
//! `HEAD` is axum's: a `get` route also answers `HEAD` with the same headers and the body
//! removed. An HTTP `HEAD` response carries no body, so on the range route it cannot carry the
//! per-part headers either; a caller that wants those uses `GET`.
//!
//! Both read this member's own store. A follower that is behind its leader can answer 404 for an
//! event the leader already has.
//!
//! `{group}` is accepted and not checked. This binary runs exactly one group and has no group id
//! to compare against yet; see
//! `issues/issue-019f6760-756b-7ce2-a01d-ffb318da3c2a-multi-group-instantiation-routing.md`.
//!
//! A topic named `subscribe` needs no special handling here. axum's router prefers a literal
//! segment over a parameter at the same position, so once `/events/v1/{group}/subscribe/{topic}`
//! exists it takes `.../subscribe/{x}`, and the range route still serves `.../subscribe` itself.
//! The point lookup for an event in a topic named `subscribe` is the one address that the
//! subscribe route will shadow.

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
        .route("/events/v1/:group/:topic", get(read_range))
        .route("/events/v1/:group/:topic/:id", get(read_one))
}

async fn read_one(
    State(node): State<Arc<EventSorcererNode>>,
    Path((_group, topic, id)): Path<(String, String, String)>,
) -> Result<Response, Rejection> {
    let event = node
        .read_event(&topic, &id)
        .await
        .map_err(|e| internal("events/read_one", e))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("no event {id:?} in topic {topic:?}"),
            )
        })?;
    let headers = stored_headers(&event).map_err(|e| internal("events/read_one", e))?;

    let mut response = Response::new(Body::from(event.body));
    for (name, value) in headers.iter() {
        let (name, value) = header_pair(name, value).map_err(|e| internal("events/read_one", e))?;
        response.headers_mut().append(name, value);
    }
    Ok(response)
}

/// The range route's query string, kept as text so that each bad value gets its own 400 message
/// rather than serde's generic one.
#[derive(Deserialize)]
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
        .map_err(|e| internal("events/read_range", e))?;

    let mut parts = Vec::with_capacity(events.len());
    for event in &events {
        let headers = stored_headers(event).map_err(|e| internal("events/read_range", e))?;
        parts.push(Part::new(headers, event.body.as_slice()));
    }
    let (content_type, body) = bundle::encode_mixed(&parts);

    let mut response = Response::new(Body::from(body));
    let content_type =
        HeaderValue::from_str(&content_type).map_err(|e| internal("events/read_range", e))?;
    response.headers_mut().insert(CONTENT_TYPE, content_type);
    Ok(response)
}

/// Subscribe's bounding parameters: `since` and `length` are non-negative integers, and `until`
/// is either a log index or an RFC 3339 timestamp.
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

/// The part headers that `apply()` stored with the event.
fn stored_headers(event: &StoredEvent) -> anyhow::Result<Headers<'static>> {
    serde_json::from_slice(&event.headers)
        .map_err(|e| anyhow::anyhow!("corrupt headers on stored event {}: {e}", event.id))
}

/// A stored header as an HTTP response header. `from_bytes` rather than `from_str`, so that a
/// value holding non-ASCII text that the decoder kept is passed through instead of refused.
fn header_pair(name: &str, value: &str) -> anyhow::Result<(HeaderName, HeaderValue)> {
    let header_name = HeaderName::from_bytes(name.as_bytes())
        .map_err(|e| anyhow::anyhow!("stored header name {name:?} is not valid in HTTP: {e}"))?;
    let header_value = HeaderValue::from_bytes(value.as_bytes())
        .map_err(|e| anyhow::anyhow!("stored value of header {name} is not valid in HTTP: {e}"))?;
    Ok((header_name, header_value))
}

fn internal(op: &str, e: impl std::fmt::Display) -> Rejection {
    tracing::warn!(operation = op, error = %e, "request failed");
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
}
