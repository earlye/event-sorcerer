//! Plain-HTTP topic reads: one event by id, the events that link to it, or a bounded page of one
//! topic.
//!
//! Reads live under `/topics/v1`, while writes stay group-scoped (`POST /events/v1/{group}`),
//! because one bundle can span topics. See
//! `docs/adr/0010-topics-and-projection-types-are-one-concept.md`.
//!
//! - `GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}` returns one event as its envelope: the
//!   stored part's `es-*` headers (and its own `Content-Type`, if it had one) as response
//!   headers, and its raw payload as the body. 404 when the topic does not hold that id, whether
//!   it was never published, has expired or has been evicted. An event past its `delete_after`
//!   is still returned until a TTL chunk turns it into a tombstone or removes it, and a
//!   tombstone is never returned (ADR 0023).
//! - `GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}/links` returns the events that link to
//!   that event, under any link key, as a `multipart/mixed` bundle in position order. It returns
//!   one part per link to that event: a source that links under two keys appears twice, once with
//!   each `es-link-key`. That header carries the key the part matched under, percent-encoded
//!   since a link key is free text. `.../links/{key}` returns only those that link under
//!   `{key}`. Both answer 404 as the point lookup does when the topic does not hold `{id}`, and
//!   an empty bundle when it does but nothing links to it. The linking events may be in any
//!   topic.
//! - `GET`/`HEAD /topics/v1/{group}/{topic}` returns the events in a range as a `multipart/mixed`
//!   bundle, one part per event, bounded by the `?since=`, `?until=` and `?length=` query
//!   parameters. A bad value for one of them is a 400. A parameter that this route does not
//!   know is not rejected, because the query language may own it (see below).
//!
//! Each part carries the same envelope headers as a point lookup, except that a point lookup
//! leaves out a header name that HTTP rejects (see `envelope_response`). A part inside a wrapped
//! bundle may have been published with other headers as well (Gate 1 accepts any token), and
//! those are left out: on a point lookup they would become HTTP response headers, where a
//! publisher could set `content-length`, `set-cookie` and the like on this server's responses.
//!
//! A topic that the registry lists as a projection type is read as rows instead of events:
//!
//! - `GET /topics/v1/{group}/{topic}` returns its rows in `es-id` order, as a `multipart/mixed`
//!   bundle. `?after={id}` starts after that id, and `?length=` caps the count. `since` and
//!   `until` are a 400, because a row has no log position.
//! - `GET /topics/v1/{group}/{topic}/entry/{id}` returns one row as its envelope, as a point
//!   lookup of an event does, or 404 when there is no such row or the row was deleted. `{id}`
//!   need not be a UUID: the registry's own rows use topic names as ids.
//!
//! A `projection-entry.deleted` leaves a tombstone, which keeps the delete's `es-source-index` so
//! that a stale upsert after it is refused (`event_sorcerer_sdk::storage::projection`). Neither
//! read returns a tombstone: a collection read leaves it out, and it does not count towards
//! `length`, and `after` may name one.
//! - `GET /topics/v1/{group}/{topic}/entry/{id}/links` is a 404: a projection write stores no
//!   link edges (ADR 0010 decision 2).
//!
//! Each row is shaped like the `projection-entry.upserted` that wrote it: `es-id`, `es-topic`,
//! `es-event-kind: projection-entry.upserted` and `es-source-index`, then the stored envelope
//! headers, then the stored body (`upserted_part`). The registry's rows, `es.topics`, are written
//! by the topic control events rather than by an upsert, and are shaped the same way. `after` on
//! an ordinary topic is a 400.
//!
//! These are one-shot reads. A client that wants history followed by live events subscribes on
//! the WebSocket (`super::ws`), which takes the same `since`, `until` and `length` bounds.
//!
//! # Filtering and selecting
//!
//! Every route here that returns an entry (`entry/{id}` and the two collection reads) passes the
//! request's raw query string to the installed query language (`crate::query`), which compiles
//! it. A query that the language refuses is a 400 before any entry is read. The links routes
//! take no query.
//!
//! - A collection read keeps the entries that match the filter, and replaces each one's body with
//!   the selection, as JSON with `Content-Type: application/json`. `length` and `after` bound
//!   what is read, and the filter then removes entries from that, so a filtered page can hold
//!   fewer than `length` entries and an empty page does not mean the end.
//! - A read of one entry applies the selection only. A filter on it is a 400.
//! - Each distinct warning from evaluating the entries is an `es-query-warning` header on the
//!   response.
//!
//! `HEAD` is axum's: a `get` route also answers `HEAD` with the same headers and the body
//! removed. vision.md#api-surface-routes describes a range `HEAD` as returning headers-only
//! parts, but an HTTP `HEAD` response carries no body, so this route returns only the `GET`
//! response's own headers. A caller that wants each part's headers uses `GET`.
//!
//! All of them read this member's own store. By default that is all they do, so a follower that
//! is behind its leader can answer 404 for an event the leader already has.
//!
//! # Read modes
//!
//! The `es-read-mode` request header asks for more: `local` (the default), `near-linear-redirect`,
//! `linear-redirect` or `linear-catchup` (`event_sorcerer_wire::read::ReadMode`,
//! `docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`). In every mode but
//! `local`, the member checks the leader, and waits to catch up, before it reads anything, with
//! two exceptions for a follower: in `linear-redirect` it redirects at once, and in
//! `near-linear-redirect` it redirects rather than wait when it is behind. A redirect is a 307
//! whose `Location` is the same path and query on the leader. A follower that knows of no other
//! member that leads cannot redirect, and answers 503.
//!
//! When the leader check fails, because no leader is known or no quorum answers, the answer in
//! `linear-catchup` is a 503. In the two redirect modes it is a 307 if another member is known to
//! lead, and otherwise a 503. A member that waits and does not catch up within
//! `es-read-catchup-timeout` (an ISO 8601 duration from `PT1S` to `PT120S`, `PT5S` by default)
//! answers 503. No mode but `local` ever falls back to a local answer. A bad value in one of the
//! headers is a 400.
//!
//! These modes promise linearizability for writes through consensus only. A follower can lack a
//! bypassed row in any mode.
//!
//! `{group}` picks the group's own node, and an id this instance does not run is a 404.
//!
//! A topic's sub-resources (`entry/{id}` and `entry/{id}/links`) have fixed names that come after
//! the topic segment, so no topic name or event id can take their address: a topic named `entry`
//! is read like any other.

use axum::body::Body;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::RawQuery;
use axum::http::header::LOCATION;
use axum::http::HeaderMap;
use axum::http::HeaderName;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::Extension;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::read::ReadOptions;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::event_store::EventRange;
use event_sorcerer_sdk::storage::event_store::Until;
use event_sorcerer_sdk::storage::projection::ProjectionRow;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::topic::ProjectionType;
use event_sorcerer_sdk::topic::PROJECTION_ENTRY_UPSERTED;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk::ReadRefusal;
use serde::Deserialize;

use crate::query::refine;
use crate::query::select_only;
use crate::query::CompiledQuery;
use crate::query::QueryLanguage;
use crate::query::Refined;
use crate::query::Warnings;

use std::sync::Arc;

use super::admin::leader_url;
use super::mixed_response;
use super::GroupNode;
use super::Groups;

type Rejection = (StatusCode, String);

/// Why a read was not answered: an error status with its reason, or a redirect to the leader.
enum Refusal {
    Status(Rejection),
    Redirect { location: String, why: String },
}

impl From<Rejection> for Refusal {
    fn from(rejection: Rejection) -> Refusal {
        Refusal::Status(rejection)
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        match self {
            Refusal::Status(rejection) => rejection.into_response(),
            Refusal::Redirect { location, why } => {
                (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, location)], why).into_response()
            }
        }
    }
}

pub fn router(query_language: Arc<dyn QueryLanguage>) -> Router<Groups> {
    Router::new()
        .route("/topics/v1/:group/:topic", get(read_range))
        .route("/topics/v1/:group/:topic/entry/:id", get(read_one))
        .route("/topics/v1/:group/:topic/entry/:id/links", get(read_links))
        .route(
            "/topics/v1/:group/:topic/entry/:id/links/:key",
            get(read_links_under_key),
        )
        .layer(Extension(query_language))
}

/// Compiles the request's query, or answers a 400 before any entry is read. Nothing is returned
/// when the request has no query.
fn build_query(
    language: &dyn QueryLanguage,
    raw_query: Option<&str>,
) -> Result<Option<Arc<dyn CompiledQuery>>, Rejection> {
    language
        .build_query(raw_query.unwrap_or_default())
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("bad query: {e}")))
}

/// Does what the request's read headers ask for, before anything is read: returns once this
/// member may answer, or else the response that refuses the request. See the module doc.
async fn prepare_read(
    node: &EventSorcererNode,
    headers: &HeaderMap,
    uri: &Uri,
) -> Result<(), Refusal> {
    let options = read_options(headers).map_err(|why| (StatusCode::BAD_REQUEST, why))?;
    let refusal = node
        .prepare_read(options.mode, options.catchup_timeout)
        .await;
    let (why, location) = match refusal {
        Ok(()) => return Ok(()),
        Err(ReadRefusal::Unavailable(why)) => (why, None),
        Err(ReadRefusal::Redirect(leader)) => {
            let route = uri.path_and_query().map_or(uri.path(), |at| at.as_str());
            (
                "this read is answered by the leader".to_string(),
                leader_url(&leader, route),
            )
        }
    };
    tracing::info!(
        group = %node.group_id,
        path = uri.path(),
        mode = options.mode.as_str(),
        location = location.as_ref().map(tracing::field::display),
        why,
        "read not served here"
    );
    Err(match location {
        Some(url) => Refusal::Redirect {
            location: url.to_string(),
            why,
        },
        None => (StatusCode::SERVICE_UNAVAILABLE, why).into(),
    })
}

fn read_options(headers: &HeaderMap) -> Result<ReadOptions, String> {
    let get = |name: &str| {
        headers
            .get(name)
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| format!("{name} is not valid ASCII"))
            })
            .transpose()
    };
    ReadOptions::parse(
        get(bundle::ES_READ_MODE)?,
        get(bundle::ES_READ_IDLE_CHECK)?,
        get(bundle::ES_READ_CATCHUP_TIMEOUT)?,
    )
}

async fn read_one(
    GroupNode(node): GroupNode,
    Extension(language): Extension<Arc<dyn QueryLanguage>>,
    RawQuery(raw_query): RawQuery,
    Path((_group, topic, id)): Path<(String, String, String)>,
    uri: Uri,
    request_headers: HeaderMap,
) -> Result<Response, Refusal> {
    const OP: &str = "topics/read_one";
    let query = build_query(&*language, raw_query.as_deref())?;
    if query.as_ref().is_some_and(|query| query.filters()) {
        return Err((
            StatusCode::BAD_REQUEST,
            "bad query: a read of one entry takes a selection only; a filter has nothing to \
             choose between"
                .to_string(),
        )
            .into());
    }
    prepare_read(&node, &request_headers, &uri).await?;
    let mut warnings = Warnings::default();
    let projection_type = node
        .projection_type_of(&topic)
        .await
        .map_err(|e| internal(OP, &topic, e))?;
    let mut response = if let Some(projection_type) = projection_type {
        let row = node
            .read_projection_row(&projection_type, &id)
            .await
            .map_err(|e| internal(OP, &topic, e))?
            .ok_or_else(|| not_found(&topic, &id))?;
        let part = upserted_part(&projection_type, &row).map_err(|e| internal(OP, &topic, e))?;
        let (headers, body) = selected(
            query.as_deref(),
            part.headers,
            part.body.into_owned(),
            &mut warnings,
        );
        envelope_response(&row.id, headers, body).map_err(|e| internal(OP, &topic, e))?
    } else {
        let event = node
            .read_event(&topic, &id)
            .await
            .map_err(|e| internal(OP, &topic, e))?
            .ok_or_else(|| not_found(&topic, &id))?;
        let headers = envelope_headers(&event).map_err(|e| internal(OP, &topic, e))?;
        let (headers, body) = selected(query.as_deref(), headers, event.body, &mut warnings);
        envelope_response(&event.id, headers, body).map_err(|e| internal(OP, &topic, e))?
    };
    warnings.write_to_response(&mut response);
    Ok(response)
}

/// The entry after the query's selection, or as it is when there is none.
fn selected<'h>(
    query: Option<&dyn CompiledQuery>,
    headers: Headers<'h>,
    body: Vec<u8>,
    warnings: &mut Warnings,
) -> (Headers<'h>, Vec<u8>) {
    match query.and_then(|query| select_only(query, &headers, &body, warnings)) {
        Some(replaced) => replaced,
        None => (headers, body),
    }
}

/// The parts that match the query, each after its selection. Without a query, all of them as
/// they are.
fn refine_parts<'p>(
    query: Option<&dyn CompiledQuery>,
    parts: Vec<Part<'p>>,
    warnings: &mut Warnings,
) -> Vec<Part<'p>> {
    let Some(query) = query else {
        return parts;
    };
    parts
        .into_iter()
        .filter_map(
            |part| match refine(query, &part.headers, &part.body, warnings) {
                Refined::Unchanged => Some(part),
                Refined::Replaced(headers, body) => Some(Part::new(headers, body)),
                Refined::Skipped => None,
            },
        )
        .collect()
}

async fn read_links(
    GroupNode(node): GroupNode,
    Path((_group, topic, id)): Path<(String, String, String)>,
    uri: Uri,
    request_headers: HeaderMap,
) -> Result<Response, Refusal> {
    prepare_read(&node, &request_headers, &uri).await?;
    Ok(links_response(&node, &topic, &id, None).await?)
}

async fn read_links_under_key(
    GroupNode(node): GroupNode,
    Path((_group, topic, id, key)): Path<(String, String, String, String)>,
    uri: Uri,
    request_headers: HeaderMap,
) -> Result<Response, Refusal> {
    prepare_read(&node, &request_headers, &uri).await?;
    Ok(links_response(&node, &topic, &id, Some(&key)).await?)
}

/// The events that link to `id`, each part carrying the key it matched under.
async fn links_response(
    node: &EventSorcererNode,
    topic: &str,
    id: &str,
    link_key: Option<&str>,
) -> Result<Response, Rejection> {
    let projection_type = node
        .projection_type_of(topic)
        .await
        .map_err(|e| internal("topics/read_links", topic, e))?;
    if projection_type.is_some() {
        return Err((
            StatusCode::NOT_FOUND,
            format!("topic {topic:?} is a projection type, whose rows have no links"),
        ));
    }
    let links = node
        .links_to(topic, id, link_key)
        .await
        .map_err(|e| internal("topics/read_links", topic, e))?
        .ok_or_else(|| not_found(topic, id))?;
    let parts = links
        .iter()
        .map(|link| {
            let mut part = event_part(&link.source)?;
            part.headers
                .set(bundle::ES_LINK_KEY, bundle::percent_encode(&link.key));
            Ok(part)
        })
        .collect::<anyhow::Result<Vec<_>>>()
        .map_err(|e| internal("topics/read_links", topic, e))?;
    mixed_response(&parts).map_err(|e| internal("topics/read_links", topic, e))
}

fn not_found(topic: &str, id: &str) -> Rejection {
    (
        StatusCode::NOT_FOUND,
        format!("no entry {id:?} in topic {topic:?}"),
    )
}

/// One entry as an HTTP response: its envelope headers as response headers, its payload as the
/// body.
///
/// Gate 1 accepts some header names that HTTP does not, such as `es-x(y)`. Such a header is
/// omitted, with a warning, rather than failing every lookup of the entry; the range route,
/// which writes names into the body as text, still returns it.
fn envelope_response(id: &str, headers: Headers, body: Vec<u8>) -> anyhow::Result<Response> {
    let mut response = Response::new(Body::from(body));
    for (name, value) in headers.iter() {
        let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
            tracing::warn!(
                entry = id,
                header = name,
                "stored header name is not valid in HTTP; omitted from the point lookup"
            );
            continue;
        };
        let header_value = HeaderValue::from_str(value).map_err(|e| {
            anyhow::anyhow!("stored entry {id}: value of header {name} is not valid in HTTP: {e}")
        })?;
        response.headers_mut().append(header_name, header_value);
    }
    Ok(response)
}

/// The range route's query string, kept as text so that each bad value gets its own 400 message
/// rather than serde's generic one. A WebSocket `subscribe` fills it from its `es-meta-since`,
/// `es-meta-until` and `es-meta-length` headers.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RangeQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub length: Option<String>,
}

/// The collection route's own parameters: [`RangeQuery`]'s bounds for an ordinary topic, or
/// `after` and `length` for a projection type. Other parameters are not rejected, because the
/// query language may own them (`crate::query`).
#[derive(Deserialize)]
struct CollectionQuery {
    since: Option<String>,
    until: Option<String>,
    length: Option<String>,
    after: Option<String>,
}

async fn read_range(
    GroupNode(node): GroupNode,
    Extension(language): Extension<Arc<dyn QueryLanguage>>,
    RawQuery(raw_query): RawQuery,
    Path((_group, topic)): Path<(String, String)>,
    Query(query): Query<CollectionQuery>,
    uri: Uri,
    request_headers: HeaderMap,
) -> Result<Response, Refusal> {
    const OP: &str = "topics/read_range";
    let bad_request = |e: String| (StatusCode::BAD_REQUEST, e);
    let compiled = build_query(&*language, raw_query.as_deref())?;
    let compiled = compiled.as_deref();
    prepare_read(&node, &request_headers, &uri).await?;
    let mut warnings = Warnings::default();
    let projection_type = node
        .projection_type_of(&topic)
        .await
        .map_err(|e| internal(OP, &topic, e))?;
    if let Some(projection_type) = projection_type {
        if query.since.is_some() || query.until.is_some() {
            return Err(bad_request(format!(
                "topic {topic:?} is a projection type, whose rows are paged with after and \
                 length, not since and until"
            ))
            .into());
        }
        let length = query
            .length
            .as_deref()
            .map(|v| parse_count("length", v))
            .transpose()
            .map_err(bad_request)?;
        let rows = node
            .read_projection_page(
                &projection_type,
                query.after.as_deref(),
                length.unwrap_or(u64::MAX),
            )
            .await
            .map_err(|e| internal(OP, &topic, e))?;
        let parts = rows
            .iter()
            .map(|row| upserted_part(&projection_type, row))
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(|e| internal(OP, &topic, e))?;
        let parts = refine_parts(compiled, parts, &mut warnings);
        let mut response = mixed_response(&parts).map_err(|e| internal(OP, &topic, e))?;
        warnings.write_to_response(&mut response);
        return Ok(response);
    }

    if query.after.is_some() {
        return Err(bad_request(format!(
            "after pages the rows of a projection type, and topic {topic:?} is not one"
        ))
        .into());
    }
    let range = parse_range(&RangeQuery {
        since: query.since,
        until: query.until,
        length: query.length,
    })
    .map_err(bad_request)?;
    let events = node
        .read_range(&topic, &range)
        .await
        .map_err(|e| internal(OP, &topic, e))?;
    let parts = events
        .iter()
        .map(event_part)
        .collect::<anyhow::Result<Vec<_>>>()
        .map_err(|e| internal(OP, &topic, e))?;
    let parts = refine_parts(compiled, parts, &mut warnings);
    let mut response = mixed_response(&parts).map_err(|e| internal(OP, &topic, e))?;
    warnings.write_to_response(&mut response);
    Ok(response)
}

/// One event as a part of a `multipart/mixed` response: its envelope headers and its payload.
fn event_part(event: &StoredEvent) -> anyhow::Result<Part<'_>> {
    Ok(Part::new(envelope_headers(event)?, event.body.as_slice()))
}

/// The range parameters: `since` and `length` are non-negative integers, and `until` is either a
/// log index or an RFC 3339 timestamp.
pub(super) fn parse_range(query: &RangeQuery) -> Result<EventRange, String> {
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

pub(super) fn parse_count(name: &str, value: &str) -> Result<u64, String> {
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
pub(super) fn envelope_headers(event: &StoredEvent) -> anyhow::Result<Headers<'static>> {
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

/// The headers that every projection entry starts with:
/// [`event_sorcerer_sdk::topic::REBUILT_HEADERS`].
pub(super) fn projection_entry_headers(
    projection_type: &ProjectionType,
    kind: &'static str,
    id: &str,
    source_index: u64,
) -> Headers<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_ID, id.to_string());
    headers.push(bundle::ES_TOPIC, projection_type.name().to_string());
    headers.push(bundle::ES_EVENT_KIND, kind);
    headers.push(bundle::ES_SOURCE_INDEX, source_index.to_string());
    headers
}

/// A projection row as a part shaped like the `projection-entry.upserted` that wrote it: the
/// [`projection_entry_headers`], then the stored envelope headers, then the stored body.
pub(super) fn upserted_part<'r>(
    projection_type: &ProjectionType,
    row: &'r ProjectionRow,
) -> anyhow::Result<Part<'r>> {
    let mut headers = projection_entry_headers(
        projection_type,
        PROJECTION_ENTRY_UPSERTED,
        &row.id,
        row.source_index,
    );
    let stored: Headers<'static> = serde_json::from_slice(&row.headers).map_err(|e| {
        anyhow::anyhow!(
            "corrupt headers on row {} of {projection_type}: {e}",
            row.id
        )
    })?;
    for (name, value) in stored.iter() {
        if is_envelope_header(name) {
            headers.push(name.to_string(), value.to_string());
        }
    }
    Ok(Part::new(headers, row.body.as_slice()))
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

    /// A stored row leaves out [`event_sorcerer_sdk::topic::REBUILT_HEADERS`], so every read
    /// must write those headers again, and only those.
    #[test]
    fn a_read_rebuilds_exactly_the_headers_that_a_row_leaves_out() {
        let projection_type = ProjectionType::new("widgets").expect("name");
        let headers =
            projection_entry_headers(&projection_type, PROJECTION_ENTRY_UPSERTED, "id", 1);
        let names: Vec<&str> = headers.iter().map(|(name, _)| name).collect();
        assert_eq!(names, event_sorcerer_sdk::topic::REBUILT_HEADERS);
    }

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
