//! The seam between the API and an entry query language: filtering a collection and selecting
//! fields from an entry, on `GET /topics/v1/...` and on a WebSocket `subscribe`.
//!
//! The API knows no language. A request's raw query string (what follows `?` in a URL, or the
//! `es-meta-query` header of a `subscribe`) goes to [`QueryLanguage::build_query`] once. It
//! returns no query when the string asks for none, a [`CompiledQuery`], or a [`BadQuery`], which
//! the route answers with a 400 before it evaluates any entry. The language finds and decodes its
//! own parameters: the default language's `q` and `gql` belong to it and not to the API.
//!
//! The API's own parameters (`since`, `until`, `length`, `after`) are reserved. A language must
//! ignore them, and the routes must not reject a parameter only because they do not recognize
//! it, since it may belong to the language.
//!
//! The API does not depend on any one language. The default is [`graphql::GraphqlQueryLanguage`], a thin
//! adapter to the `event-sorcerer-query-graphql` crate behind the `query-graphql` cargo feature
//! (on by default). With the feature off, [`default_query_language`] is [`NoQueryLanguage`], and
//! a fork installs its own language by passing it to
//! [`router_with_query_language`](crate::routes::router_with_query_language). The query crate
//! does not depend on `api`, so a fork never needs to touch it.
//!
//! # What a query sees
//!
//! A query is evaluated against a JSON view of one entry ([`view`]): the entry's envelope headers
//! and, when its body is a JSON object, the body's fields. Names are mapped to GraphQL-legal
//! ones, hyphen to underscore, so `es-event-kind` is `es_event_kind` in a query. Selected output
//! uses the mapped names too.
//!
//! # Warnings
//!
//! A language returns warnings as text, and knows no header name. The API writes each distinct
//! warning as an `es-query-warning` header (percent-encoded) on the HTTP response, or on each
//! WebSocket document that carries an entry. A WebSocket subscription cannot report the warnings
//! of an entry that it does not deliver, because there is no document to carry them.

pub(crate) mod view;

#[cfg(feature = "query-graphql")]
pub mod graphql;

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Headers;
use serde_json::Value;

/// The most distinct warnings that one response or document carries. Further ones are counted in
/// a last header.
pub const MAX_WARNINGS: usize = 32;

/// Why a request's query was refused. The route answers a 400 with this text, and a WebSocket
/// `subscribe` answers an `error` of code `rejected`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadQuery(pub String);

impl fmt::Display for BadQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BadQuery {}

/// A query language: turns a request's raw query string into a [`CompiledQuery`].
pub trait QueryLanguage: Send + Sync {
    /// Reads the parameters that this language owns from `raw_query`, a URL query string such as
    /// `q=%7B%20id%20%7D&since=3`, and compiles them. Returns `Ok(None)` when the string asks for
    /// no filtering or selecting. Must ignore the API's reserved parameters.
    fn build_query(&self, raw_query: &str) -> Result<Option<Arc<dyn CompiledQuery>>, BadQuery>;
}

/// A query, parsed once and evaluated for each entry. `matches` and `select` take the entry as
/// the JSON view of [`view`], with GraphQL-legal names. `filters` and `selects` describe the
/// query alone. Callers call `matches` only when `filters` is true and `select` only when
/// `selects` is true; the result in any other case is unspecified.
pub trait CompiledQuery: Send + Sync {
    /// Whether the query has a filter. A single-entry read refuses one.
    fn filters(&self) -> bool;

    /// Whether the query has a selection, which replaces an entry's body.
    fn selects(&self) -> bool;

    /// Whether the entry matches, and the warnings that evaluating it produced.
    fn matches(&self, entry: &Value) -> (bool, Vec<String>);

    /// The entry reduced to the selected fields, and the warnings that evaluating it produced.
    fn select(&self, entry: &Value) -> (Value, Vec<String>);
}

/// The language of a build without one: no request has a query, so nothing is filtered or
/// selected, and a parameter that another language would own is ignored.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoQueryLanguage;

impl QueryLanguage for NoQueryLanguage {
    fn build_query(&self, _raw_query: &str) -> Result<Option<Arc<dyn CompiledQuery>>, BadQuery> {
        Ok(None)
    }
}

/// The language that `api` installs unless it is given another: the GraphQL-subset language when
/// the `query-graphql` feature is on, and [`NoQueryLanguage`] when it is off.
pub fn default_query_language() -> Arc<dyn QueryLanguage> {
    #[cfg(feature = "query-graphql")]
    {
        Arc::new(graphql::GraphqlQueryLanguage)
    }
    #[cfg(not(feature = "query-graphql"))]
    {
        Arc::new(NoQueryLanguage)
    }
}

/// The distinct warnings of one response or document, in order of first appearance, up to
/// [`MAX_WARNINGS`].
#[derive(Debug, Default)]
pub(crate) struct Warnings {
    seen: BTreeSet<String>,
    kept: Vec<String>,
    dropped: usize,
}

impl Warnings {
    pub(crate) fn extend(&mut self, warnings: impl IntoIterator<Item = String>) {
        for warning in warnings {
            if !self.seen.insert(warning.clone()) {
                continue;
            }
            if self.kept.len() < MAX_WARNINGS {
                self.kept.push(warning);
            } else {
                self.dropped += 1;
            }
        }
    }

    /// The `es-query-warning` values, percent-encoded.
    pub(crate) fn values(&self) -> Vec<String> {
        let mut values: Vec<String> = self
            .kept
            .iter()
            .map(|warning| bundle::percent_encode(warning))
            .collect();
        if self.dropped > 0 {
            values.push(bundle::percent_encode(&format!(
                "{} more warnings are not listed",
                self.dropped
            )));
        }
        values
    }

    /// Appends an `es-query-warning` header to a WebSocket document's headers for each warning.
    pub(crate) fn write_to_headers(&self, headers: &mut Headers) {
        for value in self.values() {
            headers.push(bundle::ES_QUERY_WARNING, value);
        }
    }

    /// Appends an `es-query-warning` header to an HTTP response for each warning.
    pub(crate) fn write_to_response(&self, response: &mut axum::response::Response) {
        for value in self.values() {
            // Percent-encoded text is printable ASCII, which is always a valid header value.
            if let Ok(value) = axum::http::HeaderValue::from_str(&value) {
                response
                    .headers_mut()
                    .append(bundle::ES_QUERY_WARNING, value);
            }
        }
    }
}

/// What a query makes of one entry.
pub(crate) enum Refined {
    /// The entry matches and the query selects nothing: send the entry as it is.
    Unchanged,
    /// The entry matches, and these are its headers and body after selection.
    Replaced(Headers<'static>, Vec<u8>),
    /// The entry does not match.
    Skipped,
}

/// Evaluates `query` on the entry with `headers` and `body`: filters it if the query has a
/// filter, and selects from it if the query has a selection.
pub(crate) fn refine(
    query: &dyn CompiledQuery,
    headers: &Headers,
    body: &[u8],
    warnings: &mut Warnings,
) -> Refined {
    let view = view::entry_view(headers, body, warnings);
    if query.filters() {
        let (matched, found) = query.matches(&view);
        warnings.extend(found);
        if !matched {
            return Refined::Skipped;
        }
    }
    if !query.selects() {
        return Refined::Unchanged;
    }
    let (selected, found) = query.select(&view);
    warnings.extend(found);
    let (headers, body) = replace_body(headers, &selected);
    Refined::Replaced(headers, body)
}

/// Selects from the entry with `headers` and `body`, without filtering. Returns `None`, to leave
/// the entry as it is, when the query has no selection.
pub(crate) fn select_only(
    query: &dyn CompiledQuery,
    headers: &Headers,
    body: &[u8],
    warnings: &mut Warnings,
) -> Option<(Headers<'static>, Vec<u8>)> {
    if !query.selects() {
        return None;
    }
    let view = view::entry_view(headers, body, warnings);
    let (selected, found) = query.select(&view);
    warnings.extend(found);
    Some(replace_body(headers, &selected))
}

/// `headers` with the `Content-Type` of JSON, and `selected` as the body.
fn replace_body(headers: &Headers, selected: &Value) -> (Headers<'static>, Vec<u8>) {
    let mut out = Headers::new();
    for (name, value) in headers.iter() {
        out.push(name.to_string(), value.to_string());
    }
    out.set(bundle::CONTENT_TYPE, "application/json");
    let body = serde_json::to_vec(selected).expect("a JSON value is always serializable");
    (out, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A language for the tests: the filter keeps entries whose `keep` field is `true`, and the
    /// selection keeps only `keep`, and warns about every entry that it evaluates.
    struct Fake {
        filter: bool,
        select: bool,
    }

    impl CompiledQuery for Fake {
        fn filters(&self) -> bool {
            self.filter
        }
        fn selects(&self) -> bool {
            self.select
        }
        fn matches(&self, entry: &Value) -> (bool, Vec<String>) {
            (
                entry["keep"] == Value::Bool(true),
                vec!["evaluated".to_string()],
            )
        }
        fn select(&self, entry: &Value) -> (Value, Vec<String>) {
            (
                serde_json::json!({ "keep": entry["keep"] }),
                vec!["selected".to_string()],
            )
        }
    }

    fn entry(keep: bool) -> (Headers<'static>, Vec<u8>) {
        let mut headers = Headers::new();
        headers.push("es-id", "a");
        headers.push("content-type", "text/plain");
        (headers, format!(r#"{{"keep":{keep},"x":1}}"#).into_bytes())
    }

    #[test]
    fn no_query_language_builds_nothing_from_any_string() {
        let language = NoQueryLanguage;
        assert!(language.build_query("").unwrap().is_none());
        assert!(language
            .build_query("q=anything&since=1")
            .unwrap()
            .is_none());
    }

    #[test]
    fn a_filter_skips_an_entry_that_does_not_match() {
        let query = Fake {
            filter: true,
            select: false,
        };
        let mut warnings = Warnings::default();
        let (headers, body) = entry(false);
        assert!(matches!(
            refine(&query, &headers, &body, &mut warnings),
            Refined::Skipped
        ));
        let (headers, body) = entry(true);
        assert!(matches!(
            refine(&query, &headers, &body, &mut warnings),
            Refined::Unchanged
        ));
        assert_eq!(warnings.values(), vec!["evaluated"]);
    }

    #[test]
    fn a_selection_replaces_the_body_and_the_content_type_and_keeps_the_other_headers() {
        let query = Fake {
            filter: false,
            select: true,
        };
        let mut warnings = Warnings::default();
        let (headers, body) = entry(true);
        let Refined::Replaced(headers, body) = refine(&query, &headers, &body, &mut warnings)
        else {
            panic!("expected a replaced entry");
        };
        assert_eq!(headers.get("es-id"), Some("a"));
        assert_eq!(headers.get("content-type"), Some("application/json"));
        assert_eq!(body, br#"{"keep":true}"#);
        assert_eq!(warnings.values(), vec!["selected"]);
    }

    #[test]
    fn select_only_never_filters() {
        let query = Fake {
            filter: true,
            select: true,
        };
        let mut warnings = Warnings::default();
        let (headers, body) = entry(false);
        let (_, body) = select_only(&query, &headers, &body, &mut warnings).expect("selected");
        assert_eq!(body, br#"{"keep":false}"#);
        let none = Fake {
            filter: true,
            select: false,
        };
        assert!(select_only(&none, &headers, &entry(false).1, &mut warnings).is_none());
    }

    #[test]
    fn warnings_are_distinct_percent_encoded_and_capped() {
        let mut warnings = Warnings::default();
        warnings.extend(["a b".to_string(), "a b".to_string()]);
        assert_eq!(warnings.values(), vec!["a%20b"]);
        warnings.extend((0..MAX_WARNINGS + 3).map(|n| format!("w{n}")));
        let values = warnings.values();
        assert_eq!(values.len(), MAX_WARNINGS + 1);
        assert_eq!(
            values.last().map(String::as_str),
            Some("4%20more%20warnings%20are%20not%20listed")
        );
    }
}
