//! The default query language: a thin adapter from [`QueryLanguage`] to the
//! `event-sorcerer-query-graphql` crate. It owns two parameters:
//!
//! - `q`, the text that follows the root field `entries`: `(where: {status: "open"}) { id name }`,
//!   `{ id name }` or `(where: {status: "open"})`.
//! - `gql`, a full document: `{ entries(where: {status: "open"}) { id name } }`.
//!
//! Giving both, or either one twice, is a bad query. Every other parameter, the API's `since`,
//! `until`, `length` and `after` included, is ignored. A request with neither has no query.

use std::sync::Arc;

use event_sorcerer_query_graphql::Evaluated;
use event_sorcerer_query_graphql::Query;
use event_sorcerer_query_graphql::Warning;
use serde_json::Value;
use url::form_urlencoded;

use super::BadQuery;
use super::CompiledQuery;
use super::QueryLanguage;

/// The parameter that holds the text after the root field.
pub const SHORT_PARAM: &str = "q";
/// The parameter that holds a full document.
pub const DOCUMENT_PARAM: &str = "gql";

#[derive(Debug, Clone, Copy, Default)]
pub struct GraphqlQueryLanguage;

impl QueryLanguage for GraphqlQueryLanguage {
    fn build_query(&self, raw_query: &str) -> Result<Option<Arc<dyn CompiledQuery>>, BadQuery> {
        let mut short = None;
        let mut document = None;
        for (name, value) in form_urlencoded::parse(raw_query.as_bytes()) {
            let slot = match &*name {
                SHORT_PARAM => &mut short,
                DOCUMENT_PARAM => &mut document,
                _ => continue,
            };
            if slot.replace(value.into_owned()).is_some() {
                return Err(BadQuery(format!("{name} is given more than once")));
            }
        }
        let query = match (short, document) {
            (None, None) => return Ok(None),
            (Some(_), Some(_)) => {
                return Err(BadQuery(format!(
                    "{SHORT_PARAM} and {DOCUMENT_PARAM} are two forms of one query; give only one"
                )))
            }
            (Some(text), None) => Query::parse(&text),
            (None, Some(text)) => Query::parse_document(&text),
        }
        .map_err(|e| BadQuery(e.to_string()))?;
        Ok(Some(Arc::new(Compiled(query))))
    }
}

struct Compiled(Query);

fn lines(warnings: Vec<Warning>) -> Vec<String> {
    warnings
        .into_iter()
        .map(|warning| {
            if warning.path.is_empty() {
                warning.message
            } else {
                format!("{}: {}", warning.path, warning.message)
            }
        })
        .collect()
}

impl CompiledQuery for Compiled {
    fn filters(&self) -> bool {
        self.0.has_filter()
    }

    fn selects(&self) -> bool {
        self.0.has_selection()
    }

    fn matches(&self, entry: &Value) -> (bool, Vec<String>) {
        let Evaluated { value, warnings } = self.0.matches(entry);
        (value, lines(warnings))
    }

    fn select(&self, entry: &Value) -> (Value, Vec<String>) {
        let Evaluated { value, warnings } = self.0.select(entry);
        (value, lines(warnings))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn build(raw: &str) -> Result<Option<Arc<dyn CompiledQuery>>, BadQuery> {
        GraphqlQueryLanguage.build_query(raw)
    }

    #[test]
    fn a_string_without_q_or_gql_has_no_query() {
        assert!(build("").unwrap().is_none());
        assert!(build("since=1&until=2&length=3&after=x&other=y")
            .unwrap()
            .is_none());
    }

    #[test]
    fn q_is_the_text_after_the_root_field_and_is_percent_decoded() {
        let query =
            build("since=1&q=%28where%3A%20%7Bstatus%3A%20%22open%22%7D%29%20%7B%20id%20%7D")
                .unwrap()
                .expect("a query");
        assert!(query.filters() && query.selects());
        assert!(query.matches(&json!({"status": "open"})).0);
        assert!(!query.matches(&json!({"status": "closed"})).0);
        assert_eq!(
            query.select(&json!({"id": 1, "status": "open"})).0,
            json!({"id": 1})
        );
    }

    #[test]
    fn gql_is_a_full_document() {
        let query = build("gql=%7B%20entries%28where%3A%20%7Bn%3A%201%7D%29%20%7D")
            .unwrap()
            .expect("a query");
        assert!(query.filters() && !query.selects());
        assert!(query.matches(&json!({"n": 1})).0);
    }

    #[test]
    fn a_selection_only_query_does_not_filter() {
        let query = build("q=%7B%20id%20%7D").unwrap().expect("a query");
        assert!(!query.filters() && query.selects());
    }

    #[test]
    fn a_type_mismatch_is_a_warning_with_its_path() {
        let query = build("q=%28where%3A%20%7Bn%3A%20%7B_gt%3A%202%7D%7D%29")
            .unwrap()
            .expect("a query");
        let (matched, warnings) = query.matches(&json!({"n": "text"}));
        assert!(!matched);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].starts_with("n: "), "{warnings:?}");
    }

    #[test]
    fn both_forms_or_a_repeated_parameter_is_a_bad_query() {
        for raw in ["q=%7Bid%7D&gql=%7Bentries%7D", "q=%7Bid%7D&q=%7Bid%7D"] {
            assert!(build(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn a_syntax_error_is_a_bad_query_that_says_why() {
        let Err(error) = build("q=%28where%3A") else {
            panic!("expected a bad query");
        };
        assert!(!error.0.is_empty());
    }
}
