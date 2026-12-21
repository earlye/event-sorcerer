//! A GraphQL-subset query language that filters and selects fields from one
//! JSON entry.
//!
//! A query has one root field, `entries`, with an optional `where:` argument
//! and an optional selection set. [`Query::parse`] takes the text after the
//! root field name (`(where: {status: "open"}) { id name }`), and
//! [`Query::parse_document`] takes a full document
//! (`{ entries(where: {status: "open"}) { id name } }`) restricted to what the
//! short form can express.
//!
//! A condition has three outcomes: true, false or unknown. A missing field
//! under any operator other than `_is_null`, and any type mismatch, is
//! unknown, and `_not` of unknown is unknown. `_and`, `_or` and the array
//! quantifiers follow the usual three-valued rules (false and unknown is
//! false, true or unknown is true). Only true matches at the top level, so
//! `{a: {_not: {_eq: 9}}}` does not match an entry without `a`. A type
//! mismatch never fails evaluation: it makes the condition unknown and adds a
//! [`Warning`] to the returned [`Evaluated`]. An invalid query is rejected
//! with a [`QueryError`] before any entry is seen.
//!
//! The query text is also scanned for a key that repeats within one object
//! literal, such as `{status: "open", status: "closed"}`, which is rejected
//! as invalid because the parser would keep only one of the values.

mod error;
mod filter;
mod parse;
mod select;

pub use error::QueryError;

use serde_json::Value;

/// Query text longer than this many bytes is rejected.
pub const MAX_TEXT_BYTES: usize = 8 * 1024;
/// Where values and selection sets nested deeper than this are rejected.
pub const MAX_DEPTH: usize = 8;
/// A `where` argument with more operators than this is rejected.
pub const MAX_OPERATORS: usize = 64;
/// An `_in` or `_nin` list with more values than this is rejected.
pub const MAX_LIST_VALUES: usize = 1000;

/// One thing in an entry that did not have the type that the query expected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Warning {
    /// The field path, such as `samples[].dx`. Empty for the entry itself.
    pub path: String,
    pub message: String,
}

/// The result of evaluating a query, with the warnings that it produced.
///
/// Warnings are best-effort. `_and`, `_or`, `_some`, `_every` and `_none` stop at the
/// first decisive result, so a mismatch that evaluation never reached is not
/// reported.
#[derive(Debug, Clone, PartialEq)]
pub struct Evaluated<T> {
    pub value: T,
    pub warnings: Vec<Warning>,
}

/// A parsed and validated query.
#[derive(Debug, Clone)]
pub struct Query {
    filter: Option<filter::Pred>,
    selection: Option<select::Fields>,
}

impl Query {
    /// Parses the text that follows the root field name `entries`.
    pub fn parse(text: &str) -> Result<Query, QueryError> {
        parse::check_text(text)?;
        // The newline keeps a trailing `#` comment from swallowing the brace.
        parse::compile(&format!("{{ entries{text}\n}}"))
    }

    /// Parses a full document such as `{ entries(where: ...) { id name } }`.
    pub fn parse_document(document: &str) -> Result<Query, QueryError> {
        parse::check_text(document)?;
        parse::compile(document)
    }

    /// Whether the query has a `where` argument.
    pub fn has_filter(&self) -> bool {
        self.filter.is_some()
    }

    /// Whether the query has a selection set. [`Query::select`] returns the whole entry when it
    /// does not.
    pub fn has_selection(&self) -> bool {
        self.selection.is_some()
    }

    /// Whether the entry satisfies the `where` argument. A query without one
    /// matches every entry.
    pub fn matches(&self, entry: &Value) -> Evaluated<bool> {
        let mut warnings = Vec::new();
        let value = self.filter.as_ref().is_none_or(|filter| {
            filter::eval(filter, Some(entry), "", &mut warnings) == filter::Tri::True
        });
        Evaluated { value, warnings }
    }

    /// The entry reduced to the selected fields. A query without a selection
    /// set returns the whole entry. A selected field that is absent becomes
    /// `null` with no warning. A sub-selection on a scalar becomes `null` with
    /// a warning.
    pub fn select(&self, entry: &Value) -> Evaluated<Value> {
        let mut warnings = Vec::new();
        let value = select::apply(self.selection.as_ref(), entry, "", &mut warnings);
        Evaluated { value, warnings }
    }
}

pub(crate) fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

pub(crate) fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

pub(crate) fn warn(warnings: &mut Vec<Warning>, path: &str, message: String) {
    let warning = Warning {
        path: path.to_owned(),
        message,
    };
    if !warnings.contains(&warning) {
        warnings.push(warning);
    }
}
