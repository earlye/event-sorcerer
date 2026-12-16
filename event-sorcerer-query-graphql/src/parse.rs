use graphql_parser::query::{Definition, OperationDefinition, Selection};

use crate::{filter, select, Query, QueryError, MAX_DEPTH, MAX_TEXT_BYTES};

pub(crate) fn check_text(text: &str) -> Result<(), QueryError> {
    if text.len() > MAX_TEXT_BYTES {
        return Err(QueryError::TextTooLong);
    }
    // The parser recurses once per level, so bound the depth before it runs.
    // The exact limits are checked on the parsed query.
    if bracket_depth(text) > 2 * MAX_DEPTH {
        return Err(QueryError::TooDeep);
    }
    Ok(())
}

/// The deepest nesting of `{`, `[` and `(` outside strings and comments.
fn bracket_depth(text: &str) -> usize {
    let bytes = text.as_bytes();
    let (mut depth, mut max, mut i) = (0usize, 0usize, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            b'"' if bytes[i..].starts_with(b"\"\"\"") => {
                i += 3;
                while i < bytes.len() && !bytes[i..].starts_with(b"\"\"\"") {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i += 3;
                continue;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'#' => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'{' | b'[' | b'(' => {
                depth += 1;
                max = max.max(depth);
            }
            b'}' | b']' | b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    max
}

/// Compiles a full document that has exactly one root field, `entries`.
pub(crate) fn compile(document: &str) -> Result<Query, QueryError> {
    let document = graphql_parser::parse_query::<String>(document)
        .map_err(|e| QueryError::Syntax(e.to_string()))?;
    let [Definition::Operation(operation)] = document.definitions.as_slice() else {
        return Err(QueryError::Invalid(
            "expected exactly one query operation".into(),
        ));
    };
    let set = match operation {
        OperationDefinition::SelectionSet(set) => set,
        OperationDefinition::Query(query)
            if query.variable_definitions.is_empty() && query.directives.is_empty() =>
        {
            &query.selection_set
        }
        _ => {
            return Err(QueryError::Invalid(
                "expected a query without variables or directives".into(),
            ))
        }
    };
    let [Selection::Field(root)] = set.items.as_slice() else {
        return Err(QueryError::Invalid(
            "the only root field is `entries`".into(),
        ));
    };
    if root.name != "entries" || root.alias.is_some() || !root.directives.is_empty() {
        return Err(QueryError::Invalid(
            "the only root field is `entries`, without alias or directives".into(),
        ));
    }

    let mut filter = None;
    for (name, value) in &root.arguments {
        if name != "where" || filter.is_some() {
            return Err(QueryError::Invalid(format!(
                "unexpected or repeated argument `{name}`"
            )));
        }
        filter = Some(filter::parse(value)?);
    }
    let selection = if root.selection_set.items.is_empty() {
        None
    } else {
        Some(select::parse(&root.selection_set, 1)?)
    };
    Ok(Query { filter, selection })
}
