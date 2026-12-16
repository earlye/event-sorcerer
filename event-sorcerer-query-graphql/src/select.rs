use graphql_parser::query::{Selection, SelectionSet};
use serde_json::Value;

use crate::{join, kind, warn, QueryError, Warning, MAX_DEPTH};

/// The fields to keep, evaluated in query order (the output object is sorted
/// by key, because `serde_json::Map` does not preserve order). A field with a sub-selection keeps only
/// those fields of the object, or of each element when the value is an array.
#[derive(Debug, Clone)]
pub(crate) struct Fields(Vec<(String, Option<Fields>)>);

pub(crate) fn parse(set: &SelectionSet<String>, depth: usize) -> Result<Fields, QueryError> {
    if depth > MAX_DEPTH {
        return Err(QueryError::TooDeep);
    }
    set.items
        .iter()
        .map(|item| {
            let Selection::Field(field) = item else {
                return Err(QueryError::Invalid("fragments are not supported".into()));
            };
            if field.alias.is_some() || !field.arguments.is_empty() || !field.directives.is_empty()
            {
                return Err(QueryError::Invalid(format!(
                    "field `{}` takes no alias, arguments or directives",
                    field.name
                )));
            }
            let sub = if field.selection_set.items.is_empty() {
                None
            } else {
                Some(parse(&field.selection_set, depth + 1)?)
            };
            Ok((field.name.clone(), sub))
        })
        .collect::<Result<_, _>>()
        .map(Fields)
}

/// Applies the selection to a value. With no selection the value is kept whole.
pub(crate) fn apply(
    fields: Option<&Fields>,
    value: &Value,
    path: &str,
    warnings: &mut Vec<Warning>,
) -> Value {
    let Some(fields) = fields else {
        return value.clone();
    };
    match value {
        Value::Object(object) => Value::Object(
            fields
                .0
                .iter()
                .map(|(name, sub)| {
                    let selected = match object.get(name) {
                        None => Value::Null,
                        Some(child) => apply(sub.as_ref(), child, &join(path, name), warnings),
                    };
                    (name.clone(), selected)
                })
                .collect(),
        ),
        Value::Array(items) => {
            let item_path = format!("{path}[]");
            Value::Array(
                items
                    .iter()
                    .map(|item| apply(Some(fields), item, &item_path, warnings))
                    .collect(),
            )
        }
        Value::Null => Value::Null,
        other => {
            warn(
                warnings,
                path,
                format!("cannot select fields of {}", kind(other)),
            );
            Value::Null
        }
    }
}
