use std::cmp::Ordering;
use std::collections::BTreeMap;

use graphql_parser::query::Value as Gql;
use serde_json::Value;

use crate::{join, kind, warn, QueryError, Warning, MAX_DEPTH, MAX_LIST_VALUES, MAX_OPERATORS};

/// A condition on one value, where `None` stands for a missing field.
#[derive(Debug, Clone)]
pub(crate) enum Pred {
    Cmp(Cmp, Value),
    In(Vec<Value>),
    Nin(Vec<Value>),
    IsNull(bool),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
    /// A condition on a field of an object.
    Field(String, Box<Pred>),
    Quantify(Quantifier, Box<Pred>),
    Size(Box<Pred>),
    Aggregate(Aggregate, Box<Pred>),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Cmp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Quantifier {
    Some,
    Every,
    None,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Aggregate {
    Max,
    Min,
    Sum,
    Avg,
}

pub(crate) fn parse(value: &Gql<String>) -> Result<Pred, QueryError> {
    let Gql::Object(object) = value else {
        return Err(QueryError::Invalid("where must be an object".into()));
    };
    if depth(value) > MAX_DEPTH {
        return Err(QueryError::TooDeep);
    }
    let mut operators = 0;
    parse_object(object, &mut operators)
}

fn depth(value: &Gql<String>) -> usize {
    match value {
        Gql::List(items) => 1 + items.iter().map(depth).max().unwrap_or(0),
        Gql::Object(object) => 1 + object.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn parse_object(
    object: &BTreeMap<String, Gql<String>>,
    operators: &mut usize,
) -> Result<Pred, QueryError> {
    let mut preds = Vec::new();
    for (key, value) in object {
        if !key.starts_with('_') {
            preds.push(Pred::Field(
                key.clone(),
                Box::new(parse_field(value, operators)?),
            ));
            continue;
        }
        *operators += 1;
        if *operators > MAX_OPERATORS {
            return Err(QueryError::TooManyOperators);
        }
        preds.push(match key.as_str() {
            "_eq" => Pred::Cmp(Cmp::Eq, constant(value)?),
            "_neq" => Pred::Cmp(Cmp::Neq, constant(value)?),
            "_gt" => Pred::Cmp(Cmp::Gt, constant(value)?),
            "_gte" => Pred::Cmp(Cmp::Gte, constant(value)?),
            "_lt" => Pred::Cmp(Cmp::Lt, constant(value)?),
            "_lte" => Pred::Cmp(Cmp::Lte, constant(value)?),
            "_in" => Pred::In(constants(key, value)?),
            "_nin" => Pred::Nin(constants(key, value)?),
            "_is_null" => match value {
                Gql::Boolean(b) => Pred::IsNull(*b),
                _ => return Err(QueryError::Invalid("_is_null takes true or false".into())),
            },
            "_and" => Pred::And(objects(key, value, operators)?),
            "_or" => Pred::Or(objects(key, value, operators)?),
            "_not" => Pred::Not(Box::new(nested(key, value, operators)?)),
            "_some" => Pred::Quantify(Quantifier::Some, Box::new(nested(key, value, operators)?)),
            "_every" => Pred::Quantify(Quantifier::Every, Box::new(nested(key, value, operators)?)),
            "_none" => Pred::Quantify(Quantifier::None, Box::new(nested(key, value, operators)?)),
            "_size" => Pred::Size(Box::new(nested(key, value, operators)?)),
            "_max" => Pred::Aggregate(Aggregate::Max, Box::new(nested(key, value, operators)?)),
            "_min" => Pred::Aggregate(Aggregate::Min, Box::new(nested(key, value, operators)?)),
            "_sum" => Pred::Aggregate(Aggregate::Sum, Box::new(nested(key, value, operators)?)),
            "_avg" => Pred::Aggregate(Aggregate::Avg, Box::new(nested(key, value, operators)?)),
            _ => return Err(QueryError::UnknownOperator(key.clone())),
        });
    }
    Ok(Pred::And(preds))
}

/// The value of a field key: an object of operators and nested fields, or a
/// bare constant that means `_eq`.
fn parse_field(value: &Gql<String>, operators: &mut usize) -> Result<Pred, QueryError> {
    match value {
        Gql::Object(object) => parse_object(object, operators),
        other => Ok(Pred::Cmp(Cmp::Eq, constant(other)?)),
    }
}

fn nested(key: &str, value: &Gql<String>, operators: &mut usize) -> Result<Pred, QueryError> {
    match value {
        Gql::Object(object) => parse_object(object, operators),
        _ => Err(QueryError::Invalid(format!("{key} takes an object"))),
    }
}

fn objects(key: &str, value: &Gql<String>, operators: &mut usize) -> Result<Vec<Pred>, QueryError> {
    let Gql::List(items) = value else {
        return Err(QueryError::Invalid(format!(
            "{key} takes a list of objects"
        )));
    };
    items
        .iter()
        .map(|item| nested(key, item, operators))
        .collect()
}

fn constants(key: &str, value: &Gql<String>) -> Result<Vec<Value>, QueryError> {
    let Gql::List(items) = value else {
        return Err(QueryError::Invalid(format!("{key} takes a list")));
    };
    if items.len() > MAX_LIST_VALUES {
        return Err(QueryError::TooManyListValues);
    }
    items.iter().map(constant).collect()
}

/// A string, number or boolean. `null` is tested with `_is_null`.
fn constant(value: &Gql<String>) -> Result<Value, QueryError> {
    match value {
        Gql::String(s) => Ok(Value::String(s.clone())),
        Gql::Boolean(b) => Ok(Value::Bool(*b)),
        Gql::Int(n) => n
            .as_i64()
            .map(Value::from)
            .ok_or_else(|| QueryError::Invalid("integer is out of range".into())),
        Gql::Float(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .ok_or_else(|| QueryError::Invalid("number is not finite".into())),
        Gql::Null => Err(QueryError::Invalid("use _is_null to test for null".into())),
        _ => Err(QueryError::Invalid(
            "expected a string, number or boolean".into(),
        )),
    }
}

pub(crate) fn eval(
    pred: &Pred,
    value: Option<&Value>,
    path: &str,
    warnings: &mut Vec<Warning>,
) -> bool {
    // A missing field counts as null.
    let value = value.filter(|v| !v.is_null());
    match pred {
        Pred::IsNull(expected) => value.is_none() == *expected,
        Pred::And(preds) => preds.iter().all(|p| eval(p, value, path, warnings)),
        Pred::Or(preds) => preds.iter().any(|p| eval(p, value, path, warnings)),
        Pred::Not(inner) => !eval(inner, value, path, warnings),
        Pred::Field(name, inner) => match value {
            None => eval(inner, None, &join(path, name), warnings),
            Some(Value::Object(object)) => {
                eval(inner, object.get(name), &join(path, name), warnings)
            }
            Some(other) => {
                warn(
                    warnings,
                    path,
                    format!("cannot read field `{name}` of {}", kind(other)),
                );
                false
            }
        },
        // Every remaining condition fails on a missing or null value.
        _ => value.is_some_and(|value| eval_present(pred, value, path, warnings)),
    }
}

fn eval_present(pred: &Pred, value: &Value, path: &str, warnings: &mut Vec<Warning>) -> bool {
    match pred {
        Pred::Cmp(op, expected) => match value.ordering(expected) {
            Some(ordering) => op.test(ordering),
            None => mismatch(warnings, path, value, expected),
        },
        Pred::In(candidates) | Pred::Nin(candidates) => {
            if !candidates.is_empty() && candidates.iter().all(|c| kind(c) != kind(value)) {
                return mismatch(warnings, path, value, &candidates[0]);
            }
            let found = candidates
                .iter()
                .any(|c| value.ordering(c) == Some(Ordering::Equal));
            found == matches!(pred, Pred::In(_))
        }
        Pred::Quantify(quantifier, inner) => {
            let Some(items) = array(value, path, warnings) else {
                return false;
            };
            let item_path = format!("{path}[]");
            let mut test = |item| eval(inner, Some(item), &item_path, warnings);
            match quantifier {
                Quantifier::Some => items.iter().any(&mut test),
                Quantifier::Every => items.iter().all(&mut test),
                Quantifier::None => !items.iter().any(&mut test),
            }
        }
        Pred::Size(inner) => {
            let Some(items) = array(value, path, warnings) else {
                return false;
            };
            eval(inner, Some(&Value::from(items.len())), path, warnings)
        }
        Pred::Aggregate(aggregate, inner) => {
            let Some(items) = array(value, path, warnings) else {
                return false;
            };
            let Some(numbers) = items.iter().map(Value::as_f64).collect::<Option<Vec<_>>>() else {
                warn(
                    warnings,
                    path,
                    "array has elements that are not numbers".into(),
                );
                return false;
            };
            // The aggregate of an empty array is null, which never matches.
            aggregate
                .of(&numbers)
                .and_then(serde_json::Number::from_f64)
                .is_some_and(|n| eval(inner, Some(&Value::Number(n)), path, warnings))
        }
        // Handled by `eval`, which sees missing and null values.
        Pred::IsNull(_) | Pred::And(_) | Pred::Or(_) | Pred::Not(_) | Pred::Field(..) => {
            unreachable!("eval handles {pred:?} before it reaches eval_present")
        }
    }
}

fn array<'a>(value: &'a Value, path: &str, warnings: &mut Vec<Warning>) -> Option<&'a [Value]> {
    let items = value.as_array().map(Vec::as_slice);
    if items.is_none() {
        warn(
            warnings,
            path,
            format!("expected an array, found {}", kind(value)),
        );
    }
    items
}

fn mismatch(warnings: &mut Vec<Warning>, path: &str, actual: &Value, expected: &Value) -> bool {
    warn(
        warnings,
        path,
        format!("cannot compare {} with {}", kind(actual), kind(expected)),
    );
    false
}

trait Ordered {
    /// Orders two values of the same scalar type, and `None` for any other pair.
    fn ordering(&self, other: &Value) -> Option<Ordering>;
}

impl Ordered for Value {
    fn ordering(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Number(a), Value::Number(b)) => a.as_f64()?.partial_cmp(&b.as_f64()?),
            (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

impl Cmp {
    fn test(self, ordering: Ordering) -> bool {
        match self {
            Cmp::Eq => ordering.is_eq(),
            Cmp::Neq => ordering.is_ne(),
            Cmp::Gt => ordering.is_gt(),
            Cmp::Gte => ordering.is_ge(),
            Cmp::Lt => ordering.is_lt(),
            Cmp::Lte => ordering.is_le(),
        }
    }
}

impl Aggregate {
    fn of(self, numbers: &[f64]) -> Option<f64> {
        if numbers.is_empty() {
            return None;
        }
        let sum = numbers.iter().sum::<f64>();
        Some(match self {
            Aggregate::Max => numbers.iter().copied().fold(f64::MIN, f64::max),
            Aggregate::Min => numbers.iter().copied().fold(f64::MAX, f64::min),
            Aggregate::Sum => sum,
            Aggregate::Avg => sum / numbers.len() as f64,
        })
    }
}
