use std::cmp::Ordering;
use std::collections::BTreeMap;

use graphql_parser::query::Value as Gql;
use serde_json::{Number, Value};

use crate::{join, kind, warn, QueryError, Warning, MAX_DEPTH, MAX_LIST_VALUES, MAX_OPERATORS};

/// A condition on one value. [`Tri`] says how conditions combine when a
/// field is missing or has the wrong type.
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

/// The result of evaluating a condition, in three-valued logic as SQL has it.
/// A missing field under any operator other than `_is_null`, and any type
/// mismatch, is `Unknown`. `!Unknown` is `Unknown`, `all` is `False` if any
/// part is `False`, and `any` is `True` if any part is `True`. Only `True`
/// matches at the top level, so negating a missing or mismatched field never
/// turns it into a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tri {
    True,
    False,
    Unknown,
}

impl std::ops::Not for Tri {
    type Output = Tri;

    fn not(self) -> Tri {
        match self {
            Tri::True => Tri::False,
            Tri::False => Tri::True,
            Tri::Unknown => Tri::Unknown,
        }
    }
}

impl Tri {
    fn of(b: bool) -> Tri {
        if b {
            Tri::True
        } else {
            Tri::False
        }
    }

    /// `False` if any result is `False` (stopping there), else `Unknown` if
    /// any is `Unknown`, else `True`. An empty list is `True`.
    fn all(results: impl Iterator<Item = Tri>) -> Tri {
        let mut all = Tri::True;
        for result in results {
            match result {
                Tri::False => return Tri::False,
                Tri::Unknown => all = Tri::Unknown,
                Tri::True => {}
            }
        }
        all
    }

    /// `True` if any result is `True` (stopping there), else `Unknown` if any
    /// is `Unknown`, else `False`. An empty list is `False`.
    fn any(results: impl Iterator<Item = Tri>) -> Tri {
        let mut any = Tri::False;
        for result in results {
            match result {
                Tri::True => return Tri::True,
                Tri::Unknown => any = Tri::Unknown,
                Tri::False => {}
            }
        }
        any
    }
}

/// Evaluates a condition against `value`, where `None` stands for a missing
/// field.
pub(crate) fn eval(
    pred: &Pred,
    value: Option<&Value>,
    path: &str,
    warnings: &mut Vec<Warning>,
) -> Tri {
    // A missing field counts as null.
    let value = value.filter(|v| !v.is_null());
    match pred {
        Pred::IsNull(expected) => Tri::of(value.is_none() == *expected),
        Pred::And(preds) => Tri::all(preds.iter().map(|p| eval(p, value, path, warnings))),
        Pred::Or(preds) => Tri::any(preds.iter().map(|p| eval(p, value, path, warnings))),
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
                Tri::Unknown
            }
        },
        // Every remaining condition is unknown on a missing or null value.
        _ => value.map_or(Tri::Unknown, |value| {
            eval_present(pred, value, path, warnings)
        }),
    }
}

fn eval_present(pred: &Pred, value: &Value, path: &str, warnings: &mut Vec<Warning>) -> Tri {
    match pred {
        Pred::Cmp(op, expected) => match value.ordering(expected) {
            Some(ordering) => Tri::of(op.test(ordering)),
            None => mismatch(warnings, path, value, expected),
        },
        Pred::In(candidates) | Pred::Nin(candidates) => {
            if !candidates.is_empty() && candidates.iter().all(|c| kind(c) != kind(value)) {
                return mismatch(warnings, path, value, &candidates[0]);
            }
            let found = candidates
                .iter()
                .any(|c| value.ordering(c) == Some(Ordering::Equal));
            Tri::of(found == matches!(pred, Pred::In(_)))
        }
        Pred::Quantify(quantifier, inner) => {
            let Some(items) = array(value, path, warnings) else {
                return Tri::Unknown;
            };
            let item_path = format!("{path}[]");
            let results = items
                .iter()
                .map(|item| eval(inner, Some(item), &item_path, warnings));
            match quantifier {
                Quantifier::Some => Tri::any(results),
                Quantifier::Every => Tri::all(results),
                Quantifier::None => !Tri::any(results),
            }
        }
        Pred::Size(inner) => {
            let Some(items) = array(value, path, warnings) else {
                return Tri::Unknown;
            };
            eval(inner, Some(&Value::from(items.len())), path, warnings)
        }
        Pred::Aggregate(aggregate, inner) => {
            let Some(items) = array(value, path, warnings) else {
                return Tri::Unknown;
            };
            let Some(numbers) = items.iter().map(Value::as_f64).collect::<Option<Vec<_>>>() else {
                warn(
                    warnings,
                    path,
                    "array has elements that are not numbers".into(),
                );
                return Tri::Unknown;
            };
            // The aggregate of an empty array is null, which is unknown.
            let Some(result) = aggregate.of(&numbers) else {
                return Tri::Unknown;
            };
            let Some(number) = Number::from_f64(result) else {
                warn(warnings, path, "aggregate is not finite".into());
                return Tri::Unknown;
            };
            eval(inner, Some(&Value::Number(number)), path, warnings)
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

fn mismatch(warnings: &mut Vec<Warning>, path: &str, actual: &Value, expected: &Value) -> Tri {
    warn(
        warnings,
        path,
        format!("cannot compare {} with {}", kind(actual), kind(expected)),
    );
    Tri::Unknown
}

trait Ordered {
    /// Orders two values of the same scalar type, and `None` for any other pair.
    fn ordering(&self, other: &Value) -> Option<Ordering>;
}

impl Ordered for Value {
    fn ordering(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Number(a), Value::Number(b)) => compare_numbers(a, b),
            (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// Compares integers exactly, as `i64` or `u64`, and anything else as `f64`.
fn compare_numbers(a: &Number, b: &Number) -> Option<Ordering> {
    match (a.as_i64(), b.as_i64(), a.as_u64(), b.as_u64()) {
        (Some(a), Some(b), _, _) => Some(a.cmp(&b)),
        (_, _, Some(a), Some(b)) => Some(a.cmp(&b)),
        // An `i64` is always below a `u64` that does not fit in an `i64`.
        (Some(_), None, _, Some(_)) => Some(Ordering::Less),
        (None, Some(_), Some(_), _) => Some(Ordering::Greater),
        _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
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
