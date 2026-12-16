use std::fmt;

use crate::{MAX_DEPTH, MAX_LIST_VALUES, MAX_OPERATORS, MAX_TEXT_BYTES};

/// Why a query was rejected before evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    TextTooLong,
    TooDeep,
    TooManyOperators,
    TooManyListValues,
    Syntax(String),
    UnknownOperator(String),
    Invalid(String),
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TextTooLong => write!(f, "query text is longer than {MAX_TEXT_BYTES} bytes"),
            Self::TooDeep => write!(f, "query is nested deeper than {MAX_DEPTH} levels"),
            Self::TooManyOperators => {
                write!(f, "where has more than {MAX_OPERATORS} operators")
            }
            Self::TooManyListValues => {
                write!(f, "_in or _nin has more than {MAX_LIST_VALUES} values")
            }
            Self::Syntax(message) => write!(f, "syntax error: {message}"),
            Self::UnknownOperator(name) => write!(f, "unknown operator `{name}`"),
            Self::Invalid(message) => write!(f, "invalid query: {message}"),
        }
    }
}

impl std::error::Error for QueryError {}
