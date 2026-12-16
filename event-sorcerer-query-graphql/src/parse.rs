use graphql_parser::query::{Definition, OperationDefinition, Selection};

use crate::{filter, select, Query, QueryError, MAX_DEPTH, MAX_TEXT_BYTES};

pub(crate) fn check_text(text: &str) -> Result<(), QueryError> {
    if text.len() > MAX_TEXT_BYTES {
        return Err(QueryError::TextTooLong);
    }
    // Bound the nesting before the parser runs. The exact limits are checked
    // on the parsed query. The bound here is deliberately looser than
    // `MAX_DEPTH`: `(`, `{` and `[` each count as a level, and the short form
    // starts inside `(`.
    if bracket_depth(text) > 2 * MAX_DEPTH {
        return Err(QueryError::TooDeep);
    }
    // The parser keeps one value per key of an object literal, so it would
    // silently drop a condition. The scan runs only on text that passed the
    // depth bound above.
    check_duplicate_keys(text)
}

enum Token<'a> {
    Open(u8),
    Close,
    Colon,
    Name(&'a str),
}

/// The brackets, colons and names of GraphQL text, skipping strings,
/// comments and everything else.
struct Tokens<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Iterator for Tokens<'a> {
    type Item = Token<'a>;

    fn next(&mut self) -> Option<Token<'a>> {
        let bytes = self.text.as_bytes();
        let is_name_byte = |b: u8| b == b'_' || b.is_ascii_alphanumeric();
        while self.at < bytes.len() {
            let start = self.at;
            let byte = bytes[start];
            self.at += 1;
            match byte {
                b'"' if bytes[start..].starts_with(b"\"\"\"") => {
                    // Follow the parser's lexer exactly: the string ends at the
                    // first `"""` that does not follow a `\`. There is no `\\`
                    // pair, and the search resumes after a skipped match.
                    let body = start + 3;
                    self.at = body;
                    loop {
                        let Some(found) = self.text[self.at..].find("\"\"\"") else {
                            self.at = bytes.len();
                            break;
                        };
                        let quotes = self.at + found;
                        self.at = quotes + 3;
                        if quotes == body || bytes[quotes - 1] != b'\\' {
                            break;
                        }
                    }
                }
                b'"' => {
                    while self.at < bytes.len() && bytes[self.at] != b'"' {
                        self.at += if bytes[self.at] == b'\\' { 2 } else { 1 };
                    }
                    self.at += 1;
                }
                // The parser ends a comment at `\r` as well as `\n`.
                b'#' => {
                    while self.at < bytes.len() && !matches!(bytes[self.at], b'\n' | b'\r') {
                        self.at += 1;
                    }
                }
                b'{' | b'[' | b'(' => return Some(Token::Open(byte)),
                b'}' | b']' | b')' => return Some(Token::Close),
                b':' => return Some(Token::Colon),
                b if is_name_byte(b) => {
                    while self.at < bytes.len() && is_name_byte(bytes[self.at]) {
                        self.at += 1;
                    }
                    // A run that starts with a digit is a number, not a name.
                    if !b.is_ascii_digit() {
                        return Some(Token::Name(&self.text[start..self.at]));
                    }
                }
                _ => {}
            }
        }
        None
    }
}

fn tokens(text: &str) -> Tokens<'_> {
    Tokens { text, at: 0 }
}

/// The deepest nesting of `{`, `[` and `(` outside strings and comments.
fn bracket_depth(text: &str) -> usize {
    let (mut depth, mut max) = (0usize, 0usize);
    for token in tokens(text) {
        match token {
            Token::Open(_) => {
                depth += 1;
                max = max.max(depth);
            }
            Token::Close => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    max
}

/// Rejects an object literal that has the same key twice. Commas are not
/// significant in GraphQL, so a key is a name that a `:` follows directly
/// while the innermost open bracket is a `{`.
fn check_duplicate_keys(text: &str) -> Result<(), QueryError> {
    // One entry per open bracket: the keys seen so far if it is a `{`.
    let mut open: Vec<Option<Vec<&str>>> = Vec::new();
    let mut tokens = tokens(text).peekable();
    while let Some(token) = tokens.next() {
        match token {
            Token::Open(bracket) => open.push((bracket == b'{').then(Vec::new)),
            Token::Close => {
                open.pop();
            }
            Token::Name(name) => {
                if let (Some(Some(keys)), Some(Token::Colon)) = (open.last_mut(), tokens.peek()) {
                    if keys.contains(&name) {
                        return Err(QueryError::Invalid(format!("repeated key `{name}`")));
                    }
                    keys.push(name);
                }
            }
            Token::Colon => {}
        }
    }
    Ok(())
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
