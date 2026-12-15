use crate::{GraphError, Result};

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Token {
    Identifier(String),
    /// A name in backticks, never a keyword; a doubled backtick inside is one.
    QuotedIdentifier(String),
    Parameter(String),
    String(String),
    Integer(i64),
    Float(f64),
    LeftParen,
    RightParen,
    LeftBrace,
    RightBrace,
    LeftBracket,
    RightBracket,
    Colon,
    Comma,
    Dot,
    Semicolon,
}

pub(super) fn lex(query: &str) -> Result<Vec<Token>> {
    let chars = query.char_indices().collect::<Vec<_>>();
    let mut tokens = Vec::new();
    let mut cursor = 0;
    while cursor < chars.len() {
        let (byte, ch) = chars[cursor];
        if ch.is_ascii_whitespace() {
            cursor += 1;
            continue;
        }
        let punctuation = match ch {
            '(' => Some(Token::LeftParen),
            ')' => Some(Token::RightParen),
            '{' => Some(Token::LeftBrace),
            '}' => Some(Token::RightBrace),
            '[' => Some(Token::LeftBracket),
            ']' => Some(Token::RightBracket),
            ':' => Some(Token::Colon),
            ',' => Some(Token::Comma),
            '.' => Some(Token::Dot),
            ';' => Some(Token::Semicolon),
            _ => None,
        };
        if let Some(token) = punctuation {
            tokens.push(token);
            cursor += 1;
            continue;
        }
        if ch == '\'' || ch == '"' {
            let quote = ch;
            let mut value = String::new();
            cursor += 1;
            let mut closed = false;
            while cursor < chars.len() {
                let (_, current) = chars[cursor];
                cursor += 1;
                if current == quote {
                    closed = true;
                    break;
                }
                if current == '\\' {
                    let Some((_, escaped)) = chars.get(cursor).copied() else {
                        return parse_error("unterminated string escape");
                    };
                    cursor += 1;
                    value.push(escaped);
                } else {
                    value.push(current);
                }
            }
            if !closed {
                return parse_error("unterminated string literal");
            }
            tokens.push(Token::String(value));
            continue;
        }
        if ch == '`' {
            let mut value = String::new();
            cursor += 1;
            loop {
                let Some((_, current)) = chars.get(cursor).copied() else {
                    return parse_error("unterminated quoted name");
                };
                cursor += 1;
                if current != '`' {
                    value.push(current);
                } else if chars.get(cursor).is_some_and(|(_, next)| *next == '`') {
                    cursor += 1;
                    value.push('`');
                } else {
                    break;
                }
            }
            tokens.push(Token::QuotedIdentifier(value));
            continue;
        }
        if ch == '$' {
            let start = byte + 1;
            cursor += 1;
            let end = consume_identifier(query, &chars, &mut cursor, start)?;
            tokens.push(Token::Parameter(query[start..end].to_string()));
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = byte;
            cursor += 1;
            let end = consume_identifier(query, &chars, &mut cursor, start)?;
            tokens.push(Token::Identifier(query[start..end].to_string()));
            continue;
        }
        if ch.is_ascii_digit() || ch == '-' {
            let start = byte;
            cursor += 1;
            let mut saw_dot = false;
            while cursor < chars.len() {
                let (_, current) = chars[cursor];
                if current == '.' && !saw_dot {
                    saw_dot = true;
                    cursor += 1;
                } else if current.is_ascii_digit() {
                    cursor += 1;
                } else {
                    break;
                }
            }
            let end = chars.get(cursor).map_or(query.len(), |(byte, _)| *byte);
            let raw = &query[start..end];
            if saw_dot {
                let value = raw.parse::<f64>().map_err(|_| GraphError::QueryParse {
                    dialect: "OpenCypher",
                    reason: format!("invalid number {raw}"),
                })?;
                tokens.push(Token::Float(value));
            } else {
                let value = raw.parse::<i64>().map_err(|_| GraphError::QueryParse {
                    dialect: "OpenCypher",
                    reason: format!("invalid integer {raw}"),
                })?;
                tokens.push(Token::Integer(value));
            }
            continue;
        }
        return parse_error(format!("unexpected character {ch:?}"));
    }
    Ok(tokens)
}

fn consume_identifier(query: &str, chars: &[(usize, char)], cursor: &mut usize, start: usize) -> Result<usize> {
    while *cursor < chars.len() && (chars[*cursor].1.is_ascii_alphanumeric() || chars[*cursor].1 == '_') {
        *cursor += 1;
    }
    let end = chars.get(*cursor).map_or(query.len(), |(byte, _)| *byte);
    if end == start {
        return parse_error("expected identifier");
    }
    Ok(end)
}

pub(super) fn parse_error<T>(reason: impl Into<String>) -> Result<T> {
    Err(GraphError::QueryParse {
        dialect: "OpenCypher",
        reason: reason.into(),
    })
}
