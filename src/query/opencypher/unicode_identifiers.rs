use std::borrow::Cow;

use unicode_general_category::{get_general_category, GeneralCategory};

use super::{skip_block_comment, skip_line_comment, skip_quoted_cypher_token};

/// Holds source with Neo4j identifier spelling and line boundaries adapted for the legacy lexer.
pub(super) struct LegacyParserSource<'a> {
    original: Cow<'a, str>,
    adapted: Option<String>,
    inserted_backticks: Vec<usize>,
}

impl<'a> LegacyParserSource<'a> {
    pub(super) fn new(query: &'a str) -> Self {
        let mut source = Self {
            original: Cow::Borrowed(query),
            adapted: None,
            inserted_backticks: Vec::new(),
        };
        if query.is_ascii() && !query.as_bytes().contains(&b'\r') {
            return source;
        }
        let bytes = query.as_bytes();
        let mut rewritten = String::new();
        let mut copied = 0;
        let mut index = 0;
        while index < bytes.len() {
            match bytes[index] {
                b'\'' | b'"' | b'`' => index = skip_quoted_cypher_token(bytes, index),
                b'/' if bytes.get(index + 1) == Some(&b'/') => index = skip_line_comment(bytes, index + 2),
                b'/' if bytes.get(index + 1) == Some(&b'*') => index = skip_block_comment(bytes, index + 2),
                b'\r' if bytes.get(index + 1) != Some(&b'\n') => {
                    rewritten.push_str(&query[copied..index]);
                    rewritten.push('\n');
                    index += 1;
                    copied = index;
                }
                b'0'..=b'9' => index = skip_numeric_token(query, index),
                _ => {
                    let start = index;
                    let first = query[index..].chars().next().expect("source character at a UTF-8 boundary");
                    index += first.len_utf8();
                    if !is_identifier_start(first) {
                        continue;
                    }
                    while let Some(next) = query[index..].chars().next() {
                        if !is_identifier_continue(next) {
                            break;
                        }
                        index += next.len_utf8();
                    }
                    let name = &query[start..index];
                    if name.is_ascii() {
                        continue;
                    }
                    rewritten.push_str(&query[copied..start]);
                    source.inserted_backticks.push(rewritten.len());
                    rewritten.push('`');
                    rewritten.push_str(name);
                    source.inserted_backticks.push(rewritten.len());
                    rewritten.push('`');
                    copied = index;
                }
            }
        }
        if copied == 0 {
            return source;
        }
        rewritten.push_str(&query[copied..]);
        source.adapted = Some(rewritten);
        source
    }

    pub(super) fn as_str(&self) -> &str {
        self.adapted.as_deref().unwrap_or(&self.original)
    }

    pub(super) fn original(&self) -> &str {
        &self.original
    }

    pub(super) fn original_range(&self, range: std::ops::Range<usize>) -> Option<&str> {
        let start = range.start - self.inserted_backticks.partition_point(|offset| *offset < range.start);
        let end = range.end - self.inserted_backticks.partition_point(|offset| *offset < range.end);
        self.original.get(start..end)
    }

    pub(super) fn into_owned(self) -> LegacyParserSource<'static> {
        LegacyParserSource {
            original: Cow::Owned(self.original.into_owned()),
            adapted: self.adapted,
            inserted_backticks: self.inserted_backticks,
        }
    }
}

pub(super) fn is_identifier_start(value: char) -> bool {
    if value.is_ascii() {
        return value.is_ascii_alphabetic() || value == '_';
    }
    value <= '\u{ffff}'
        && matches!(
            get_general_category(value),
            GeneralCategory::UppercaseLetter
                | GeneralCategory::LowercaseLetter
                | GeneralCategory::TitlecaseLetter
                | GeneralCategory::ModifierLetter
                | GeneralCategory::OtherLetter
                | GeneralCategory::LetterNumber
                | GeneralCategory::ConnectorPunctuation
        )
}

pub(super) fn is_identifier_continue(value: char) -> bool {
    if value.is_ascii() {
        return value.is_ascii_alphanumeric() || matches!(value, '_' | '$');
    }
    is_identifier_start(value)
        || value <= '\u{ffff}'
            && matches!(
                get_general_category(value),
                GeneralCategory::DecimalNumber
                    | GeneralCategory::NonspacingMark
                    | GeneralCategory::SpacingMark
                    | GeneralCategory::CurrencySymbol
            )
}

fn skip_numeric_token(query: &str, start: usize) -> usize {
    let bytes = query.as_bytes();
    let radix_prefixed = bytes[start] == b'0' && matches!(bytes.get(start + 1), Some(b'x' | b'X' | b'o' | b'O'));
    let mut end = start;
    for character in query[start..].chars() {
        let exponent_sign = !radix_prefixed && matches!(character, '+' | '-') && end > start && matches!(bytes[end - 1], b'e' | b'E');
        let decimal_point = !radix_prefixed && character == '.' && bytes.get(end + 1).is_some_and(u8::is_ascii_digit);
        if !is_identifier_continue(character) && !decimal_point && !exponent_sign {
            break;
        }
        end += character.len_utf8();
    }
    end
}
