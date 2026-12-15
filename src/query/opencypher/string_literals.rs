use std::collections::HashMap;

use hydradb_cypher_ast::string::{decode_unicode_escape, UnicodeEscapeError};

use super::*;

/// Owns Unicode corrections that native string values cannot distinguish.
#[derive(Default)]
pub(super) struct StringLiterals(HashMap<*const AstNode, String>);

impl StringLiterals {
    pub(super) fn parse(result: *const sys::cypher_parse_result_t, query: &str) -> Result<Self> {
        let mut literals = Self::default();
        if !query.contains("\\u") {
            return Ok(literals);
        }
        let mut pending = Vec::new();
        unsafe {
            for index in 0..sys::cypher_parse_result_nroots(result) {
                pending.push(checked_node(sys::cypher_parse_result_get_root(result, index))?);
            }
            while let Some(node) = pending.pop() {
                if is_instance(node, AstKind::String) {
                    let range = sys::cypher_astnode_range(node);
                    let start = usize::try_from(range.start.offset).map_err(|_| parse_error("string literal offset exceeds usize"))?;
                    let end = usize::try_from(range.end.offset).map_err(|_| parse_error("string literal offset exceeds usize"))?;
                    let token = query
                        .get(start..end)
                        .ok_or_else(|| parse_error("string literal has an invalid source span"))?;
                    if let Some(value) = decode_literal(token)? {
                        literals.0.insert(node, value);
                    }
                }
                for index in 0..sys::cypher_astnode_nchildren(node) {
                    pending.push(checked_node(sys::cypher_astnode_get_child(node, index))?);
                }
            }
        }
        Ok(literals)
    }

    pub(super) fn value(&self, node: *const AstNode) -> String {
        if !self.0.is_empty() {
            if let Some(value) = self.0.get(&node) {
                return value.clone();
            }
        }
        unsafe { c_string(sys::cypher_ast_string_get_value(node)) }
    }
}

/// Corrects Unicode tokens while preserving native non-Unicode escape rules.
fn decode_literal(token: &str) -> Result<Option<String>> {
    let quote = token
        .chars()
        .next()
        .ok_or_else(|| parse_error("empty string literal source span"))?;
    if !matches!(quote, '\'' | '"') || !token.ends_with(quote) || token.len() < 2 {
        return Err(parse_error("string literal source span does not contain matching quotes"));
    }
    let inner = &token[1..token.len() - 1];
    let mut value = String::with_capacity(inner.len());
    let mut characters = inner.chars();
    let mut unicode = false;
    while let Some(character) = characters.next() {
        if character != '\\' {
            value.push(character);
            continue;
        }
        let escaped = characters.next().ok_or_else(|| parse_error("unterminated string escape"))?;
        match escaped {
            'u' => {
                let decoded = match decode_unicode_escape(escaped, &mut characters) {
                    Ok(decoded) => decoded,
                    Err(UnicodeEscapeError::InvalidDigits) => {
                        return Err(parse_error("invalid hexadecimal digits in Unicode string escape"))
                    }
                    Err(UnicodeEscapeError::InvalidScalar) => {
                        return Err(parse_error("Unicode string escape is not a scalar or valid surrogate pair"))
                    }
                };
                value.push(decoded);
                unicode = true;
            }
            'n' => value.push('\n'),
            'r' => value.push('\r'),
            't' => value.push('\t'),
            'b' => value.push('\u{8}'),
            'f' => value.push('\u{c}'),
            'a' => value.push('\u{7}'),
            'v' => value.push('\u{b}'),
            '\\' | '\'' | '"' | '?' => value.push(escaped),
            other => {
                value.push('\\');
                value.push(other);
            }
        }
    }
    Ok(unicode.then_some(value))
}
