use antlr4_runtime::Token as _;
use hydradb_cypher_ast::string::decode_unicode_escape;

use crate::generated::cypher25_parser as grammar;
use crate::{Cypher25ValidatedTree, Cypher25ValidationError};

pub(super) fn validate(source: &str, syntax: &Cypher25ValidatedTree) -> Result<(), Cypher25ValidationError> {
    if !source.contains("\\u") && !source.contains("\\U") {
        return Ok(());
    }
    let mut pending = vec![syntax.tree().rule_node()];
    while let Some(node) = pending.pop() {
        for child in node.children() {
            if let Some(rule) = child.as_rule() {
                pending.push(rule);
            } else if let Some(terminal) = child.as_terminal() {
                let token = terminal.symbol();
                if !matches!(
                    token.token_type(),
                    grammar::STRING_LITERAL1
                        | grammar::STRING_LITERAL2
                        | grammar::INTERPOLATED_TEXT_SINGLE
                        | grammar::INTERPOLATED_TEXT_DOUBLE
                ) {
                    continue;
                }
                let mut characters = terminal.text().chars();
                while let Some(character) = characters.next() {
                    if character != '\\' {
                        continue;
                    }
                    if let Some(escape @ ('u' | 'U')) = characters.next() {
                        decode_unicode_escape(escape, &mut characters).map_err(|kind| Cypher25ValidationError::InvalidUnicode {
                            offset: token.start(),
                            kind,
                        })?;
                    }
                }
            }
        }
    }
    Ok(())
}
