use std::collections::BTreeSet;

use super::{identifier_name, parse_error, sys, AstNode, LegacyParserSource};
use crate::{QueryColumn, Result};

/// Builds a legacy RETURN's ordered columns without admitting duplicate names.
/// Unaliased names come from the parsed source, not the values being projected.
pub(super) struct ProjectionColumns<'a> {
    source: &'a LegacyParserSource<'a>,
    columns: Vec<QueryColumn>,
    names: BTreeSet<String>,
}

impl<'a> ProjectionColumns<'a> {
    pub(super) fn new(source: &'a LegacyParserSource<'a>, capacity: usize) -> Self {
        Self {
            source,
            columns: Vec::with_capacity(capacity),
            names: BTreeSet::new(),
        }
    }

    pub(super) fn push(&mut self, projection: *const AstNode) -> Result<&QueryColumn> {
        let name = unsafe {
            let alias = sys::cypher_ast_projection_get_alias(projection);
            let range = sys::cypher_astnode_range(projection);
            if alias.is_null() || sys::cypher_astnode_range(alias).start.offset == range.start.offset {
                let start = usize::try_from(range.start.offset).map_err(|_| parse_error("RETURN source offset exceeds usize"))?;
                let end = usize::try_from(range.end.offset).map_err(|_| parse_error("RETURN source offset exceeds usize"))?;
                self.source
                    .original_range(start..end)
                    .ok_or_else(|| parse_error("RETURN expression has an invalid source range"))?
                    .trim_matches([' ', '\t', '\n', '\r', '\u{000b}', '\u{000c}'])
                    .to_owned()
            } else {
                identifier_name(alias)?
            }
        };
        self.insert_name(name)
    }

    fn insert_name(&mut self, name: String) -> Result<&QueryColumn> {
        if !self.names.insert(name.clone()) {
            return Err(parse_error(format!(
                "Multiple result columns with the same name are not supported: {name}"
            )));
        }
        let index = self.columns.len();
        self.columns.push(QueryColumn::new(name));
        Ok(&self.columns[index])
    }

    pub(super) fn as_slice(&self) -> &[QueryColumn] {
        &self.columns
    }

    pub(super) fn into_vec(self) -> Vec<QueryColumn> {
        self.columns
    }
}
