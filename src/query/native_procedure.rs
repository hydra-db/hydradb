use std::collections::BTreeMap;

use super::gds_procedure::{is_gds_call, parse_gds_procedure, GdsProcedure};
use super::path_procedure::{
    is_algo_procedure, parse_native_degree_procedure, parse_native_path_procedure, NativeDegreeProcedure, NativePathProcedure,
};
#[cfg(feature = "client-api")]
use super::path_procedure::{parse_native_degree_procedure_columns, parse_native_path_procedure_columns};
#[cfg(feature = "client-api")]
use crate::QueryColumn;
use crate::{Result, VertexPropertyValue};

/// Every `CALL algo.*` and `gds.*` call the engine answers natively, outside
/// both Cypher planners.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum NativeProcedure {
    Path(Box<NativePathProcedure>),
    Degree(NativeDegreeProcedure),
    Gds(GdsProcedure),
}

impl NativeProcedure {
    pub(crate) fn procedure_name(&self) -> &'static str {
        match self {
            Self::Path(procedure) => procedure.kind.procedure_name(),
            Self::Degree(_) => "algo.degree",
            Self::Gds(procedure) => procedure.call.procedure_name(),
        }
    }
}

/// Whether the query is a `CALL algo.*` or a `gds.*` call, which neither
/// Cypher planner sees.
pub(crate) fn is_native_path_procedure(query: &str) -> bool {
    is_algo_procedure(query) || is_gds_call(query)
}

/// Parse any natively executed `CALL algo.*` procedure or `gds.*` call.
/// `None` means the query is not one, and belongs to a Cypher planner.
pub(crate) fn parse_native_procedure(
    query: &str,
    parameters: &BTreeMap<String, VertexPropertyValue>,
    max_traversal_hops: u8,
) -> Result<Option<NativeProcedure>> {
    if is_gds_call(query) {
        return parse_gds_procedure(query, parameters).map(|procedure| Some(NativeProcedure::Gds(procedure)));
    }
    if let Some(degree) = parse_native_degree_procedure(query, parameters)? {
        return Ok(Some(NativeProcedure::Degree(degree)));
    }
    Ok(parse_native_path_procedure(query, parameters, max_traversal_hops)?.map(|procedure| NativeProcedure::Path(Box::new(procedure))))
}

/// The result columns of a native procedure, known before execution so Bolt
/// can send them with the RUN response.
#[cfg(feature = "client-api")]
pub(crate) fn parse_native_procedure_columns(query: &str) -> Result<Option<Vec<QueryColumn>>> {
    if is_gds_call(query) {
        return parse_gds_procedure(query, &BTreeMap::new()).map(|procedure| Some(procedure.columns()));
    }
    if let Some(columns) = parse_native_degree_procedure_columns(query)? {
        return Ok(Some(columns));
    }
    parse_native_path_procedure_columns(query)
}
