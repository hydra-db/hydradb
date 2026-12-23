//! The HTTP spelling of a scope: graph id from the path, namespace from the
//! `x-graph-namespace` header.

use crate::{GraphId, GraphScope, NamespacePath, ScopeResult};

/// The header carrying the namespace path, `tenant/sub/leaf`.
pub const GRAPH_NAMESPACE_HEADER: &str = "x-graph-namespace";

/// Build the scope of an HTTP query request.
///
/// The caller resolves a validated namespace before building the scope.
pub fn http_graph_scope(namespace: NamespacePath, graph_id: &str) -> ScopeResult<GraphScope> {
    Ok(GraphScope::new(namespace, graph_id_from_path(graph_id)?))
}

fn graph_id_from_path(graph_id: &str) -> ScopeResult<GraphId> {
    GraphId::new(graph_id.to_string())
}
