//! The HTTP spelling of a scope: graph id from the path, namespace from the
//! `x-graph-namespace` header.

use crate::{GraphId, GraphScope, NamespacePath, ScopeResult};

/// The header carrying the namespace path, `tenant/sub/leaf`.
pub const GRAPH_NAMESPACE_HEADER: &str = "x-graph-namespace";

/// Why a request's scope could not be built.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum HttpScopeError {
    /// No `x-graph-namespace` header and the default namespace is not allowed.
    #[error("{GRAPH_NAMESPACE_HEADER} header is required")]
    MissingNamespace,
    /// The namespace header was sent but cannot name a namespace: its bytes are
    /// not visible ASCII, or it was sent more than once. Distinct from
    /// [`Self::MissingNamespace`] because the client did name a namespace, and
    /// from falling back to the default, which is only for a client that sent
    /// none.
    #[error("{GRAPH_NAMESPACE_HEADER} {0}")]
    InvalidNamespaceHeader(&'static str),
    /// A header or path value that is not a valid scope.
    #[error(transparent)]
    Invalid(#[from] crate::ScopeError),
}

/// Build the scope of an HTTP query request from the raw values of the
/// namespace header, in the order the request carried them.
///
/// The namespace is the tenancy boundary, so only a request that sent no
/// header at all may fall back to the default namespace, and only when
/// `allow_default_namespace` is set (graph-node does that when its own scope is
/// the default one). A header that is present but unreadable, or present more
/// than once, is a client naming a namespace and failing: refuse it rather than
/// let it collapse into "no header" or resolve to whichever value came first.
pub fn http_graph_scope_from_header_values<'a>(
    namespace_header: impl IntoIterator<Item = &'a [u8]>,
    graph_id: &str,
    allow_default_namespace: bool,
) -> Result<GraphScope, HttpScopeError> {
    let mut values = namespace_header.into_iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(HttpScopeError::InvalidNamespaceHeader("must be sent at most once"));
    }
    let namespace = match first {
        Some(bytes) => {
            let namespace =
                visible_ascii(bytes).ok_or(HttpScopeError::InvalidNamespaceHeader("must contain only visible ASCII characters"))?;
            NamespacePath::parse(namespace)?
        }
        None if allow_default_namespace => NamespacePath::default(),
        None => return Err(HttpScopeError::MissingNamespace),
    };
    Ok(GraphScope::new(namespace, graph_id_from_path(graph_id)?))
}

/// Build the scope of an HTTP query request from an already-read header.
///
/// `namespace_header` is the header value, or `None` when it is absent. Callers
/// that hold the request's headers should use
/// [`http_graph_scope_from_header_values`], which can tell an absent header from
/// an unreadable or repeated one; this form cannot.
pub fn http_graph_scope(
    namespace_header: Option<&str>,
    graph_id: &str,
    allow_default_namespace: bool,
) -> Result<GraphScope, HttpScopeError> {
    http_graph_scope_from_header_values(namespace_header.map(str::as_bytes), graph_id, allow_default_namespace)
}

/// Header values are visible ASCII plus space and tab, matching what
/// `http::HeaderValue::to_str` accepts.
fn visible_ascii(bytes: &[u8]) -> Option<&str> {
    bytes
        .iter()
        .all(|byte| (0x20..0x7f).contains(byte) || *byte == b'\t')
        .then(|| std::str::from_utf8(bytes).ok())
        .flatten()
}

fn graph_id_from_path(graph_id: &str) -> ScopeResult<GraphId> {
    GraphId::new(graph_id.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(values: &[&[u8]], allow_default: bool) -> Result<GraphScope, HttpScopeError> {
        http_graph_scope_from_header_values(values.iter().copied(), "g", allow_default)
    }

    #[test]
    fn an_absent_header_defaults_only_when_allowed() {
        assert!(scope(&[], true).is_ok());
        assert_eq!(scope(&[], false).unwrap_err(), HttpScopeError::MissingNamespace);
    }

    #[test]
    fn an_unreadable_header_is_refused_rather_than_defaulted() {
        for allow_default in [true, false] {
            assert!(
                matches!(scope(&[&[0xff]], allow_default), Err(HttpScopeError::InvalidNamespaceHeader(_))),
                "allow_default_namespace = {allow_default}"
            );
        }
    }

    #[test]
    fn a_repeated_header_is_refused_rather_than_resolved_to_the_first() {
        assert!(matches!(
            scope(&[b"tenant-a", b"tenant-b"], true),
            Err(HttpScopeError::InvalidNamespaceHeader(_))
        ));
    }

    #[test]
    fn a_single_readable_header_names_its_namespace() {
        assert_eq!(
            scope(&[b"tenant/sub"], false).unwrap(),
            http_graph_scope(Some("tenant/sub"), "g", false).unwrap()
        );
    }
}
