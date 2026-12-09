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
    /// An `x-graph-namespace` header that was sent but is not visible ASCII.
    /// Kept apart from [`HttpScopeError::MissingNamespace`]: the client named a
    /// namespace, so it must not fall back to the default one.
    #[error("{GRAPH_NAMESPACE_HEADER} header must be visible ASCII")]
    UnreadableNamespace,
    /// More than one `x-graph-namespace` header. Tenancy is not decided by
    /// whichever value arrived first.
    #[error("{GRAPH_NAMESPACE_HEADER} header must be sent once")]
    RepeatedNamespace,
    /// A header or path value that is not a valid scope.
    #[error(transparent)]
    Invalid(#[from] crate::ScopeError),
}

/// Read the `x-graph-namespace` header from every value the request carries,
/// as `HeaderMap::get_all` yields them.
///
/// `Ok(None)` means the header was not sent. A header that was sent but is not
/// visible ASCII, or was sent more than once, is an error and never `None`:
/// only a client that sent no header may fall back to the default namespace.
pub fn namespace_header<'a>(values: impl IntoIterator<Item = &'a [u8]>) -> Result<Option<&'a str>, HttpScopeError> {
    let mut values = values.into_iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(HttpScopeError::RepeatedNamespace);
    }
    // The same test as `http::HeaderValue::to_str`.
    if !value.iter().all(|&byte| byte == b'\t' || (0x20..0x7f).contains(&byte)) {
        return Err(HttpScopeError::UnreadableNamespace);
    }
    std::str::from_utf8(value)
        .map(Some)
        .map_err(|_| HttpScopeError::UnreadableNamespace)
}

/// Build the scope of an HTTP query request.
///
/// `namespace_header` is the value [`namespace_header`] read, or `None` when
/// the header was not sent. A missing header falls back to the default namespace only
/// when `allow_default_namespace` is set, which graph-node does when its own
/// scope is the default one.
pub fn http_graph_scope(
    namespace_header: Option<&str>,
    graph_id: &str,
    allow_default_namespace: bool,
) -> Result<GraphScope, HttpScopeError> {
    let namespace = match namespace_header {
        Some(namespace) => NamespacePath::parse(namespace)?,
        None if allow_default_namespace => NamespacePath::default(),
        None => return Err(HttpScopeError::MissingNamespace),
    };
    Ok(GraphScope::new(namespace, graph_id_from_path(graph_id)?))
}

fn graph_id_from_path(graph_id: &str) -> ScopeResult<GraphId> {
    GraphId::new(graph_id.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNREADABLE: [&[u8]; 3] = [&[0xff], "t\u{e9}nant".as_bytes(), b"ten\x7fant"];

    #[test]
    fn an_absent_namespace_header_reads_as_none() {
        assert_eq!(namespace_header(std::iter::empty()), Ok(None));
    }

    #[test]
    fn a_visible_ascii_namespace_header_reads_as_its_value() {
        assert_eq!(namespace_header([b"tenant/sub".as_slice()]), Ok(Some("tenant/sub")));
    }

    #[test]
    fn an_unreadable_namespace_header_is_an_error_rather_than_absent() {
        for value in UNREADABLE {
            assert_eq!(namespace_header([value]), Err(HttpScopeError::UnreadableNamespace));
        }
    }

    #[test]
    fn a_repeated_namespace_header_is_an_error() {
        for second in [b"a".as_slice(), b"b".as_slice()] {
            assert_eq!(namespace_header([b"a".as_slice(), second]), Err(HttpScopeError::RepeatedNamespace));
        }
    }

    #[test]
    fn only_an_absent_namespace_header_falls_back_to_the_default_namespace() {
        let scope =
            |values: &[&[u8]]| namespace_header(values.iter().copied()).and_then(|namespace| http_graph_scope(namespace, "g", true));
        let default = GraphScope::new(NamespacePath::default(), GraphId::new("g".to_string()).unwrap());

        assert_eq!(scope(&[]), Ok(default));
        for value in UNREADABLE {
            assert_eq!(scope(&[value]), Err(HttpScopeError::UnreadableNamespace));
        }
    }
}
