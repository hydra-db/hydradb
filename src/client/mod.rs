#[cfg(feature = "bolt-server")]
pub(crate) mod bolt;
pub(crate) mod failure_reporting;
#[cfg(feature = "http-api")]
pub(crate) mod http;
pub(crate) mod service;

/// The message a client gets when the error detail stays in the server log.
/// It names only the error's class, one of `GraphError::CLASSES`.
#[cfg(any(feature = "bolt-server", feature = "http-api"))]
pub(crate) fn suppressed_error_message(class: &str) -> String {
    format!("internal query execution error (class {class})")
}
