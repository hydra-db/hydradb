/// The parameter `SESSION_USER` lowers to (GQL §20.3). No `$parameter` in
/// query text can name it (`$hydradb.session_user` reads a property of
/// `$hydradb`), and binding sets it from the session alone.
pub const SESSION_USER_PARAMETER: &str = "hydradb.session_user";

/// The parameter the temporal functions read the request timestamp from
/// (GQL §20.27 General Rule 1); like [`SESSION_USER_PARAMETER`], no query
/// can name it.
pub const REQUEST_TIMESTAMP_PARAMETER: &str = "hydradb.request_timestamp";
