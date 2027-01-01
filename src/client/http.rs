use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use axum_server::tls_rustls::RustlsConfig;
use futures::stream;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tower_http::cors::{AllowOrigin, CorsLayer};
use ulid::Ulid;

use super::service::{
    ClientBookmark, ClientQueryCredentials, ClientQueryPage, ClientQueryRequest, ClientQueryService, ClientQuerySession, ClientQueryTarget,
    ClientReadConsistency,
};
use crate::QueryFailureReason;
use crate::{
    GqlStatusReport, GraphError, GraphScope, NamespacePath, QueryCursorToken, QueryFloat, QueryParameterValue, QueryPath,
    QueryTransportConnectionIdentity, QueryTransportTlsServerConfigProvider, QueryValue, Result, VertexPropertyInteger, VertexPropertyList,
    VertexPropertyValue,
};
#[cfg(feature = "opencypher")]
use hydradb_graph_types::{decode_value, CypherValue, RelationshipIdentity, RelationshipRef};

use hydradb_scope::http::GRAPH_NAMESPACE_HEADER;
const NDJSON_CONTENT_TYPE: &str = "application/x-ndjson";
const DEFAULT_HTTP_MAX_BODY_BYTES: usize = 1024 * 1024;
const DEFAULT_HTTP_PAGE_SIZE: usize = 256;
const DEFAULT_HTTP_GRACEFUL_SHUTDOWN: Duration = Duration::from_secs(30);
const DEFAULT_TLS_RELOAD_INTERVAL: Duration = Duration::from_secs(1);
const MAX_HTTP_PARAMETER_DEPTH: usize = 16;
/// How long a browser may reuse a preflight answer. Chrome caps it at two
/// hours. It only caches the permission check, so a changed origin list takes
/// effect in a browser within this long.
const CORS_PREFLIGHT_MAX_AGE: Duration = Duration::from_secs(3600);
const CORRELATION_ID_HEADER: &str = "x-hydradb-correlation-id";
const CALLER_STEP_HEADER: &str = "x-hydradb-caller-step";

#[derive(Clone)]
pub struct HttpQueryServerConfig {
    pub max_body_bytes: usize,
    pub default_page_size: usize,
    pub graceful_shutdown_timeout: Duration,
    pub tls_reload_interval: Duration,
    pub allow_default_namespace: bool,
    pub allow_plaintext: bool,
    pub tls_config_provider: Option<Arc<dyn QueryTransportTlsServerConfigProvider>>,
    /// Browser origins allowed to read query responses. Off by default.
    pub cors_origins: HttpCorsOrigins,
}

impl Default for HttpQueryServerConfig {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_HTTP_MAX_BODY_BYTES,
            default_page_size: DEFAULT_HTTP_PAGE_SIZE,
            graceful_shutdown_timeout: DEFAULT_HTTP_GRACEFUL_SHUTDOWN,
            tls_reload_interval: DEFAULT_TLS_RELOAD_INTERVAL,
            allow_default_namespace: false,
            allow_plaintext: false,
            tls_config_provider: None,
            cors_origins: HttpCorsOrigins::Disabled,
        }
    }
}

/// Which browser origins may call the query API cross-origin.
///
/// Without CORS headers a page on another origin can send a query, but the
/// browser will not let it read the answer, and it refuses to send anything
/// that needs a preflight, which every query does. The API authenticates with
/// a bearer token the page has to hold, never a cookie, so allowing an origin
/// lets its pages read answers to requests they could already authorize, and
/// nothing more. That is also why [`Self::Any`] is safe to offer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum HttpCorsOrigins {
    /// No CORS headers. A browser can only call the API from its own origin.
    #[default]
    Disabled,
    /// Any origin: `Access-Control-Allow-Origin: *`.
    Any,
    /// Exactly these origins, each `scheme://host[:port]`. A request from any
    /// other origin gets no CORS headers.
    List(Vec<String>),
}

impl HttpCorsOrigins {
    /// Parses a comma-separated list of origins, or `*` for any origin. A
    /// blank value is [`Self::Disabled`].
    ///
    /// Each origin is normalized the way a browser writes the `Origin`
    /// header: scheme and host lowercased, a default port and a trailing `/`
    /// dropped. A path, query, user name, wildcard host or port 0 is refused
    /// rather than kept, because it could never match and would fail
    /// silently. So is an entry with a space or a quote in it, which is a
    /// list separated by something other than commas, or one still wearing
    /// the quotes of the file it was copied from.
    pub fn parse(value: &str) -> std::result::Result<Self, InvalidCorsOrigins> {
        let entries: Vec<&str> = value.split(',').map(str::trim).filter(|entry| !entry.is_empty()).collect();
        if entries.is_empty() {
            return Ok(Self::Disabled);
        }
        if entries.contains(&"*") {
            if entries.len() > 1 {
                return Err(InvalidCorsOrigins(
                    "`*` allows every origin and cannot be combined with others".to_string(),
                ));
            }
            return Ok(Self::Any);
        }
        let mut origins = Vec::with_capacity(entries.len());
        for entry in entries {
            let origin = normalize_cors_origin(entry)?;
            if !origins.contains(&origin) {
                origins.push(origin);
            }
        }
        Ok(Self::List(origins))
    }
}

/// Why [`HttpCorsOrigins::parse`] refused a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidCorsOrigins(String);

impl fmt::Display for InvalidCorsOrigins {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidCorsOrigins {}

fn normalize_cors_origin(origin: &str) -> std::result::Result<String, InvalidCorsOrigins> {
    let invalid = |why: &str| InvalidCorsOrigins(format!("CORS origin {origin:?} {why}"));
    // A mistyped list, checked first: the checks below would blame a quote on
    // the scheme and a space on a path.
    if origin.contains(['"', '\'']) {
        return Err(invalid("has a quote in it; give the origins without quotes"));
    }
    if origin.contains(char::is_whitespace) {
        return Err(invalid("has a space in it; separate origins with commas"));
    }
    let (scheme, rest) = origin
        .split_once("://")
        .ok_or_else(|| invalid("is not an origin like https://app.example.com:8443"))?;
    let scheme = scheme.to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return Err(invalid("must use http or https")),
    };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.contains(['/', '?', '#']) {
        return Err(invalid("has a path; an origin is only scheme://host[:port]"));
    }
    if rest.contains('@') {
        return Err(invalid("has a user name; an origin is only scheme://host[:port]"));
    }
    if rest.contains('*') {
        return Err(invalid("has a wildcard; list each origin, or use `*` alone for any"));
    }
    let authority: Authority = rest.parse().map_err(|_| invalid("has an invalid host or port"))?;
    let host = authority.host().to_ascii_lowercase();
    if host.is_empty() {
        return Err(invalid("has no host"));
    }
    // `Authority` accepts a port it cannot read as a number and then reports
    // no port at all, which would quietly turn it into the default port.
    // Port 0 is a number, but no page is ever served from it.
    let port = match &authority.as_str()[authority.host().len()..] {
        "" => None,
        suffix => Some(
            suffix
                .strip_prefix(':')
                .and_then(|port| port.parse::<u16>().ok())
                .filter(|port| *port != 0)
                .ok_or_else(|| invalid("has an invalid port"))?,
        ),
    };
    Ok(match port {
        Some(port) if port != default_port => format!("{scheme}://{host}:{port}"),
        _ => format!("{scheme}://{host}"),
    })
}

/// The CORS layer for `origins`, or `None` when CORS is off.
///
/// Credentials stay off: the bearer token travels in a header the page sets,
/// which needs `Authorization` among the allowed headers, not
/// `Access-Control-Allow-Credentials`.
fn http_cors_layer(origins: &HttpCorsOrigins) -> Result<Option<CorsLayer>> {
    let allow_origin = match origins {
        HttpCorsOrigins::Disabled => return Ok(None),
        HttpCorsOrigins::Any => AllowOrigin::any(),
        HttpCorsOrigins::List(origins) if origins.is_empty() => return Ok(None),
        HttpCorsOrigins::List(origins) => {
            let origins = origins
                .iter()
                .map(|origin| {
                    let origin = normalize_cors_origin(origin).map_err(|err| http_config_error_value(err.to_string()))?;
                    HeaderValue::from_str(&origin).map_err(|err| http_config_error_value(format!("CORS origin {origin:?}: {err}")))
                })
                .collect::<Result<Vec<_>>>()?;
            AllowOrigin::list(origins)
        }
    };
    Ok(Some(
        CorsLayer::new()
            .allow_origin(allow_origin)
            .allow_methods([Method::GET, Method::POST])
            .allow_headers([
                AUTHORIZATION,
                CONTENT_TYPE,
                ACCEPT,
                HeaderName::from_static(GRAPH_NAMESPACE_HEADER),
                HeaderName::from_static(hydradb_protocol::http::GRAPH_ACCESS_HEADER),
                HeaderName::from_static(CORRELATION_ID_HEADER),
                HeaderName::from_static(CALLER_STEP_HEADER),
            ])
            // Content-Type and Cache-Control are readable without this.
            .expose_headers([
                WWW_AUTHENTICATE,
                HeaderName::from_static(hydradb_protocol::http::GRAPH_OWNER_HEADER),
            ])
            .max_age(CORS_PREFLIGHT_MAX_AGE),
    ))
}

impl HttpQueryServerConfig {
    pub fn with_max_body_bytes(mut self, max_body_bytes: usize) -> Self {
        self.max_body_bytes = max_body_bytes;
        self
    }

    pub fn with_default_page_size(mut self, default_page_size: usize) -> Self {
        self.default_page_size = default_page_size;
        self
    }

    pub fn with_graceful_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.graceful_shutdown_timeout = timeout;
        self
    }

    pub fn with_tls_reload_interval(mut self, interval: Duration) -> Self {
        self.tls_reload_interval = interval;
        self
    }

    pub fn with_tls_provider(mut self, provider: Arc<dyn QueryTransportTlsServerConfigProvider>) -> Self {
        self.tls_config_provider = Some(provider);
        self
    }

    pub fn allow_default_namespace(mut self) -> Self {
        self.allow_default_namespace = true;
        self
    }

    pub fn insecure_allow_plaintext(mut self) -> Self {
        self.allow_plaintext = true;
        self
    }

    pub fn with_cors_origins(mut self, origins: HttpCorsOrigins) -> Self {
        self.cors_origins = origins;
        self
    }

    fn validate(&self, service: &ClientQueryService) -> Result<()> {
        if self.max_body_bytes == 0 || self.default_page_size == 0 || self.default_page_size > service.max_page_size() {
            return http_config_error("HTTP body and page limits are invalid");
        }
        if self.tls_reload_interval.is_zero() {
            return http_config_error("TLS reload interval must be greater than zero");
        }
        if self.tls_config_provider.is_none() && !self.allow_plaintext {
            return http_config_error("HTTP query API requires TLS unless plaintext is explicitly enabled for development");
        }
        Ok(())
    }
}

fn http_config_error(reason: &str) -> Result<()> {
    Err(http_config_error_value(reason.to_string()))
}

fn http_config_error_value(reason: String) -> GraphError {
    GraphError::UnsupportedQuery {
        reason: QueryFailureReason::InvalidRequest,
        dialect: "HttpQueryApi",
        feature: reason,
    }
}

pub struct HttpQueryServerHandle {
    local_addr: SocketAddr,
    handle: axum_server::Handle<SocketAddr>,
    task: Option<JoinHandle<Result<()>>>,
    tls_reload_task: Option<JoinHandle<()>>,
    graceful_shutdown_timeout: Duration,
}

impl HttpQueryServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn stop(mut self) -> Result<()> {
        self.handle.graceful_shutdown(Some(self.graceful_shutdown_timeout));
        if let Some(task) = self.tls_reload_task.take() {
            task.abort();
            let _ = task.await;
        }
        self.task
            .take()
            .expect("HTTP server task exists until stop")
            .await
            .map_err(|err| GraphError::CorruptValue {
                key: "client/http/server".to_string(),
                reason: err.to_string(),
            })?
    }
}

impl Drop for HttpQueryServerHandle {
    fn drop(&mut self) {
        self.handle.graceful_shutdown(Some(Duration::ZERO));
        if let Some(task) = self.tls_reload_task.take() {
            task.abort();
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub struct ClientHttpServer;

impl ClientHttpServer {
    pub async fn bind(addr: SocketAddr, service: ClientQueryService, config: HttpQueryServerConfig) -> Result<HttpQueryServerHandle> {
        Self::bind_with_routes(addr, service, config, Router::new()).await
    }

    /// [`Self::bind`], also serving `extra`: routes owned elsewhere (the buddy
    /// WAL feed) that need this listener's transport, TLS included, but
    /// nothing from its state.
    pub async fn bind_with_routes(
        addr: SocketAddr,
        service: ClientQueryService,
        config: HttpQueryServerConfig,
        extra: Router,
    ) -> Result<HttpQueryServerHandle> {
        config.validate(&service)?;
        let cors = http_cors_layer(&config.cors_origins)?;
        let listener = std::net::TcpListener::bind(addr).map_err(|err| http_io_error("bind", err))?;
        listener.set_nonblocking(true).map_err(|err| http_io_error("nonblocking", err))?;
        let local_addr = listener.local_addr().map_err(|err| http_io_error("local_addr", err))?;
        let state = Arc::new(HttpServerState {
            service,
            default_page_size: config.default_page_size,
            default_namespace: config.allow_default_namespace.then(NamespacePath::default),
        });
        let mut api = Router::new()
            .route("/healthz", get(health))
            .route("/v1/graphs/{graph_id}/query", post(execute_query))
            .route("/v1/graphs/{graph_id}/queries/{query_id}/cancel", post(cancel_query))
            .layer(DefaultBodyLimit::max(config.max_body_bytes));
        // Outermost, so a preflight is answered before anything else runs, and
        // added before `extra` so node-to-node routes never get CORS headers.
        if let Some(cors) = cors {
            api = api.layer(cors);
        }
        let router = api.with_state(state).merge(extra);
        let handle = axum_server::Handle::new();
        let (task, tls_reload_task) = match config.tls_config_provider.clone() {
            Some(provider) => {
                let generation = provider.generation();
                let rustls_config = RustlsConfig::from_config(http_tls_config(provider.current_server_config()?));
                let reload_config = rustls_config.clone();
                let reload_interval = config.tls_reload_interval;
                let tls_reload_task = tokio::spawn(async move {
                    let mut generation = generation;
                    let mut interval = tokio::time::interval(reload_interval);
                    loop {
                        interval.tick().await;
                        let next_generation = provider.generation();
                        if next_generation == generation {
                            continue;
                        }
                        match provider.current_server_config() {
                            Ok(server_config) => {
                                reload_config.reload_from_config(http_tls_config(server_config));
                                generation = next_generation;
                            }
                            Err(err) => tracing::warn!(
                                target: "hydradb",
                                error = %err,
                                "HTTPS TLS configuration reload failed"
                            ),
                        }
                    }
                });
                let server = axum_server::from_tcp_rustls(listener, rustls_config)
                    .map_err(|err| http_io_error("tls_server", err))?
                    .handle(handle.clone());
                let task = tokio::spawn(async move {
                    server
                        .serve(router.into_make_service())
                        .await
                        .map_err(|err| http_io_error("serve", err))
                });
                (task, Some(tls_reload_task))
            }
            None => {
                let server = axum_server::from_tcp(listener)
                    .map_err(|err| http_io_error("server", err))?
                    .handle(handle.clone());
                let task = tokio::spawn(async move {
                    server
                        .serve(router.into_make_service())
                        .await
                        .map_err(|err| http_io_error("serve", err))
                });
                (task, None)
            }
        };
        Ok(HttpQueryServerHandle {
            local_addr,
            handle,
            task: Some(task),
            tls_reload_task,
            graceful_shutdown_timeout: config.graceful_shutdown_timeout,
        })
    }
}

fn http_tls_config(config: Arc<tokio_rustls::rustls::ServerConfig>) -> Arc<tokio_rustls::rustls::ServerConfig> {
    let mut config = (*config).clone();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(config)
}

struct HttpServerState {
    service: ClientQueryService,
    default_page_size: usize,
    default_namespace: Option<NamespacePath>,
}

#[derive(Deserialize)]
struct HttpQueryRequestBody {
    cell_id: String,
    query: String,
    #[serde(default)]
    query_id: Option<String>,
    #[serde(default)]
    parameters: BTreeMap<String, Box<serde_json::value::RawValue>>,
    #[serde(default)]
    typed_parameters: BTreeMap<String, Box<serde_json::value::RawValue>>,
    #[serde(default)]
    bookmark: Option<String>,
    #[serde(default)]
    read_epoch: Option<u64>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    page_size: Option<usize>,
    #[serde(default)]
    cursor: Option<u64>,
    #[serde(default)]
    consistency: Option<ClientReadConsistency>,
}

#[derive(Serialize)]
struct HttpQueryResponseBody {
    query_id: String,
    columns: Vec<String>,
    rows: Vec<Vec<HttpQueryValue>>,
    read_epoch: Option<u64>,
    next_cursor: Option<u64>,
    bookmark: Option<String>,
    /// The outcome's GQL-status objects (ISO/IEC 39075 §4.9), primary first,
    /// when the engine reports them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    statuses: Vec<HttpGqlStatus>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
enum HttpQueryValue {
    Null,
    VertexId(u64),
    Integer(u64),
    #[serde(rename = "integer")]
    SignedInteger(i64),
    Float(f64),
    Boolean(bool),
    String(String),
    List(Vec<HttpQueryValue>),
    #[cfg(feature = "opencypher")]
    Map(BTreeMap<String, HttpQueryValue>),
    #[cfg(feature = "opencypher")]
    Node {
        id: u64,
        labels: Vec<String>,
        properties: BTreeMap<String, HttpQueryValue>,
    },
    #[cfg(feature = "opencypher")]
    Relationship {
        id: Option<u64>,
        start_node_id: u64,
        end_node_id: u64,
        relationship_type: String,
        properties: BTreeMap<String, HttpQueryValue>,
    },
    Path(QueryPath),
    /// A record (GQL §4.15.4) as a JSON object.
    Record(std::collections::BTreeMap<String, HttpQueryValue>),
    /// Temporal values (GQL §4.16.6) as their ISO 8601 strings.
    Date(String),
    LocalTime(String),
    ZonedTime(String),
    LocalDatetime(String),
    ZonedDatetime(String),
    Duration(String),
    /// An exact decimal (GQL §4.16.5) as its literal.
    Decimal(String),
    /// A byte string (GQL §4.16.4) in hexadecimal.
    Bytes(String),
    #[cfg(feature = "opencypher")]
    BigInteger(String),
    GraphValue(Vec<u8>),
}

#[derive(Serialize)]
struct HttpErrorEnvelope {
    error: HttpErrorBody,
}

#[derive(Serialize)]
struct HttpErrorBody {
    code: &'static str,
    message: String,
    /// The node that owns the cell, on a 421. Serialized only when there is one
    /// — a node that has shed its view of the fleet refuses with no hint at
    /// all, and an absent field says that where a `null` would not.
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    /// The GQL-status object of an engine error: `gql_status`,
    /// `description` and `diagnostic_record`, beside `code` and `message`.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    gql: Option<HttpGqlStatus>,
}

/// A GQL-status object (ISO/IEC 39075 §4.9.2) in an HTTP body.
#[derive(Clone, Serialize)]
struct HttpGqlStatus {
    gql_status: String,
    description: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    diagnostic_record: BTreeMap<String, String>,
}

impl From<&GqlStatusReport> for HttpGqlStatus {
    fn from(status: &GqlStatusReport) -> Self {
        Self {
            gql_status: status.gql_status.clone(),
            description: status.description.clone(),
            diagnostic_record: status.diagnostic.clone(),
        }
    }
}

struct HttpApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    owner: Option<String>,
    authenticate: bool,
    /// The GQL-status object of an engine error (ISO/IEC 39075 §4.9), boxed
    /// to keep this error small.
    gql: Option<Box<GqlStatusReport>>,
}

impl HttpApiError {
    fn unauthenticated() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthenticated",
            message: "valid bearer authentication is required".to_string(),
            owner: None,
            authenticate: true,
            gql: None,
        }
    }

    fn from_graph(error: GraphError) -> Self {
        Self::from_graph_ref(&error)
    }

    fn from_graph_ref(error: &GraphError) -> Self {
        let mut api_error = Self::from_graph_class(error);
        if let GraphError::GqlQuery { status, .. } = error {
            api_error.gql = Some(status.clone());
        }
        api_error
    }

    fn from_graph_class(error: &GraphError) -> Self {
        match error {
            GraphError::GraphScopeAccessDenied { .. } => Self {
                status: StatusCode::FORBIDDEN,
                code: "permission_denied",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::AdmissionRejected { .. } => Self {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "resource_exhausted",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::QueryTimeout { .. } => Self {
                status: StatusCode::REQUEST_TIMEOUT,
                code: "query_timeout",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            // Touch point (c) for HTTP. 421 Misdirected Request is the honest
            // status: the request reached a node that cannot serve it, and the
            // fix is to send it elsewhere. Unlike a Bolt driver an HTTP client
            // has no routing table to discard, so the owner is in the body
            // rather than in a code the client is expected to already know.
            // Forwarding the write over `QueryServiceEndpoint` is the better
            // answer here, and is a deliberate follow-up.
            // Transient and local to this node, so 503 with the standard
            // "come back" semantics rather than the 500 the catch-all would
            // give. HTTP clients do not hold a router list, so unlike Bolt
            // there is nowhere better to point them; the honest answer is that
            // this node cannot serve right now.
            GraphError::RoutingUnavailable { .. } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "routing_unavailable",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::NotCellWriter { owner, .. } => Self {
                status: StatusCode::MISDIRECTED_REQUEST,
                code: "not_cell_writer",
                message: error.to_string(),
                owner: owner.clone(),
                authenticate: false,
                gql: None,
            },
            // Freshness waits, not malformed requests: the same request
            // succeeds once the replica catches up or on a fresh snapshot.
            // 503 so clients and proxies retry, with codes that mirror the
            // Bolt `Neo.TransientError.Transaction.*` mapping for each.
            GraphError::SnapshotAhead { .. } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "bookmark_timeout",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::SnapshotChanged { .. } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "transaction_outdated",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::SnapshotExpired { .. } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "transaction_lease_expired",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::SnapshotUnavailable { .. } => Self {
                status: StatusCode::CONFLICT,
                code: "snapshot_unavailable",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(
                hydradb_graph_provider::GraphProviderError::Conflict { .. }
                | hydradb_graph_provider::GraphProviderError::IdempotencyConflict,
            ) => Self {
                status: StatusCode::CONFLICT,
                code: "mutation_conflict",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(
                hydradb_graph_provider::GraphProviderError::DurabilityUnknown { .. }
                | hydradb_graph_provider::GraphProviderError::DurabilityNotConfirmed,
            ) => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "mutation_outcome_unknown",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(hydradb_graph_provider::GraphProviderError::PartialCompletion { .. }) => Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "mutation_partial_completion",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(
                hydradb_graph_provider::GraphProviderError::BudgetExceeded { .. }
                | hydradb_graph_provider::GraphProviderError::BatchTooLarge { .. },
            ) => Self {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "resource_exhausted",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(
                hydradb_graph_provider::GraphProviderError::Cancelled | hydradb_graph_provider::GraphProviderError::DeadlineExceeded,
            ) => Self {
                status: StatusCode::REQUEST_TIMEOUT,
                code: "query_timeout",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(hydradb_graph_provider::GraphProviderError::InvalidRequest(_)) => Self {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            #[cfg(feature = "datafusion-cypher-engine")]
            GraphError::DataFusionProvider(
                hydradb_graph_provider::GraphProviderError::UnsupportedCapability { .. }
                | hydradb_graph_provider::GraphProviderError::UnsupportedReceiptVersion { .. },
            ) => Self {
                status: StatusCode::BAD_REQUEST,
                code: "unsupported_query",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            // Supported, but a write-back of a property it touches has
            // started and not completed: a retry succeeds once a run of the
            // property completes, where a 400 says the request is wrong.
            GraphError::UnsupportedQuery {
                reason: crate::QueryFailureReason::WriteBackInProgress,
                ..
            }
            | GraphError::GqlQuery {
                reason: crate::QueryFailureReason::WriteBackInProgress,
                ..
            } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "write_back_in_progress",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            // Supported, but the index generation it reads is too far behind
            // the WAL to check until the indexer publishes a newer one: a
            // retry succeeds where a 400 says the request is wrong.
            GraphError::UnsupportedQuery {
                reason: crate::QueryFailureReason::IndexBehind,
                ..
            }
            | GraphError::GqlQuery {
                reason: crate::QueryFailureReason::IndexBehind,
                ..
            } => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "index_behind",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::InvalidKeyComponent { .. }
            | GraphError::UnknownDatabase { .. }
            | GraphError::GraphScopeMismatch { .. }
            | GraphError::MissingQueryParameter { .. }
            | GraphError::QueryParse { .. }
            | GraphError::UnsupportedQuery { .. }
            | GraphError::GqlQuery { .. }
            | GraphError::UnclassifiedQuery { .. }
            | GraphError::BatchValueConflict { .. } => Self {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request",
                message: error.to_string(),
                owner: None,
                authenticate: false,
                gql: None,
            },
            GraphError::CorruptValue { key, reason } => {
                tracing::error!(target: "hydradb", key = %key, reason = %reason, "HTTP data corruption detected");
                Self {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "data_corruption",
                    message: "internal data corruption detected".to_string(),
                    owner: None,
                    authenticate: false,
                    gql: None,
                }
            }
            GraphError::SparseKernel { backend, reason } => {
                tracing::error!(target: "hydradb", backend = backend, reason = %reason, "HTTP sparse kernel execution failed");
                Self {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "kernel_error",
                    message: "sparse traversal kernel execution error".to_string(),
                    owner: None,
                    authenticate: false,
                    gql: None,
                }
            }
            _ => {
                tracing::warn!(target: "hydradb", error = %error, "HTTP suppressed internal graph error");
                Self {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "internal",
                    message: crate::client::suppressed_error_message(error.class()),
                    owner: None,
                    authenticate: false,
                    gql: None,
                }
            }
        }
    }
}

impl IntoResponse for HttpApiError {
    fn into_response(self) -> Response {
        // The owner also goes in a header on a 421, so the HydraDB proxy can
        // retry at the owner from the response head, before any body is read.
        let owner_header = (self.status == StatusCode::MISDIRECTED_REQUEST)
            .then(|| self.owner.as_deref().and_then(|owner| HeaderValue::from_str(owner).ok()))
            .flatten();
        let mut response = (
            self.status,
            Json(HttpErrorEnvelope {
                error: HttpErrorBody {
                    code: self.code,
                    message: self.message,
                    owner: self.owner,
                    gql: self.gql.as_deref().map(HttpGqlStatus::from),
                },
            }),
        )
            .into_response();
        if let Some(owner) = owner_header {
            response.headers_mut().insert(hydradb_protocol::http::GRAPH_OWNER_HEADER, owner);
        }
        if self.authenticate {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer realm=\"slatedb-graph\""));
        }
        response.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({"status": "ok"}))
}

async fn execute_query(
    State(state): State<Arc<HttpServerState>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<HttpQueryRequestBody>,
) -> Response {
    match execute_query_inner(state, graph_id, &headers, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn execute_query_inner(
    state: Arc<HttpServerState>,
    graph_id: String,
    headers: &HeaderMap,
    body: HttpQueryRequestBody,
) -> std::result::Result<Response, HttpApiError> {
    let session = authenticate_http(&state.service, headers)?;
    let scope = http_graph_scope(headers, graph_id, state.default_namespace.as_ref())?;
    let target = ClientQueryTarget::new(scope, body.cell_id).map_err(HttpApiError::from_graph)?;
    // A request without a query_id gets a ULID-based one. The id keys active
    // queries and cursors across every listener of the service, and it is the
    // durable mutation identity the node deduplicates by, so it must never be
    // issued twice by any process on any node, including after a restart.
    let query_id = body.query_id.unwrap_or_else(|| format!("http-query-{}", Ulid::new()));
    if let Some(name) = body.parameters.keys().find(|name| body.typed_parameters.contains_key(*name)) {
        return Err(HttpApiError {
            status: StatusCode::BAD_REQUEST,
            code: "duplicate_parameter",
            message: format!("parameter ${name} occurs in both parameters and typed_parameters"),
            owner: None,
            authenticate: false,
            gql: None,
        });
    }
    let mut parameters = body
        .parameters
        .iter()
        .map(|(name, value)| {
            let value = http_parameter_json(name, value, HttpParameterEncoding::Ordinary, 0)?;
            Ok((name.clone(), http_parameter_to_query_value(name, &value)?))
        })
        .collect::<std::result::Result<BTreeMap<_, _>, HttpApiError>>()?;
    parameters.extend(
        body.typed_parameters
            .iter()
            .map(|(name, value)| {
                let value = http_typed_parameter_json(name, value)?;
                Ok((name.clone(), http_typed_parameter_to_query_value(name, &value)?))
            })
            .collect::<std::result::Result<BTreeMap<_, _>, HttpApiError>>()?,
    );
    let mut request = ClientQueryRequest::new(target, query_id, body.query).with_query_parameters(parameters);
    // query_id is an ephemeral request handle, and the auto-assigned counter
    // restarts at 1 with the process, so it must never become the durable
    // mutation identity. Mint a globally unique one instead, as Bolt does.
    request = request.with_server_generated_mutation_idempotency_key(format!("http-mutation-v1-{}", Ulid::new()));
    let page_size = body.page_size.unwrap_or(state.default_page_size);
    let cursor = body.cursor.map(QueryCursorToken::new);
    #[cfg(feature = "query-telemetry")]
    {
        request.protocol = "http";
    }
    if let Some(value) = headers.get(CORRELATION_ID_HEADER).and_then(|value| value.to_str().ok()) {
        request = request.with_correlation_id(value);
    }
    if let Some(value) = headers.get(CALLER_STEP_HEADER).and_then(|value| value.to_str().ok()) {
        request = request.with_caller_step(value);
    }
    if let Some(consistency) = body.consistency {
        request = request.with_consistency(consistency);
    }
    if body.read_epoch.is_some() {
        let error = GraphError::UnsupportedQuery {
            reason: QueryFailureReason::InvalidRequest,
            dialect: "HTTP",
            feature: "read_epoch is not a storage snapshot selector; use bookmark for causal reads".to_string(),
        };
        state
            .service
            .record_request_failure(crate::QueryFailureStage::Prepare, &error, state.service.cypher_engine());
        state.service.report_rejected_page(
            &request,
            crate::QueryFailureStage::Prepare,
            &error,
            Some(page_size),
            cursor.is_some(),
        );
        return Err(HttpApiError::from_graph(error));
    }
    if let Some(timeout_ms) = body.timeout_ms {
        request = request.with_timeout_ms(timeout_ms);
    }
    if let Some(bookmark) = body.bookmark {
        let bookmark = ClientBookmark::parse(&bookmark).map_err(|error| {
            state.service.report_rejected_page(
                &request,
                crate::QueryFailureStage::Prepare,
                &error,
                Some(page_size),
                cursor.is_some(),
            );
            HttpApiError::from_graph(error)
        })?;
        request = request.after_bookmark(bookmark);
    }
    let runtime_limit_ms = state.service.effective_runtime_limit_ms(request.max_runtime_ms).map_err(|error| {
        state.service.report_rejected_page(
            &request,
            crate::QueryFailureStage::Prepare,
            &error,
            Some(page_size),
            cursor.is_some(),
        );
        HttpApiError::from_graph(error)
    })?;
    request.max_runtime_ms = Some(runtime_limit_ms);
    let query_deadline = Instant::now() + Duration::from_millis(runtime_limit_ms);
    let first_page = state
        .service
        .execute_page(&session, request.clone(), cursor, page_size)
        .await
        .map_err(HttpApiError::from_graph)?;
    if accepts_ndjson(headers) {
        return ndjson_response(
            state.service.clone(),
            session,
            request,
            page_size,
            first_page,
            query_deadline,
            runtime_limit_ms,
        )
        .map_err(HttpApiError::from_graph);
    }
    let serialize_started = Instant::now();
    let rows = first_page.page.rows.len();
    let response = http_query_response(first_page).map_err(HttpApiError::from_graph)?;
    // `Json::into_response` serializes eagerly, so this is the whole encode.
    let response = with_no_store((StatusCode::OK, Json(response)).into_response());
    state.service.record_serialization(serialize_started.elapsed(), rows);
    Ok(response)
}

async fn cancel_query(
    State(state): State<Arc<HttpServerState>>,
    Path((graph_id, query_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let result = async {
        let session = authenticate_http(&state.service, &headers)?;
        let scope = http_graph_scope(&headers, graph_id, state.default_namespace.as_ref())?;
        state
            .service
            .cancel(&session, &scope, &query_id)
            .await
            .map_err(HttpApiError::from_graph)?;
        Ok::<_, HttpApiError>(with_no_store(StatusCode::NO_CONTENT.into_response()))
    }
    .await;
    result.unwrap_or_else(IntoResponse::into_response)
}

fn authenticate_http(service: &ClientQueryService, headers: &HeaderMap) -> std::result::Result<ClientQuerySession, HttpApiError> {
    let value = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(HttpApiError::unauthenticated)?;
    let (scheme, token) = value.split_once(' ').ok_or_else(HttpApiError::unauthenticated)?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(HttpApiError::unauthenticated());
    }
    service
        .authenticate(
            &ClientQueryCredentials::Bearer(token.to_string()),
            &QueryTransportConnectionIdentity::default(),
        )
        .map_err(|_| HttpApiError::unauthenticated())
}

fn http_graph_scope(
    headers: &HeaderMap,
    graph_id: String,
    default_namespace: Option<&NamespacePath>,
) -> std::result::Result<GraphScope, HttpApiError> {
    let namespace = headers
        .get(GRAPH_NAMESPACE_HEADER)
        .map(|value| NamespacePath::parse(value.as_bytes()))
        .transpose()
        .map_err(|error| HttpApiError::from_graph(error.into()))?
        .or_else(|| default_namespace.cloned())
        .ok_or_else(|| HttpApiError {
            status: StatusCode::BAD_REQUEST,
            code: "missing_namespace",
            message: format!("{GRAPH_NAMESPACE_HEADER} header is required"),
            owner: None,
            authenticate: false,
            gql: None,
        })?;
    hydradb_scope::http::http_graph_scope(namespace, &graph_id).map_err(|error| HttpApiError::from_graph(error.into()))
}

fn accepts_ndjson(headers: &HeaderMap) -> bool {
    headers.get_all(ACCEPT).iter().filter_map(|value| value.to_str().ok()).any(|value| {
        value
            .split(',')
            .any(|media_type| media_type.trim().starts_with(NDJSON_CONTENT_TYPE))
    })
}

#[derive(Clone, Copy)]
enum HttpParameterEncoding {
    Ordinary,
    Typed,
}

fn http_parameter_json(
    name: &str,
    raw: &serde_json::value::RawValue,
    encoding: HttpParameterEncoding,
    depth: usize,
) -> std::result::Result<serde_json::Value, HttpApiError> {
    if depth > MAX_HTTP_PARAMETER_DEPTH {
        return Err(invalid_http_parameter(name));
    }
    match raw.get().as_bytes().first() {
        Some(b'[') => serde_json::from_str::<Vec<&serde_json::value::RawValue>>(raw.get())
            .map_err(|_| invalid_http_parameter(name))?
            .into_iter()
            .map(|value| http_parameter_json(name, value, encoding, depth + 1))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(serde_json::Value::Array),
        Some(b'{') => serde_json::from_str::<BTreeMap<String, &serde_json::value::RawValue>>(raw.get())
            .map_err(|_| invalid_http_parameter(name))?
            .into_iter()
            .map(|(key, value)| Ok((key, http_parameter_json(name, value, encoding, depth + 1)?)))
            .collect::<std::result::Result<serde_json::Map<_, _>, HttpApiError>>()
            .map(serde_json::Value::Object),
        _ => {
            if matches!(encoding, HttpParameterEncoding::Ordinary) {
                validate_http_integer_token(name, raw)?;
            }
            serde_json::from_str(raw.get()).map_err(|_| invalid_http_parameter(name))
        }
    }
}

fn http_typed_parameter_json(name: &str, raw: &serde_json::value::RawValue) -> std::result::Result<serde_json::Value, HttpApiError> {
    validate_http_typed_integer_tokens(name, raw, 0)?;
    http_parameter_json(name, raw, HttpParameterEncoding::Typed, 0)
}

fn validate_http_typed_integer_tokens(
    name: &str,
    raw: &serde_json::value::RawValue,
    depth: usize,
) -> std::result::Result<(), HttpApiError> {
    if depth > MAX_HTTP_PARAMETER_DEPTH {
        return Err(invalid_http_parameter(name));
    }
    let fields =
        serde_json::from_str::<BTreeMap<String, &serde_json::value::RawValue>>(raw.get()).map_err(|_| invalid_http_parameter(name))?;
    let kind = fields.get("type").ok_or_else(|| invalid_http_parameter(name))?;
    let kind: String = serde_json::from_str(kind.get()).map_err(|_| invalid_http_parameter(name))?;
    let value = fields.get("value").ok_or_else(|| invalid_http_parameter(name))?;
    match kind.as_str() {
        "integer" | "unsigned" => validate_http_integer_token(name, value),
        "list" => {
            let values =
                serde_json::from_str::<Vec<&serde_json::value::RawValue>>(value.get()).map_err(|_| invalid_http_parameter(name))?;
            values
                .into_iter()
                .try_for_each(|value| validate_http_typed_integer_tokens(name, value, depth + 1))
        }
        _ => Ok(()),
    }
}

fn validate_http_integer_token(name: &str, raw: &serde_json::value::RawValue) -> std::result::Result<(), HttpApiError> {
    let token = raw.get();
    let integer_token = matches!(token.as_bytes().first(), Some(b'-' | b'0'..=b'9')) && !token.contains(['.', 'e', 'E']);
    if integer_token && token.parse::<i64>().is_err() && token.parse::<u64>().is_err() {
        return Err(http_integer_range_error(name, token));
    }
    Ok(())
}

fn http_parameter_to_property(name: &str, value: &serde_json::Value) -> std::result::Result<VertexPropertyValue, HttpApiError> {
    match value {
        serde_json::Value::Bool(value) => Ok(VertexPropertyValue::Bool(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_u64() {
                validate_http_integer_parameter(name, value)?;
                return Ok(VertexPropertyValue::Integer(value));
            }
            if let Some(value) = value.as_i64() {
                return Ok(VertexPropertyValue::from_i64(value));
            }
            if value.is_f64() {
                if let Some(value) = value.as_f64().filter(|value| value.is_finite()) {
                    return Ok(VertexPropertyValue::Float(QueryFloat(value)));
                }
            }
            Err(invalid_http_parameter(name))
        }
        serde_json::Value::String(value) => Ok(VertexPropertyValue::String(value.clone())),
        _ => Err(invalid_http_parameter(name)),
    }
}

fn http_typed_parameter_to_property(name: &str, value: &serde_json::Value) -> std::result::Result<VertexPropertyValue, HttpApiError> {
    let value = VertexPropertyValue::from_typed_json_value(value).map_err(|_| invalid_http_parameter(name))?;
    match &value {
        VertexPropertyValue::Integer(value) => validate_http_integer_parameter(name, *value)?,
        VertexPropertyValue::List(VertexPropertyList::Integer(values)) => {
            for value in values {
                if let VertexPropertyInteger::Unsigned(value) = value {
                    validate_http_integer_parameter(name, *value)?;
                }
            }
        }
        _ => {}
    }
    Ok(value)
}

fn validate_http_integer_parameter(name: &str, value: u64) -> std::result::Result<(), HttpApiError> {
    i64::try_from(value)
        .map(|_| ())
        .map_err(|_| http_integer_range_error(name, &value.to_string()))
}

fn http_integer_range_error(name: &str, value: &str) -> HttpApiError {
    HttpApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_request",
        message: format!(
            "parameter ${name}: integer {value} exceeds the signed 64-bit range ({}..={})",
            i64::MIN,
            i64::MAX
        ),
        owner: None,
        authenticate: false,
        gql: None,
    }
}

fn http_typed_parameter_to_query_value(name: &str, value: &serde_json::Value) -> std::result::Result<QueryParameterValue, HttpApiError> {
    let property = http_typed_parameter_to_property(name, value)?;
    Ok(match property {
        VertexPropertyValue::List(values) => {
            QueryParameterValue::List(values.into_property_values().into_iter().map(QueryParameterValue::Scalar).collect())
        }
        property => QueryParameterValue::Scalar(property),
    })
}

fn http_parameter_to_query_value(name: &str, value: &serde_json::Value) -> std::result::Result<QueryParameterValue, HttpApiError> {
    http_parameter_to_query_value_at_depth(name, value, 0)
}

fn http_parameter_to_query_value_at_depth(
    name: &str,
    value: &serde_json::Value,
    depth: usize,
) -> std::result::Result<QueryParameterValue, HttpApiError> {
    if depth > MAX_HTTP_PARAMETER_DEPTH {
        return Err(invalid_http_parameter(name));
    }
    match value {
        serde_json::Value::Array(values) => values
            .iter()
            .map(|value| http_parameter_to_query_value_at_depth(name, value, depth + 1))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(QueryParameterValue::List),
        serde_json::Value::Object(values) => values
            .iter()
            .map(|(key, value)| Ok((key.clone(), http_parameter_to_query_value_at_depth(name, value, depth + 1)?)))
            .collect::<std::result::Result<BTreeMap<_, _>, HttpApiError>>()
            .map(QueryParameterValue::Map),
        _ => http_parameter_to_property(name, value).map(QueryParameterValue::Scalar),
    }
}

fn invalid_http_parameter(name: &str) -> HttpApiError {
    HttpApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_parameter",
        message: format!(
            "parameter ${name} must contain booleans, signed 64-bit integers, finite floats, strings, lists, or string-keyed maps"
        ),
        owner: None,
        authenticate: false,
        gql: None,
    }
}

fn http_query_response(page: ClientQueryPage) -> Result<HttpQueryResponseBody> {
    Ok(HttpQueryResponseBody {
        query_id: page.query_id,
        columns: page.page.columns.iter().map(|column| column.name.clone()).collect(),
        rows: page
            .page
            .rows
            .iter()
            .map(|row| row.values.iter().map(http_query_value).collect::<Result<Vec<_>>>())
            .collect::<Result<Vec<_>>>()?,
        read_epoch: page.read_epoch,
        next_cursor: page.page.next_cursor.map(|cursor| cursor.offset),
        bookmark: page.bookmark.map(|bookmark| bookmark.encode()),
        statuses: page.page.statuses.iter().map(HttpGqlStatus::from).collect(),
    })
}

fn http_query_value(value: &QueryValue) -> Result<HttpQueryValue> {
    match value {
        QueryValue::Null => Ok(HttpQueryValue::Null),
        QueryValue::VertexId(value) => Ok(HttpQueryValue::VertexId(*value)),
        QueryValue::Count(value) => Ok(HttpQueryValue::Integer(*value)),
        QueryValue::Bool(value) => Ok(HttpQueryValue::Boolean(*value)),
        QueryValue::Float(value) if value.0.is_finite() => Ok(HttpQueryValue::Float(value.0)),
        QueryValue::Float(_) => Err(non_finite_json_error()),
        QueryValue::Property(value) => http_property_value(value),
        QueryValue::List(values) => values
            .iter()
            .map(http_query_value)
            .collect::<Result<Vec<_>>>()
            .map(HttpQueryValue::List),
        QueryValue::Path(path) => Ok(HttpQueryValue::Path(path.as_ref().clone())),
        QueryValue::Record(fields) => fields
            .iter()
            .map(|(name, value)| Ok((name.clone(), http_query_value(value)?)))
            .collect::<Result<std::collections::BTreeMap<_, _>>>()
            .map(HttpQueryValue::Record),
        QueryValue::Decimal(text) => Ok(HttpQueryValue::Decimal(text.clone())),
        QueryValue::Bytes(bytes) => Ok(HttpQueryValue::Bytes(hydradb_cypher_ast::bytes::hex(bytes))),
        QueryValue::Temporal(temporal) => {
            use crate::query::algebra::QueryTemporalKind;
            let text = temporal.text.clone();
            Ok(match temporal.kind {
                QueryTemporalKind::Date { .. } => HttpQueryValue::Date(text),
                QueryTemporalKind::LocalTime { .. } => HttpQueryValue::LocalTime(text),
                QueryTemporalKind::ZonedTime { .. } => HttpQueryValue::ZonedTime(text),
                QueryTemporalKind::LocalDatetime { .. } => HttpQueryValue::LocalDatetime(text),
                QueryTemporalKind::ZonedDatetime { .. } => HttpQueryValue::ZonedDatetime(text),
                QueryTemporalKind::Duration { .. } => HttpQueryValue::Duration(text),
            })
        }
        #[cfg(feature = "opencypher")]
        QueryValue::GraphValue(bytes) => {
            let value = decode_value(bytes).map_err(|error| GraphError::CorruptValue {
                key: "query/graph/http_value".to_string(),
                reason: error.to_string(),
            })?;
            http_graph_value(value)
        }
    }
}

fn http_property_value(value: &VertexPropertyValue) -> Result<HttpQueryValue> {
    Ok(match value {
        VertexPropertyValue::Integer(value) => HttpQueryValue::Integer(*value),
        VertexPropertyValue::SignedInteger(value) => HttpQueryValue::SignedInteger(*value),
        VertexPropertyValue::Bool(value) => HttpQueryValue::Boolean(*value),
        VertexPropertyValue::Float(value) if value.0.is_finite() => HttpQueryValue::Float(value.0),
        VertexPropertyValue::Float(_) => return Err(non_finite_json_error()),
        VertexPropertyValue::String(value) => HttpQueryValue::String(value.clone()),
        VertexPropertyValue::Date(days) => http_date(*days)?,
        VertexPropertyValue::List(values) => HttpQueryValue::List(match values {
            crate::VertexPropertyList::Empty => Vec::new(),
            crate::VertexPropertyList::Integer(values) => values
                .iter()
                .map(|value| match value {
                    crate::VertexPropertyInteger::Unsigned(value) => HttpQueryValue::Integer(*value),
                    crate::VertexPropertyInteger::Signed(value) => HttpQueryValue::SignedInteger(*value),
                })
                .collect(),
            crate::VertexPropertyList::Bool(values) => values.iter().copied().map(HttpQueryValue::Boolean).collect(),
            crate::VertexPropertyList::Float(values) => values
                .iter()
                .map(|value| {
                    value
                        .0
                        .is_finite()
                        .then_some(HttpQueryValue::Float(value.0))
                        .ok_or_else(non_finite_json_error)
                })
                .collect::<Result<Vec<_>>>()?,
            crate::VertexPropertyList::String(values) => values.iter().cloned().map(HttpQueryValue::String).collect(),
            crate::VertexPropertyList::Date(values) => values
                .iter()
                .map(|value| http_property_value(&VertexPropertyValue::Date(*value)))
                .collect::<Result<Vec<_>>>()?,
        }),
    })
}

#[cfg(feature = "opencypher")]
fn http_graph_value(value: CypherValue) -> Result<HttpQueryValue> {
    match value {
        CypherValue::Null | CypherValue::Missing => Ok(HttpQueryValue::Null),
        CypherValue::Boolean(value) => Ok(HttpQueryValue::Boolean(value)),
        CypherValue::Integer(value) => {
            if let Ok(value) = u64::try_from(value) {
                Ok(HttpQueryValue::Integer(value))
            } else if let Ok(value) = i64::try_from(value) {
                Ok(HttpQueryValue::SignedInteger(value))
            } else {
                Ok(HttpQueryValue::BigInteger(value.to_string()))
            }
        }
        CypherValue::Float(value) if value.is_finite() => Ok(HttpQueryValue::Float(value)),
        CypherValue::Float(_) => Err(non_finite_json_error()),
        CypherValue::String(value) => Ok(HttpQueryValue::String(value)),
        CypherValue::Decimal(value) => Ok(HttpQueryValue::Decimal(value)),
        CypherValue::Bytes(value) => Ok(HttpQueryValue::Bytes(hydradb_cypher_ast::bytes::hex(&value))),
        CypherValue::Date(value) => http_date(value.days_since_epoch),
        CypherValue::List(values) => values
            .into_iter()
            .map(http_graph_value)
            .collect::<Result<Vec<_>>>()
            .map(HttpQueryValue::List),
        CypherValue::Map(values) => values
            .into_iter()
            .map(|(key, value)| Ok((key, http_graph_value(value)?)))
            .collect::<Result<BTreeMap<_, _>>>()
            .map(HttpQueryValue::Map),
        CypherValue::Record(values) => values
            .into_iter()
            .map(|(key, value)| Ok((key, http_graph_value(value)?)))
            .collect::<Result<BTreeMap<_, _>>>()
            .map(HttpQueryValue::Record),
        CypherValue::Temporal(value) => Ok(match value {
            hydradb_graph_types::CypherTemporal::Date { text, .. } => HttpQueryValue::Date(text),
            hydradb_graph_types::CypherTemporal::LocalTime { text, .. } => HttpQueryValue::LocalTime(text),
            hydradb_graph_types::CypherTemporal::ZonedTime { text, .. } => HttpQueryValue::ZonedTime(text),
            hydradb_graph_types::CypherTemporal::LocalDateTime { text, .. } => HttpQueryValue::LocalDatetime(text),
            hydradb_graph_types::CypherTemporal::ZonedDateTime { text, .. } => HttpQueryValue::ZonedDatetime(text),
            hydradb_graph_types::CypherTemporal::Duration { text, .. } => HttpQueryValue::Duration(text),
        }),
        CypherValue::Node(id) => Ok(HttpQueryValue::Node {
            id: id.0,
            labels: Vec::new(),
            properties: BTreeMap::new(),
        }),
        CypherValue::NodeEntity(node) => Ok(HttpQueryValue::Node {
            id: node.id.0,
            labels: node.labels,
            properties: node
                .properties
                .into_iter()
                .map(|(key, value)| Ok((key, http_graph_value(value)?)))
                .collect::<Result<BTreeMap<_, _>>>()?,
        }),
        CypherValue::Relationship(relationship) => http_relationship_value(relationship, BTreeMap::new()),
        CypherValue::RelationshipEntity(relationship) => http_relationship_value(relationship.identity, relationship.properties),
        other => hydradb_graph_types::encode_value(&other)
            .map(HttpQueryValue::GraphValue)
            .map_err(|error| GraphError::CorruptValue {
                key: "query/graph/http_value".to_string(),
                reason: error.to_string(),
            }),
    }
}

fn http_date(days_since_epoch: i32) -> Result<HttpQueryValue> {
    crate::core::model::date_iso_string(days_since_epoch)
        .map(HttpQueryValue::Date)
        .ok_or_else(|| GraphError::CorruptValue {
            key: "query/http/date".into(),
            reason: format!("epoch day {days_since_epoch} is outside the supported calendar range"),
        })
}

#[cfg(feature = "opencypher")]
fn http_relationship_value(relationship: RelationshipRef, properties: BTreeMap<String, CypherValue>) -> Result<HttpQueryValue> {
    let id = match relationship.identity() {
        RelationshipIdentity::Identified(id) => Some(id.0),
        RelationshipIdentity::Structural { .. } => None,
    };
    Ok(HttpQueryValue::Relationship {
        id,
        start_node_id: relationship.source().0,
        end_node_id: relationship.destination().0,
        relationship_type: relationship.relationship_type().to_string(),
        properties: properties
            .into_iter()
            .map(|(key, value)| Ok((key, http_graph_value(value)?)))
            .collect::<Result<BTreeMap<_, _>>>()?,
    })
}

fn non_finite_json_error() -> GraphError {
    GraphError::UnsupportedQuery {
        reason: QueryFailureReason::Evaluation,
        dialect: "HttpQueryApi",
        feature: "non-finite floats cannot be represented in JSON".to_string(),
    }
}

struct NdjsonQueryState {
    service: ClientQueryService,
    session: ClientQuerySession,
    request: ClientQueryRequest,
    /// Normalized request matching what `ClientQueryService` stored on the cursor.
    cursor_request: ClientQueryRequest,
    page_size: usize,
    next_cursor: Option<QueryCursorToken>,
    deadline: Instant,
    runtime_limit_ms: u64,
    lines: VecDeque<Bytes>,
    done: bool,
    /// The outcome's GQL-status objects, from the first page; sent in the
    /// summary line.
    statuses: Vec<GqlStatusReport>,
}

impl NdjsonQueryState {
    async fn release_cursor(&mut self) {
        let Some(cursor) = self.next_cursor else {
            return;
        };
        let _ = self
            .service
            .release_server_cursor(&self.session, &self.cursor_request, cursor)
            .await;
        self.next_cursor = None;
    }
}

impl Drop for NdjsonQueryState {
    fn drop(&mut self) {
        let Some(cursor) = self.next_cursor else {
            return;
        };
        let service = self.service.clone();
        let session = self.session.clone();
        let request = self.cursor_request.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = service.release_server_cursor(&session, &request, cursor).await;
            });
        }
    }
}

fn ndjson_response(
    service: ClientQueryService,
    session: ClientQuerySession,
    mut request: ClientQueryRequest,
    page_size: usize,
    first_page: ClientQueryPage,
    deadline: Instant,
    runtime_limit_ms: u64,
) -> Result<Response> {
    request.read_epoch = first_page.read_epoch;
    let mut cursor_request = request.clone();
    super::service::bind_gds_call_parameters(&mut cursor_request)?;
    let mut state = NdjsonQueryState {
        service,
        session,
        request,
        cursor_request,
        page_size,
        next_cursor: first_page.page.next_cursor,
        deadline,
        runtime_limit_ms,
        lines: VecDeque::new(),
        done: false,
        statuses: first_page.page.statuses.clone(),
    };
    enqueue_ndjson_header(&mut state, &first_page)?;
    enqueue_ndjson_rows(&mut state, &first_page)?;
    if state.next_cursor.is_none() {
        enqueue_ndjson_summary(&mut state, first_page.bookmark.as_ref())?;
        state.done = true;
    }
    let stream = stream::unfold(state, |mut state| async move {
        loop {
            if let Some(line) = state.lines.pop_front() {
                return Some((Ok::<_, Infallible>(line), state));
            }
            if state.done {
                return None;
            }
            let remaining_runtime_ms = match remaining_http_runtime_ms(state.deadline, state.runtime_limit_ms) {
                Ok(remaining_runtime_ms) => remaining_runtime_ms,
                Err(error) => {
                    state.release_cursor().await;
                    state.service.report_rejected_page(
                        &state.request,
                        crate::QueryFailureStage::Execute,
                        &error,
                        Some(state.page_size),
                        true,
                    );
                    enqueue_ndjson_error(&mut state, &error);
                    state.done = true;
                    continue;
                }
            };
            state.request.max_runtime_ms = Some(remaining_runtime_ms);
            let cursor = state.next_cursor;
            match state
                .service
                .execute_page(&state.session, state.request.clone(), cursor, state.page_size)
                .await
            {
                Ok(page) => {
                    state.request.read_epoch = page.read_epoch;
                    state.next_cursor = page.page.next_cursor;
                    if let Err(error) = enqueue_ndjson_rows(&mut state, &page) {
                        state.release_cursor().await;
                        enqueue_ndjson_error(&mut state, &error);
                        state.done = true;
                    } else if state.next_cursor.is_none() {
                        if let Err(error) = enqueue_ndjson_summary(&mut state, page.bookmark.as_ref()) {
                            enqueue_ndjson_error(&mut state, &error);
                        }
                        state.done = true;
                    }
                }
                Err(error) => {
                    state.release_cursor().await;
                    enqueue_ndjson_error(&mut state, &error);
                    state.done = true;
                }
            }
        }
    });
    let mut response = Response::new(Body::from_stream(stream));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/x-ndjson; charset=utf-8"));
    Ok(with_no_store(response))
}

fn remaining_http_runtime_ms(deadline: Instant, runtime_limit_ms: u64) -> Result<u64> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(GraphError::QueryTimeout {
            operation: "http_ndjson_query_stream",
            elapsed_ms: runtime_limit_ms,
            limit_ms: runtime_limit_ms,
        });
    }
    Ok(u64::try_from(remaining.as_millis().max(1)).unwrap_or(u64::MAX))
}

fn with_no_store(mut response: Response) -> Response {
    response.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn enqueue_ndjson_header(state: &mut NdjsonQueryState, page: &ClientQueryPage) -> Result<()> {
    enqueue_ndjson(
        state,
        &serde_json::json!({
            "type": "header",
            "query_id": page.query_id,
            "columns": page.page.columns.iter().map(|column| &column.name).collect::<Vec<_>>(),
            "read_epoch": page.read_epoch,
        }),
    )
}

fn enqueue_ndjson_rows(state: &mut NdjsonQueryState, page: &ClientQueryPage) -> Result<()> {
    for row in &page.page.rows {
        let values = row.values.iter().map(http_query_value).collect::<Result<Vec<_>>>()?;
        enqueue_ndjson(state, &serde_json::json!({"type": "row", "values": values}))?;
    }
    Ok(())
}

fn enqueue_ndjson_summary(state: &mut NdjsonQueryState, bookmark: Option<&ClientBookmark>) -> Result<()> {
    let mut summary = serde_json::json!({
        "type": "summary",
        "bookmark": bookmark.map(ClientBookmark::encode),
        "has_more": false,
    });
    if !state.statuses.is_empty() {
        let statuses: Vec<HttpGqlStatus> = state.statuses.iter().map(HttpGqlStatus::from).collect();
        summary["statuses"] = serde_json::to_value(statuses).map_err(|err| GraphError::CorruptValue {
            key: "client/http/ndjson".to_string(),
            reason: err.to_string(),
        })?;
    }
    enqueue_ndjson(state, &summary)
}

fn enqueue_ndjson_error(state: &mut NdjsonQueryState, error: &GraphError) {
    let api_error = HttpApiError::from_graph_ref(error);
    let mut value = serde_json::json!({
        "type": "error",
        "code": api_error.code,
        "message": api_error.message,
    });
    if let Some(status) = &api_error.gql {
        value["gql_status"] = serde_json::json!(status.gql_status);
        value["description"] = serde_json::json!(status.description);
        value["diagnostic_record"] = serde_json::json!(status.diagnostic);
    }
    let _ = enqueue_ndjson(state, &value);
}

fn enqueue_ndjson(state: &mut NdjsonQueryState, value: &serde_json::Value) -> Result<()> {
    let mut line = serde_json::to_vec(value).map_err(|err| GraphError::CorruptValue {
        key: "client/http/ndjson".to_string(),
        reason: err.to_string(),
    })?;
    line.push(b'\n');
    state.lines.push_back(Bytes::from(line));
    Ok(())
}

fn http_io_error(operation: &'static str, error: std::io::Error) -> GraphError {
    GraphError::CorruptValue {
        key: format!("client/http/{operation}"),
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod cors_tests {
    use super::*;

    fn list(origins: &[&str]) -> HttpCorsOrigins {
        HttpCorsOrigins::List(origins.iter().map(|origin| origin.to_string()).collect())
    }

    #[test]
    fn blank_is_disabled_and_star_alone_is_any() {
        assert_eq!(HttpCorsOrigins::parse(""), Ok(HttpCorsOrigins::Disabled));
        assert_eq!(HttpCorsOrigins::parse(" , "), Ok(HttpCorsOrigins::Disabled));
        assert_eq!(HttpCorsOrigins::parse(" * "), Ok(HttpCorsOrigins::Any));
        assert!(HttpCorsOrigins::parse("*, https://app.example.com").is_err());
    }

    #[test]
    fn origins_are_normalized_the_way_browsers_send_them() {
        assert_eq!(
            HttpCorsOrigins::parse("HTTPS://App.Example.com:443/, http://localhost:8765 ,http://[::1]:80, http://localhost:8765/"),
            Ok(list(&["https://app.example.com", "http://localhost:8765", "http://[::1]"]))
        );
    }

    #[test]
    fn values_that_could_never_match_are_refused() {
        for value in [
            "null",
            "app.example.com",
            "ftp://app.example.com",
            "https://app.example.com/viewer",
            "https://app.example.com?x=1",
            "https://user@app.example.com",
            "https://*.example.com",
            "https://app.example.com:notaport",
            "https://app.example.com:0",
            "https://",
        ] {
            assert!(HttpCorsOrigins::parse(value).is_err(), "{value} should be refused");
        }
    }

    #[test]
    fn a_mistyped_list_is_blamed_on_its_separator_or_its_quotes() {
        let refusal = |value: &str| HttpCorsOrigins::parse(value).expect_err("refused").to_string();
        for value in [
            "http://localhost:5173 http://localhost:5174",
            "http://localhost:5173\thttp://localhost:5174",
        ] {
            assert!(refusal(value).ends_with("separate origins with commas"), "{}", refusal(value));
        }
        for value in [
            "\"http://localhost:5173\"",
            "'http://localhost:5173','http://localhost:5174'",
            "\"*\"",
        ] {
            assert!(refusal(value).ends_with("give the origins without quotes"), "{}", refusal(value));
        }
    }

    /// A route that only answers POST, as the query route does, behind the
    /// layer, served over real HTTP.
    async fn serve(origins: HttpCorsOrigins) -> SocketAddr {
        let mut router = Router::new().route(
            "/v1/graphs/{graph_id}/query",
            post(|| async { (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, "Bearer")]) }),
        );
        if let Some(cors) = http_cors_layer(&origins).expect("valid origins") {
            router = router.layer(cors);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move { axum::serve(listener, router).await });
        addr
    }

    async fn preflight(addr: SocketAddr, origin: &str) -> reqwest::Response {
        reqwest::Client::new()
            .request(reqwest::Method::OPTIONS, format!("http://{addr}/v1/graphs/default/query"))
            .header("Origin", origin)
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "authorization,content-type,x-graph-namespace")
            .send()
            .await
            .expect("preflight")
    }

    fn header<'a>(response: &'a reqwest::Response, name: &str) -> Option<&'a str> {
        response.headers().get(name).and_then(|value| value.to_str().ok())
    }

    #[tokio::test]
    async fn a_listed_origin_passes_preflight_and_reads_the_response() {
        let addr = serve(list(&["http://localhost:8765"])).await;

        let response = preflight(addr, "http://localhost:8765").await;
        assert!(response.status().is_success(), "{}", response.status());
        assert_eq!(header(&response, "access-control-allow-origin"), Some("http://localhost:8765"));
        let allowed = header(&response, "access-control-allow-headers").unwrap_or_default();
        for name in ["authorization", "content-type", "x-graph-namespace"] {
            assert!(allowed.contains(name), "{name} missing from {allowed}");
        }
        assert!(header(&response, "access-control-allow-methods")
            .unwrap_or_default()
            .contains("POST"));
        assert_eq!(header(&response, "access-control-max-age"), Some("3600"));
        assert_eq!(header(&response, "access-control-allow-credentials"), None);

        let response = reqwest::Client::new()
            .post(format!("http://{addr}/v1/graphs/default/query"))
            .header("Origin", "http://localhost:8765")
            .send()
            .await
            .expect("query");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(header(&response, "access-control-allow-origin"), Some("http://localhost:8765"));
        let exposed = header(&response, "access-control-expose-headers").unwrap_or_default();
        assert!(
            exposed.contains("www-authenticate") && exposed.contains("x-graph-owner"),
            "{exposed}"
        );
    }

    #[tokio::test]
    async fn an_unlisted_origin_gets_no_allow_origin() {
        let addr = serve(list(&["http://localhost:8765"])).await;
        let response = preflight(addr, "https://elsewhere.example").await;
        assert_eq!(header(&response, "access-control-allow-origin"), None);
    }

    #[tokio::test]
    async fn any_answers_with_a_wildcard() {
        let addr = serve(HttpCorsOrigins::Any).await;
        let response = preflight(addr, "https://elsewhere.example").await;
        assert_eq!(header(&response, "access-control-allow-origin"), Some("*"));
    }

    #[tokio::test]
    async fn disabled_sends_no_cors_headers() {
        let addr = serve(HttpCorsOrigins::Disabled).await;
        let response = preflight(addr, "http://localhost:8765").await;
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(header(&response, "access-control-allow-origin"), None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Freshness errors are retryable 503s whose codes mirror Bolt's
    /// `TransientError` mapping; a genuine client error stays a 400.
    #[test]
    fn freshness_errors_are_retryable_503s() {
        let cases = [
            (
                GraphError::SnapshotAhead {
                    cell_id: "cell-a".into(),
                    read_epoch: 20,
                    current_epoch: 10,
                },
                "bookmark_timeout",
            ),
            (
                GraphError::SnapshotChanged {
                    operation: "artifact-build",
                    cell_id: "cell-a".into(),
                    edge_type: "KNOWS".into(),
                    read_epoch: 5,
                    current_epoch: 15,
                },
                "transaction_outdated",
            ),
            (
                GraphError::SnapshotExpired {
                    cell_id: "cell-a".into(),
                    edge_type: "KNOWS".into(),
                    read_epoch: 5,
                    min_epoch: 15,
                },
                "transaction_lease_expired",
            ),
        ];
        for (error, code) in cases {
            let api_error = HttpApiError::from_graph(error);
            assert_eq!(api_error.status, StatusCode::SERVICE_UNAVAILABLE, "{code}");
            assert_eq!(api_error.code, code);
        }
        let parse = HttpApiError::from_graph(GraphError::MissingQueryParameter {
            dialect: "cypher",
            name: "x".into(),
        });
        assert_eq!(parse.status, StatusCode::BAD_REQUEST);
    }

    /// The catch-all withholds the detail but names the class (#107), so a
    /// client can tell a storage failure from a query bug without server logs.
    #[test]
    fn suppressed_errors_name_their_class_without_leaking_detail() {
        let cases = [
            (
                GraphError::DurabilityUnknown {
                    sequence: 7,
                    message: "secret wal detail".into(),
                },
                "internal query execution error (class storage)",
            ),
            // A routed query names the class the owner reported, not this node's.
            (
                GraphError::RemoteInternal {
                    key: "secret-owner-key".into(),
                    class: "kernel",
                },
                "internal query execution error (class kernel)",
            ),
        ];
        for (error, expected) in cases {
            let api_error = HttpApiError::from_graph(error);
            assert_eq!(api_error.status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(api_error.code, "internal");
            assert_eq!(api_error.message, expected);
        }
    }

    #[cfg(feature = "datafusion-cypher-engine")]
    #[test]
    fn suppressed_provider_errors_name_their_class_without_leaking_detail() {
        use hydradb_graph_provider::GraphProviderError;

        let cases = [
            (
                GraphProviderError::Backend {
                    code: "s3".into(),
                    message: "secret bucket path".into(),
                    retryable: false,
                },
                "internal query execution error (class storage)",
            ),
            (
                GraphProviderError::SnapshotUnavailable,
                "internal query execution error (class freshness)",
            ),
        ];
        for (error, expected) in cases {
            let api_error = HttpApiError::from_graph(GraphError::DataFusionProvider(error));
            assert_eq!(api_error.status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(api_error.code, "internal");
            assert_eq!(api_error.message, expected);
        }
    }

    #[test]
    fn corruption_and_kernel_errors_are_sanitized_and_classified() {
        let cases = [
            (
                GraphError::CorruptValue {
                    key: "secret-storage-key".into(),
                    reason: "secret decoder detail".into(),
                },
                "data_corruption",
                "internal data corruption detected",
            ),
            (
                GraphError::SparseKernel {
                    backend: "internal-backend",
                    reason: "secret matrix dimensions".into(),
                },
                "kernel_error",
                "sparse traversal kernel execution error",
            ),
        ];

        for (error, code, message) in cases {
            let api_error = HttpApiError::from_graph(error);
            assert_eq!(api_error.status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(api_error.code, code);
            assert_eq!(api_error.message, message);
        }
    }
}

#[cfg(test)]
mod mutation_idempotency_tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use tokio::sync::Mutex;
    use ulid::Ulid;

    use super::{ClientHttpServer, HttpQueryServerConfig, GRAPH_NAMESPACE_HEADER};
    use crate::client::service::{ClientQueryService, ClientQueryServiceConfig};
    use crate::{
        GraphId, GraphScope, NamespaceId, NamespacePath, QueryCellClient, QueryColumn, QueryContext, QueryCursorToken, QueryResultPage,
        QueryResultSet, QueryRow, QueryTransportScopeGrant, QueryValue, Result, StaticQueryTransportScopeAuthorizer,
    };

    /// Records the durable mutation identity each query reaches the cell with.
    #[derive(Default)]
    struct IdempotencyKeyRecorder {
        keys: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl QueryCellClient for IdempotencyKeyRecorder {
        async fn execute_cypher_rows(&self, context: QueryContext, _query: &str) -> Result<QueryResultSet> {
            self.keys.lock().await.push(context.idempotency_key);
            Ok(
                QueryResultSet::new(vec![QueryColumn::new("n")], vec![QueryRow::new(vec![QueryValue::Count(1)])])
                    .with_read_epoch(11)
                    .with_storage_sequence(11),
            )
        }

        async fn execute_cypher_rows_page(
            &self,
            context: QueryContext,
            _query: &str,
            _cursor: Option<QueryCursorToken>,
            _page_size: usize,
        ) -> Result<QueryResultPage> {
            self.keys.lock().await.push(context.idempotency_key);
            Ok(QueryResultPage::new(
                vec![QueryColumn::new("n")],
                vec![QueryRow::new(vec![QueryValue::Count(1)])],
                None,
            ))
        }

        async fn current_storage_sequence(&self, _scope: &GraphScope, _cell_id: &str) -> Result<Option<crate::StorageSequence>> {
            Ok(Some(11))
        }
    }

    fn http_service(client: Arc<IdempotencyKeyRecorder>) -> ClientQueryService {
        let scope = GraphScope::new(
            NamespacePath::new([NamespaceId::new("acme").unwrap()]).unwrap(),
            GraphId::new("social").unwrap(),
        );
        let authorizer = StaticQueryTransportScopeAuthorizer::new()
            .with_bearer_grant("http-secret", QueryTransportScopeGrant::read_graph(scope))
            .unwrap();
        ClientQueryService::new(
            client,
            ClientQueryServiceConfig::default()
                .with_required_bearer_token("http-secret")
                .with_scope_authorizer(Arc::new(authorizer)),
        )
        .unwrap()
    }

    /// The auto-assigned `http-query-N` counter restarts with the process and a
    /// caller-supplied `query_id` is only a request handle, so neither may become
    /// the durable mutation identity — that is how a post-restart write collides
    /// with a stale idempotency record and is silently absorbed.
    #[tokio::test]
    async fn http_query_ids_never_become_durable_mutation_identities() {
        let backend = Arc::new(IdempotencyKeyRecorder::default());
        let server = ClientHttpServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            http_service(Arc::clone(&backend)),
            HttpQueryServerConfig::default().insecure_allow_plaintext(),
        )
        .await
        .unwrap();
        let url = format!("http://{}/v1/graphs/social/query", server.local_addr());
        let client = reqwest::Client::new();
        for body in [
            serde_json::json!({ "cell_id": "cell-a", "query": "MATCH (n {id: 1}) RETURN n.id" }),
            serde_json::json!({ "cell_id": "cell-a", "query": "MATCH (n {id: 1}) RETURN n.id" }),
            serde_json::json!({ "cell_id": "cell-a", "query_id": "caller-request-7", "query": "MATCH (n {id: 1}) RETURN n.id" }),
        ] {
            let response = client
                .post(&url)
                .bearer_auth("http-secret")
                .header(GRAPH_NAMESPACE_HEADER, "acme")
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::OK, "{}", response.text().await.unwrap());
        }

        let keys = backend.keys.lock().await;
        assert_eq!(keys.len(), 3);
        assert_ne!(keys[0], keys[1]);
        assert_ne!(keys[2], "caller-request-7");
        for key in keys.iter() {
            let encoded = key
                .strip_prefix("http-mutation-v1-")
                .expect("generated keys use the versioned namespace");
            encoded.parse::<Ulid>().expect("generated key contains a ULID");
        }
        drop(keys);
        server.stop().await.unwrap();
    }
}

#[cfg(test)]
mod ndjson_tests {
    use super::*;
    use async_trait::async_trait;
    use futures::StreamExt;
    use tokio::sync::Notify;

    use crate::client::service::ClientQueryServiceConfig;
    use crate::{
        QueryCellClient, QueryColumn, QueryContext, QueryResultPage, QueryResultSet, QueryRow, QueryTransportScopeGrant,
        StaticQueryTransportScopeAuthorizer,
    };

    struct NdjsonTestClient {
        gate_entered: Option<Arc<Notify>>,
        gate_release: Option<Arc<Notify>>,
        gate_query: Option<&'static str>,
    }

    impl NdjsonTestClient {
        fn simple() -> Self {
            Self {
                gate_entered: None,
                gate_release: None,
                gate_query: None,
            }
        }

        fn gated(gate_query: &'static str, gate_entered: Arc<Notify>, gate_release: Arc<Notify>) -> Self {
            Self {
                gate_entered: Some(gate_entered),
                gate_release: Some(gate_release),
                gate_query: Some(gate_query),
            }
        }
    }

    #[async_trait]
    impl QueryCellClient for NdjsonTestClient {
        async fn execute_cypher_rows(&self, _context: QueryContext, query: &str) -> Result<QueryResultSet> {
            if self.gate_query == Some(query) {
                if let (Some(entered), Some(release)) = (&self.gate_entered, &self.gate_release) {
                    entered.notify_one();
                    release.notified().await;
                }
            }
            Ok(QueryResultSet::new(
                vec![QueryColumn { name: "id".to_string() }],
                vec![
                    QueryRow {
                        values: vec![QueryValue::VertexId(1)],
                    },
                    QueryRow {
                        values: vec![QueryValue::VertexId(2)],
                    },
                ],
            )
            .with_read_epoch(1)
            .with_storage_sequence(1))
        }

        async fn execute_cypher_rows_page(
            &self,
            _context: QueryContext,
            _query: &str,
            _cursor: Option<QueryCursorToken>,
            _page_size: usize,
        ) -> Result<QueryResultPage> {
            unreachable!("ClientQueryService buffers full result sets for server cursors")
        }
    }

    fn test_scope() -> GraphScope {
        hydradb_scope::http::http_graph_scope(NamespacePath::parse(b"acme").unwrap(), "graph-a").unwrap()
    }

    fn cursor_limited_service(client: Arc<NdjsonTestClient>, max_concurrent_queries: usize) -> ClientQueryService {
        let authorizer = StaticQueryTransportScopeAuthorizer::new()
            .with_bearer_grant("http-secret", QueryTransportScopeGrant::read_graph(test_scope()))
            .unwrap();
        ClientQueryService::new(
            client,
            ClientQueryServiceConfig::default()
                .with_required_bearer_token("http-secret")
                .with_scope_authorizer(Arc::new(authorizer))
                .with_max_concurrent_queries(max_concurrent_queries)
                .with_max_page_size(8)
                .with_server_cursor_limits(1, 1 << 20, 60_000),
        )
        .unwrap()
    }

    fn authenticate(service: &ClientQueryService) -> ClientQuerySession {
        service
            .authenticate(
                &ClientQueryCredentials::Bearer("http-secret".to_string()),
                &QueryTransportConnectionIdentity::default(),
            )
            .unwrap()
    }

    fn query_request(query_id: &str, query: &str) -> ClientQueryRequest {
        ClientQueryRequest::new(ClientQueryTarget::new(test_scope(), "cell-a").unwrap(), query_id, query)
    }

    async fn wait_for_cursor_capacity(service: &ClientQueryService, session: &ClientQuerySession, query_id: &str) -> ClientQueryPage {
        tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                match service
                    .execute_page(session, query_request(query_id, "MATCH (n) RETURN n.id"), None, 1)
                    .await
                {
                    Ok(page) => break page,
                    Err(GraphError::AdmissionRejected {
                        operation: "client_server_cursors",
                        ..
                    }) => tokio::time::sleep(Duration::from_millis(1)).await,
                    Err(error) => panic!("unexpected query error: {error}"),
                }
            }
        })
        .await
        .expect("cursor capacity must be released immediately without waiting for TTL expiry")
    }

    #[tokio::test]
    async fn dropping_an_ndjson_response_releases_its_server_cursor() {
        let service = cursor_limited_service(Arc::new(NdjsonTestClient::simple()), 2);
        let session = authenticate(&service);
        let request = query_request("http-dropped-stream", "MATCH (n) RETURN n.id");
        let first_page = service.execute_page(&session, request.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        drop(
            ndjson_response(
                service.clone(),
                session.clone(),
                request,
                1,
                first_page,
                Instant::now() + Duration::from_secs(1),
                1_000,
            )
            .unwrap(),
        );

        let next_page = wait_for_cursor_capacity(&service, &session, "http-next-stream").await;
        assert!(next_page.page.next_cursor.is_some());
    }

    #[tokio::test]
    async fn dropping_an_ndjson_stream_while_next_page_fetch_is_in_flight_releases_its_server_cursor() {
        let gate_entered = Arc::new(Notify::new());
        let gate_release = Arc::new(Notify::new());
        let service = cursor_limited_service(
            Arc::new(NdjsonTestClient::gated(
                "MATCH (b) RETURN b.id",
                Arc::clone(&gate_entered),
                Arc::clone(&gate_release),
            )),
            1,
        );
        let session = authenticate(&service);

        let request_a = query_request("http-in-flight-drop", "MATCH (n) RETURN n.id");
        let first_page = service.execute_page(&session, request_a.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        let blocker_service = service.clone();
        let blocker_session = session.clone();
        let blocker = tokio::spawn(async move {
            blocker_service
                .execute_page(&blocker_session, query_request("http-blocker", "MATCH (b) RETURN b.id"), None, 1)
                .await
        });
        gate_entered.notified().await;

        let response = ndjson_response(
            service.clone(),
            session.clone(),
            request_a,
            1,
            first_page,
            Instant::now() + Duration::from_secs(5),
            5_000,
        )
        .unwrap();
        let mut body_stream = response.into_body().into_data_stream();

        // Drain the buffered header and first row so the next poll initiates the
        // page-2 `execute_page` fetch, which blocks behind `blocker`.
        let header = body_stream.next().await.unwrap().unwrap();
        let first_row = body_stream.next().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&header).contains("\"type\":\"header\""));
        assert!(String::from_utf8_lossy(&first_row).contains("\"type\":\"row\""));

        let next_fetch = tokio::time::timeout(Duration::from_millis(25), body_stream.next()).await;
        assert!(next_fetch.is_err(), "later-page fetch should still be in flight behind the blocker");

        // Dropping the stream while the later-page fetch is in flight must still
        // release query A's cursor.
        drop(body_stream);
        tokio::task::yield_now().await;

        // Release the blocker: it returns 2 rows with page_size=1, so it can only
        // succeed if query A's cursor was released immediately.
        gate_release.notify_one();
        let blocker_page = tokio::time::timeout(Duration::from_millis(250), blocker)
            .await
            .expect("blocker query must finish")
            .unwrap()
            .expect("blocker must acquire the cursor slot freed by the dropped in-flight stream");
        assert!(blocker_page.page.next_cursor.is_some());
    }

    #[tokio::test]
    async fn ndjson_stream_timeout_releases_its_server_cursor() {
        let service = cursor_limited_service(Arc::new(NdjsonTestClient::simple()), 2);
        let session = authenticate(&service);
        let request = query_request("http-timeout-stream", "MATCH (n) RETURN n.id");
        let first_page = service.execute_page(&session, request.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        let response = ndjson_response(service.clone(), session.clone(), request, 1, first_page, Instant::now(), 1_000).unwrap();
        let mut body_stream = response.into_body().into_data_stream();

        let mut saw_timeout_error = false;
        while let Some(chunk) = body_stream.next().await {
            let chunk = chunk.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("\"code\":\"query_timeout\"") {
                saw_timeout_error = true;
                break;
            }
        }
        assert!(saw_timeout_error, "expired NDJSON stream must emit query_timeout");

        // Verify the cursor was released by the timeout path before the body is even dropped.
        let next_page = service
            .execute_page(&session, query_request("http-after-timeout", "MATCH (n) RETURN n.id"), None, 1)
            .await
            .expect("timeout must release the cursor immediately");
        assert!(next_page.page.next_cursor.is_some());
        drop(body_stream);
    }

    fn parameterized_gds_request(query_id: &str) -> ClientQueryRequest {
        let mut parameters = BTreeMap::new();
        parameters.insert(
            "name".to_string(),
            QueryParameterValue::Scalar(VertexPropertyValue::String("social".to_string())),
        );
        query_request(query_id, "CALL gds.pageRank.stream($name)").with_query_parameters(parameters)
    }

    #[tokio::test]
    async fn dropping_a_parameterized_gds_ndjson_response_releases_its_server_cursor() {
        let service = cursor_limited_service(Arc::new(NdjsonTestClient::simple()), 2);
        let session = authenticate(&service);
        let request = parameterized_gds_request("http-gds-dropped-stream");
        let first_page = service.execute_page(&session, request.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        drop(
            ndjson_response(
                service.clone(),
                session.clone(),
                request,
                1,
                first_page,
                Instant::now() + Duration::from_secs(1),
                1_000,
            )
            .unwrap(),
        );

        let next_page = wait_for_cursor_capacity(&service, &session, "http-gds-next-stream").await;
        assert!(next_page.page.next_cursor.is_some());
    }

    #[tokio::test]
    async fn parameterized_gds_ndjson_stream_timeout_releases_its_server_cursor() {
        let service = cursor_limited_service(Arc::new(NdjsonTestClient::simple()), 2);
        let session = authenticate(&service);
        let request = parameterized_gds_request("http-gds-timeout-stream");
        let first_page = service.execute_page(&session, request.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        let response = ndjson_response(service.clone(), session.clone(), request, 1, first_page, Instant::now(), 1_000).unwrap();
        let mut body_stream = response.into_body().into_data_stream();

        let mut saw_timeout_error = false;
        while let Some(chunk) = body_stream.next().await {
            let chunk = chunk.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("\"code\":\"query_timeout\"") {
                saw_timeout_error = true;
                break;
            }
        }
        assert!(saw_timeout_error, "expired NDJSON stream must emit query_timeout");

        let next_page = service
            .execute_page(&session, query_request("http-gds-after-timeout", "MATCH (n) RETURN n.id"), None, 1)
            .await
            .expect("timeout must release parameterized GDS cursor immediately");
        assert!(next_page.page.next_cursor.is_some());
        drop(body_stream);
    }

    #[tokio::test]
    async fn parameterized_gds_ndjson_stream_completes_under_tight_max_query_bytes() {
        let authorizer = StaticQueryTransportScopeAuthorizer::new()
            .with_bearer_grant("http-secret", QueryTransportScopeGrant::read_graph(test_scope()))
            .unwrap();
        let service = ClientQueryService::new(
            Arc::new(NdjsonTestClient::simple()),
            ClientQueryServiceConfig::default()
                .with_required_bearer_token("http-secret")
                .with_scope_authorizer(Arc::new(authorizer))
                .with_max_query_bytes(64)
                .with_max_page_size(8)
                .with_server_cursor_limits(1, 1 << 20, 60_000),
        )
        .unwrap();
        let session = authenticate(&service);
        let request = parameterized_gds_request("http-gds-tight-limit");
        assert!(request.query.len() <= 64);

        let first_page = service.execute_page(&session, request.clone(), None, 1).await.unwrap();
        assert!(first_page.page.next_cursor.is_some());

        let response = ndjson_response(
            service.clone(),
            session.clone(),
            request,
            1,
            first_page,
            Instant::now() + Duration::from_secs(1),
            1_000,
        )
        .unwrap();
        let mut body_stream = response.into_body().into_data_stream();

        let mut rows = 0;
        let mut saw_summary = false;
        while let Some(chunk) = body_stream.next().await {
            let text = String::from_utf8(chunk.unwrap().to_vec()).unwrap();
            for line in text.lines() {
                assert!(!line.contains("resource_exhausted"), "unexpected error line: {line}");
                if line.contains("\"type\":\"row\"") {
                    rows += 1;
                } else if line.contains("\"type\":\"summary\"") {
                    saw_summary = true;
                }
            }
        }
        assert_eq!(rows, 2);
        assert!(saw_summary, "stream must finish with a summary line");
    }
}
