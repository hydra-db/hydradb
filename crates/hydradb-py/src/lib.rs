use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};
use tokio::runtime::{Builder, Runtime};

use hydradb::{
    local_object_store, ClientBookmark, ClientQueryCredentials, ClientQueryRequest,
    ClientQueryService, ClientQueryServiceConfig, ClientQueryTarget, ClientReadConsistency,
    CypherEngineMode, GraphId, GraphScope, MutationAtomicityPolicy, NamespacePath,
    QueryCellClient, QueryCursorToken, QueryParameterValue, QueryTransportClientConfig,
    QueryTransportConnectionIdentity, QueryTransportSecret, QueryValue, ScopedRoutedGraphCluster,
    TcpQueryCellClient, VertexPropertyValue,
};

const MAX_PARAM_DEPTH: usize = 64;
static NEXT_PY_QUERY_ID: AtomicU64 = AtomicU64::new(1);

fn py_to_vertex_property(obj: &Bound<'_, PyAny>) -> PyResult<VertexPropertyValue> {
    if let Ok(b) = obj.downcast::<PyBool>() {
        return Ok(VertexPropertyValue::Boolean(b.is_true()));
    }
    if let Ok(i) = obj.downcast::<PyInt>() {
        if let Ok(u) = i.extract::<u64>() {
            return Ok(VertexPropertyValue::Integer(u));
        }
        return Ok(VertexPropertyValue::SignedInteger(i.extract::<i64>()?));
    }
    if let Ok(f) = obj.downcast::<PyFloat>() {
        return Ok(VertexPropertyValue::Float(f.extract::<f64>()?.into()));
    }
    if let Ok(s) = obj.downcast::<PyString>() {
        return Ok(VertexPropertyValue::String(s.to_str()?.to_owned()));
    }
    Err(PyTypeError::new_err(format!(
        "Unsupported property type: {}",
        obj.get_type().name()?
    )))
}

fn py_to_query_param(obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<QueryParameterValue> {
    if depth >= MAX_PARAM_DEPTH {
        return Err(PyValueError::new_err("Query parameter nesting exceeds max depth of 64"));
    }
    if let Ok(dict) = obj.downcast::<PyDict>() {
        let mut map = BTreeMap::new();
        for (k, v) in dict.iter() {
            map.insert(k.extract::<String>()?, py_to_query_param(&v, depth + 1)?);
        }
        Ok(QueryParameterValue::Map(map))
    } else if let Ok(list) = obj.downcast::<PyList>() {
        let mut items = Vec::with_capacity(list.len());
        for item in list.iter() {
            items.push(py_to_query_param(&item, depth + 1)?);
        }
        Ok(QueryParameterValue::List(items))
    } else {
        Ok(QueryParameterValue::Scalar(py_to_vertex_property(obj)?))
    }
}

fn query_value_to_py(py: Python<'_>, val: QueryValue) -> PyResult<PyObject> {
    match val {
        QueryValue::Null => Ok(py.None()),
        QueryValue::VertexId(v) | QueryValue::Integer(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        QueryValue::SignedInteger(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        QueryValue::Float(v) => Ok(f64::from(v).into_pyobject(py)?.into_any().unbind()),
        QueryValue::Boolean(v) => Ok(v.into_pyobject(py)?.to_owned().into_any().unbind()),
        QueryValue::String(v)
        | QueryValue::Date(v)
        | QueryValue::LocalTime(v)
        | QueryValue::ZonedTime(v)
        | QueryValue::LocalDatetime(v)
        | QueryValue::ZonedDatetime(v)
        | QueryValue::Duration(v)
        | QueryValue::Decimal(v)
        | QueryValue::Bytes(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        QueryValue::GraphValue(bytes) => Ok(PyBytes::new(py, &bytes).into_any().unbind()),
        QueryValue::List(items) => {
            let py_list = PyList::empty(py);
            for item in items {
                py_list.append(query_value_to_py(py, item)?)?;
            }
            Ok(py_list.into_any().unbind())
        }
        QueryValue::Record(map) => {
            let py_dict = PyDict::new(py);
            for (k, v) in map {
                py_dict.set_item(k, query_value_to_py(py, v)?)?;
            }
            Ok(py_dict.into_any().unbind())
        }
        #[cfg(feature = "datafusion-cypher-engine")]
        QueryValue::Map(map) => {
            let py_dict = PyDict::new(py);
            for (k, v) in map {
                py_dict.set_item(k, query_value_to_py(py, v)?)?;
            }
            Ok(py_dict.into_any().unbind())
        }
        #[cfg(feature = "datafusion-cypher-engine")]
        QueryValue::Node { id, labels, properties } => {
            let py_dict = PyDict::new(py);
            py_dict.set_item("id", id)?;
            py_dict.set_item("labels", labels)?;
            let props = PyDict::new(py);
            for (k, v) in properties {
                props.set_item(k, query_value_to_py(py, v)?)?;
            }
            py_dict.set_item("properties", props)?;
            Ok(py_dict.into_any().unbind())
        }
        #[cfg(feature = "datafusion-cypher-engine")]
        QueryValue::Relationship {
            id,
            start_node_id,
            end_node_id,
            relationship_type,
            properties,
        } => {
            let py_dict = PyDict::new(py);
            py_dict.set_item("id", id)?;
            py_dict.set_item("start_node_id", start_node_id)?;
            py_dict.set_item("end_node_id", end_node_id)?;
            py_dict.set_item("type", relationship_type)?;
            let props = PyDict::new(py);
            for (k, v) in properties {
                props.set_item(k, query_value_to_py(py, v)?)?;
            }
            py_dict.set_item("properties", props)?;
            Ok(py_dict.into_any().unbind())
        }
        _ => Ok(format!("{val:?}").into_pyobject(py)?.into_any().unbind()),
    }
}

fn parse_engine_mode(mode: Option<&str>) -> PyResult<Option<CypherEngineMode>> {
    match mode {
        None => Ok(None),
        Some("legacy") => Ok(Some(CypherEngineMode::Legacy)),
        Some("experimental") => Ok(Some(CypherEngineMode::Experimental)),
        #[cfg(feature = "datafusion-cypher-engine")]
        Some("datafusion") => Ok(Some(CypherEngineMode::DataFusion)),
        Some(other) => Err(PyValueError::new_err(format!("Unknown cypher_engine: {other}"))),
    }
}

#[pyclass]
pub struct HydraClient {
    runtime: Arc<Runtime>,
    service: ClientQueryService,
    default_target: ClientQueryTarget,
    credentials: ClientQueryCredentials,
    identity: QueryTransportConnectionIdentity,
}

impl HydraClient {
    fn new_runtime() -> PyResult<Arc<Runtime>> {
        Builder::new_multi_thread()
            .thread_stack_size(32 * 1024 * 1024)
            .enable_all()
            .build()
            .map(Arc::new)
            .map_err(|e| PyRuntimeError::new_err(format!("Tokio runtime error: {e}")))
    }

    pub fn from_cell_client(
        runtime: Arc<Runtime>,
        cell_client: Arc<dyn QueryCellClient>,
        namespace: &str,
        graph_id: &str,
        cell_id: &str,
        bearer_token: Option<String>,
        cypher_engine: Option<CypherEngineMode>,
    ) -> PyResult<Self> {
        let ns = NamespacePath::parse(namespace)
            .map_err(|e| PyValueError::new_err(format!("Invalid namespace: {e}")))?;
        let gid = GraphId::new(graph_id)
            .map_err(|e| PyValueError::new_err(format!("Invalid graph_id: {e}")))?;
        let default_target = ClientQueryTarget::new(GraphScope::new(ns, gid), cell_id)
            .map_err(|e| PyValueError::new_err(format!("Invalid target: {e}")))?;

        let mut config = ClientQueryServiceConfig::default()
            .with_mutation_atomicity_policy(MutationAtomicityPolicy::Statement);
        if let Some(engine) = cypher_engine {
            config = config.with_cypher_engine(engine);
        }
        let credentials = match bearer_token {
            Some(token) => {
                config = config.with_required_bearer_token(token.clone());
                ClientQueryCredentials::Bearer(token)
            }
            None => ClientQueryCredentials::None,
        };

        let service = ClientQueryService::new(cell_client, config)
            .map_err(|e| PyRuntimeError::new_err(format!("Service init error: {e}")))?;

         Ok(Self {
            runtime,
            service,
            default_target,
            credentials,
            identity: QueryTransportConnectionIdentity::default(),
        })
    }

    fn build_request(
        &self,
        cypher: String,
        query_id: Option<String>,
        params: Option<&Bound<'_, PyDict>>,
        bookmark: Option<&str>,
        strong: bool,
        timeout_ms: Option<u64>,
        idempotency_key: Option<String>,
        correlation_id: Option<&str>,
        caller_step: Option<&str>,
    ) -> PyResult<ClientQueryRequest> {
        let qid = query_id
            .unwrap_or_else(|| format!("py-query-{}", NEXT_PY_QUERY_ID.fetch_add(1, Ordering::Relaxed)));
        let mut req = ClientQueryRequest::new(self.default_target.clone(), qid, cypher);

        if let Some(dict) = params {
            let mut parsed = BTreeMap::new();
            for (k, v) in dict.iter() {
                parsed.insert(k.extract::<String>()?, py_to_query_param(&v, 0)?);
            }
            req = req.with_query_parameters(parsed);
        }
        if let Some(bm) = bookmark {
            let parsed_bm = ClientBookmark::parse(bm)
                .map_err(|e| PyValueError::new_err(format!("Invalid bookmark: {e}")))?;
            req = req.after_bookmark(parsed_bm);
        }
        req = if strong {
            req.strong()
        } else {
            req.with_consistency(ClientReadConsistency::Causal)
        };
        if let Some(ms) = timeout_ms {
            req = req.with_timeout_ms(ms);
        }
        if let Some(key) = idempotency_key {
            req = req.with_mutation_idempotency_key(key);
        }
        if let Some(cid) = correlation_id {
            req = req.with_correlation_id(cid);
        }
        if let Some(step) = caller_step {
            req = req.with_caller_step(step);
        }
        Ok(req)
    }
}

#[pymethods]
impl HydraClient {
    /// Open an embedded local SlateDB-backed HydraDB instance at `path`.
    #[staticmethod]
    #[pyo3(signature = (
        path,
        namespace = "default",
        graph_id = "default",
        cell_id = "cell-0",
        cypher_engine = None
    ))]
    fn open_local(
        path: String,
        namespace: &str,
        graph_id: &str,
        cell_id: &str,
        cypher_engine: Option<&str>,
    ) -> PyResult<Self> {
        let runtime = Self::new_runtime()?;
        let engine = parse_engine_mode(cypher_engine)?;
        let store_path = PathBuf::from(&path);

        let cluster = runtime
            .block_on(async move {
                let store = local_object_store(&store_path)?;
                ScopedRoutedGraphCluster::open(store).await
            })
            .map_err(|e| PyRuntimeError::new_err(format!("Failed to open local store: {e}")))?;

        Self::from_cell_client(
            Arc::new(cluster),
            namespace,
            graph_id,
            cell_id,
            None,
            engine,
        )
    }

    /// Connect to a remote HydraDB node via TCP query transport (`host:port`).
    #[staticmethod]
    #[pyo3(signature = (
        endpoint,
        namespace = "default",
        graph_id = "default",
        cell_id = "cell-0",
        bearer_token = None,
        cypher_engine = None
    ))]
    fn connect(
        endpoint: String,
        namespace: &str,
        graph_id: &str,
        cell_id: &str,
        bearer_token: Option<String>,
        cypher_engine: Option<&str>,
    ) -> PyResult<Self> {
        let runtime = Self::new_runtime()?;
        let engine = parse_engine_mode(cypher_engine)?;

        let mut transport_cfg = QueryTransportClientConfig::default();
        if let Some(ref token) = bearer_token {
            let secret = QueryTransportSecret::try_new(token.clone())
                .map_err(|e| PyValueError::new_err(format!("Invalid bearer token: {e}")))?;
            transport_cfg = transport_cfg.with_bearer_token(secret);
        }

        let client = TcpQueryCellClient::new(endpoint, transport_cfg)
            .map_err(|e| PyRuntimeError::new_err(format!("TCP client error: {e}")))?;

        Self::from_cell_client(
            Arc::new(client),
            namespace,
            graph_id,
            cell_id,
            bearer_token,
            engine,
        )
    }

    fn metrics(&self, py: Python<'_>) -> PyResult<PyObject> {
        let snap = self.service.metrics();
        let out = PyDict::new(py);
        out.set_item("queries_started", snap.queries_started)?;
        out.set_item("queries_completed", snap.queries_completed)?;
        out.set_item("queries_failed", snap.queries_failed)?;
        out.set_item("rows_returned", snap.rows_returned)?;
        out.set_item("execution_duration_us", snap.execution_duration_us)?;
        Ok(out.into_any().unbind())
    }

    #[pyo3(signature = (
        cypher,
        params = None,
        bookmark = None,
        strong = false,
        timeout_ms = None,
        idempotency_key = None,
        correlation_id = None,
        caller_step = None,
        query_id = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn execute(
        &self,
        py: Python<'_>,
        cypher: String,
        params: Option<&Bound<'_, PyDict>>,
        bookmark: Option<&str>,
        strong: bool,
        timeout_ms: Option<u64>,
        idempotency_key: Option<String>,
        correlation_id: Option<&str>,
        caller_step: Option<&str>,
        query_id: Option<String>,
    ) -> PyResult<PyObject> {
        let req = self.build_request(
            cypher,
            query_id,
            params,
            bookmark,
            strong,
            timeout_ms,
            idempotency_key,
            correlation_id,
            caller_step,
        )?;
        let rt = Arc::clone(&self.runtime);
        let svc = self.service.clone();
        let creds = self.credentials.clone();
        let ident = self.identity.clone();

        let outcome = py
            .allow_threads(move || {
                rt.block_on(async move {
                    let session = svc.authenticate(&creds, &ident)?;
                    svc.execute_rows(&session, req).await
                })
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let out = PyDict::new(py);
        out.set_item("query_id", outcome.query_id)?;
        let columns: Vec<String> = outcome.result.columns.into_iter().map(|c| c.name).collect();
        out.set_item("columns", columns)?;

        let py_rows = PyList::empty(py);
        for row in outcome.result.rows {
            let py_row = PyList::empty(py);
            for cell in row.values {
                py_row.append(query_value_to_py(py, cell)?)?;
            }
            py_rows.append(py_row)?;
        }
        out.set_item("rows", py_rows)?;
        out.set_item("read_epoch", outcome.read_epoch)?;
        out.set_item("bookmark", outcome.bookmark.map(|b| b.encode()))?;
        Ok(out.into_any().unbind())
    }

    #[pyo3(signature = (
        cypher,
        page_size = 256,
        cursor = None,
        params = None,
        bookmark = None,
        strong = false,
        timeout_ms = None,
        query_id = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn execute_page(
        &self,
        py: Python<'_>,
        cypher: String,
        page_size: usize,
        cursor: Option<u64>,
        params: Option<&Bound<'_, PyDict>>,
        bookmark: Option<&str>,
        strong: bool,
        timeout_ms: Option<u64>,
        query_id: Option<String>,
    ) -> PyResult<PyObject> {
        let req = self.build_request(
            cypher,
            query_id,
            params,
            bookmark,
            strong,
            timeout_ms,
            None,
            None,
            None,
        )?;
        let cursor_token = cursor.map(QueryCursorToken::new);
        let rt = Arc::clone(&self.runtime);
        let svc = self.service.clone();
        let creds = self.credentials.clone();
        let ident = self.identity.clone();

        let outcome = py
            .allow_threads(move || {
                rt.block_on(async move {
                    let session = svc.authenticate(&creds, &ident)?;
                    svc.execute_page(&session, req, cursor_token, page_size).await
                })
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let out = PyDict::new(py);
        out.set_item("query_id", outcome.query_id)?;
        let columns: Vec<String> = outcome.page.columns.into_iter().map(|c| c.name).collect();
        out.set_item("columns", columns)?;

        let py_rows = PyList::empty(py);
        for row in outcome.page.rows {
            let py_row = PyList::empty(py);
            for cell in row.values {
                py_row.append(query_value_to_py(py, cell)?)?;
            }
            py_rows.append(py_row)?;
        }
        out.set_item("rows", py_rows)?;
        out.set_item("next_cursor", outcome.page.next_cursor.map(|c| c.offset))?;
        out.set_item("read_epoch", outcome.read_epoch)?;
        out.set_item("bookmark", outcome.bookmark.map(|b| b.encode()))?;
        Ok(out.into_any().unbind())
    }

    fn cancel(&self, py: Python<'_>, query_id: String) -> PyResult<()> {
        let rt = Arc::clone(&self.runtime);
        let svc = self.service.clone();
        let creds = self.credentials.clone();
        let ident = self.identity.clone();
        let scope = self.default_target.scope.clone();

        py.allow_threads(move || {
            rt.block_on(async move {
                let session = svc.authenticate(&creds, &ident)?;
                svc.cancel(&session, &scope, &query_id).await
            })
        })
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

#[pymodule]
fn _hydradb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<HydraClient>()?;
    Ok(())
}
