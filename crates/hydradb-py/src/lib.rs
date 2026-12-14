use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};
use tokio::runtime::{Builder, Runtime};

use hydradb::client::service::{
    ClientBookmark, ClientQueryCredentials, ClientQueryRequest, ClientQueryService,
    ClientQueryServiceConfig, ClientQueryTarget, ClientReadConsistency,
};
use hydradb::{
    GraphId, GraphScope, NamespacePath, QueryParameterValue, QueryValue, VertexPropertyValue,
};

const MAX_PARAM_DEPTH: usize = 64;
static NEXT_PY_QUERY_ID: AtomicU64 = AtomicU64::new(1);

fn py_to_vertex_property(obj: &Bound<'_, PyAny>) -> PyResult<VertexPropertyValue> {
    if let Ok(b) = obj.downcast::<PyBool>() {
        return Ok(VertexPropertyValue::Bool(b.is_true()));
    }
    if let Ok(i) = obj.downcast::<PyInt>() {
        return Ok(VertexPropertyValue::Int(i.extract::<i64>()?));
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

/// Convert HydraDB's `QueryValue` (from `src/client/http.rs`) into native Python objects.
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
        | QueryValue::Decimal(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        QueryValue::Bytes(bytes) | QueryValue::GraphValue(bytes) => {
            Ok(PyBytes::new(py, &bytes).into_any().unbind())
        }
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

#[pyclass]
pub struct HydraClient {
    runtime: Arc<Runtime>,
    service: Arc<ClientQueryService>,
    default_target: ClientQueryTarget,
    credentials: ClientQueryCredentials,
}

#[pymethods]
impl HydraClient {
    /// Execute an OpenCypher query and return a dict: `{"columns": [...], "rows": [...], "bookmark": ..., "read_epoch": ...}`.
    #[pyo3(signature = (
        cypher,
        params = None,
        bookmark = None,
        strong = false,
        timeout_ms = None,
        idempotency_key = None,
        correlation_id = None,
        caller_step = None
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
    ) -> PyResult<PyObject> {
        let query_id = format!("py-query-{}", NEXT_PY_QUERY_ID.fetch_add(1, Ordering::Relaxed));
        let mut req = ClientQueryRequest::new(self.default_target.clone(), query_id, cypher);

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

        let rt = Arc::clone(&self.runtime);
        let svc = Arc::clone(&self.service);
        let creds = self.credentials.clone();

        let outcome = py
            .allow_threads(move || {
                rt.block_on(async move {
                    let session = svc.authenticate(&creds)?;
                    svc.execute(&session, req).await
                })
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let out = PyDict::new(py);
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
}
