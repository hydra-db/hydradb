use std::sync::Arc;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use tokio::runtime::{Builder, Runtime};

// Re-exported modules from the root `hydradb` crate (src/lib.rs):
// - hydradb::core::{GraphScope, ...}
// - hydradb::engine::{GraphCluster, ...}
// - hydradb::client::{ClientQueryService, ...}
// - hydradb::shard::{GraphShard, ...}
// - hydradb::sparse_kernel::{...}

#[pyclass]
pub struct HydraEngine {
    runtime: Arc<Runtime>,
    // Hold your initialized cluster/service handle here, e.g.:
    // service: Arc<hydradb::client::ClientQueryService>,
}

#[pymethods]
impl HydraEngine {
    #[new]
    #[pyo3(signature = (store_path, namespace="default", graph_id="default"))]
    fn new(store_path: String, namespace: &str, graph_id: &str) -> PyResult<Self> {
        // Match HydraDB's required 32 MiB stack size for OpenCypher planning/writes
        let runtime = Builder::new_multi_thread()
            .thread_stack_size(32 * 1024 * 1024)
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(format!("Tokio init failed: {e}")))?;

        // Initialize SlateDB / GraphCluster / ClientQueryService inside `runtime.block_on(...)`
        // using `store_path`, `namespace`, and `graph_id`.
        let _ = (store_path, namespace, graph_id);

        Ok(Self {
            runtime: Arc::new(runtime),
        })
    }

    /// Execute an OpenCypher query without holding the Python GIL.
    #[pyo3(signature = (cypher, params_json=None))]
    fn execute(&self, py: Python<'_>, cypher: String, params_json: Option<String>) -> PyResult<String> {
        let rt = Arc::clone(&self.runtime);

        py.allow_threads(move || {
            rt.block_on(async move {
                // Delegate to `ClientQueryService` or `GraphShard::query`
                // and serialize rows/bookmarks back as JSON or Arrow/Python objects.
                let _ = (cypher, params_json);
                Ok("{\"rows\": []}".to_string())
            })
        })
    }
}

/// Module name must match `[tool.maturin] module-name = "hydradb._hydradb"`
#[pymodule]
fn _hydradb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<HydraEngine>()?;
    Ok(())
}
