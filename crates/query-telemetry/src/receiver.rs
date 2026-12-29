use std::{
    env,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use hydradb_pg_usage_report::PgUsageReport;
use hydradb_query_telemetry::{http_url, Error, QueryFailureEvent, MAX_EVENT_BYTES};
use hydradb_usage_report::{UsageReport, MAX_REPORT_BYTES};
use reqwest::{header, Client, Url};
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, watch};

/// One row type the receiver buffers and batch-inserts into its own table.
trait Row: Send + 'static {
    const TABLE: &'static str;
    /// What the batches log as, for operators reading the receiver's output.
    const NAME: &'static str;
    /// The table's `CREATE TABLE IF NOT EXISTS`, for a single server.
    const SCHEMA: &'static str;
    fn row(&self) -> Result<serde_json::Value, Error>;
}

impl Row for QueryFailureEvent {
    const TABLE: &'static str = "query_failures";
    const NAME: &'static str = "query failure";
    const SCHEMA: &'static str = include_str!("schema.sql");

    fn row(&self) -> Result<serde_json::Value, Error> {
        Ok(json!({
            "event_id": self.event_id, "timestamp_unix_ms": self.timestamp_unix_ms,
            "node_id": self.node_id, "namespace": self.namespace, "graph_id": self.graph_id,
            "cell_id": self.cell_id, "engine": self.engine, "stage": self.stage,
            "error_class": self.error_class, "failure_reason": self.failure_reason.as_deref().unwrap_or(""),
            "query": self.query, "elapsed_us": self.elapsed_us, "event": serde_json::to_string(self)?,
        }))
    }
}

impl Row for UsageReport {
    const TABLE: &'static str = "usage_reports";
    const NAME: &'static str = "usage report";
    const SCHEMA: &'static str = include_str!("usage_schema.sql");

    /// The payload is the report re-serialized from its type, not the body as
    /// received: fields this receiver does not know are dropped rather than
    /// stored unchecked.
    fn row(&self) -> Result<serde_json::Value, Error> {
        Ok(json!({
            "report_id": self.report_id, "sent_at_unix_ms": self.sent_at_unix_ms,
            "install_id": self.install_id, "run_id": self.run_id,
            "reason": serde_json::to_value(self.reason)?, "version": self.build.version,
            "payload": serde_json::to_string(self)?,
        }))
    }
}

impl Row for PgUsageReport {
    const TABLE: &'static str = "pg_usage_reports";
    const NAME: &'static str = "pg_hydradb usage report";
    const SCHEMA: &'static str = include_str!("pg_usage_schema.sql");

    /// Re-serialized from its type, as [`UsageReport`]'s is.
    fn row(&self) -> Result<serde_json::Value, Error> {
        Ok(json!({
            "report_id": self.report_id, "sent_at_unix_ms": self.sent_at_unix_ms,
            "install_id": self.install_id, "server_started_at_unix_ms": self.server_started_at_unix_ms,
            "extension_version": self.build.extension_version, "postgres_major": self.build.postgres_major,
            "payload": serde_json::to_string(self)?,
        }))
    }
}

struct Receiver {
    failures: mpsc::Sender<QueryFailureEvent>,
    usage: mpsc::Sender<UsageReport>,
    pg_usage: mpsc::Sender<PgUsageReport>,
    accepted: AtomicU64,
    /// Applies to `/v1/query-failures` only. Usage reports come from every
    /// install, whose binaries cannot keep a token secret, so that route is
    /// open and relies on its size limit, its check, and the queue bound; rate
    /// limits belong at the ingress in front of it.
    authorization: Option<String>,
    failures_healthy: Arc<AtomicBool>,
    usage_healthy: Arc<AtomicBool>,
    pg_usage_healthy: Arc<AtomicBool>,
    inserted: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

impl Receiver {
    fn admit<T>(&self, sender: &mpsc::Sender<T>, item: T) -> StatusCode {
        match sender.try_send(item) {
            Ok(()) => {
                self.accepted.fetch_add(1, Ordering::Relaxed);
                StatusCode::ACCEPTED
            }
            Err(mpsc::error::TrySendError::Full(_)) => StatusCode::TOO_MANY_REQUESTS,
            Err(mpsc::error::TrySendError::Closed(_)) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

struct ClickHouse {
    client: Client,
    url: Url,
    database: String,
    /// The cluster of a replicated ClickHouse, whose tables must exist on
    /// every replica; see [`ClickHouse::create_table`].
    cluster: Option<String>,
}

/// A ClickHouse request failure, classified by whether retrying the same
/// batch can succeed. Transport errors and HTTP 408, 429 and 5xx are
/// retryable — 408 despite being 4xx, because it reports a timeout on the
/// request, not a rejection of it. Other 4xx responses and local
/// serialization failures are not — the same batch would fail the same way,
/// so the worker drops it (counted in [`WorkerStats::dropped`]) instead of
/// wedging on it forever.
#[derive(Debug)]
struct ClickHouseError {
    message: String,
    retryable: bool,
}

impl ClickHouseError {
    fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }

    fn permanent(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }
}

impl std::fmt::Display for ClickHouseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ClickHouseError {}

impl ClickHouse {
    fn from_env() -> Result<Self, Error> {
        let url = http_url(&env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://127.0.0.1:8123".into()))?;
        let database = env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "default".into());
        if database.is_empty() || !database.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err("CLICKHOUSE_DATABASE must contain only ASCII letters, digits and underscores".into());
        }
        let cluster = env::var("CLICKHOUSE_CLUSTER").ok().filter(|cluster| !cluster.is_empty());
        if cluster
            .as_deref()
            .is_some_and(|cluster| !cluster.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'))
        {
            return Err("CLICKHOUSE_CLUSTER must contain only ASCII letters, digits, underscores and hyphens".into());
        }
        let mut headers = header::HeaderMap::new();
        let mut user = header::HeaderValue::from_str(&env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()))?;
        user.set_sensitive(true);
        headers.insert("X-ClickHouse-User", user);
        if let Ok(path) = env::var("CLICKHOUSE_PASSWORD_FILE") {
            let mut password = header::HeaderValue::from_str(std::fs::read_to_string(path)?.trim())?;
            password.set_sensitive(true);
            headers.insert("X-ClickHouse-Key", password);
        }
        let client = Client::builder()
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            client,
            url,
            database,
            cluster,
        })
    }

    async fn request(&self, query: &str, body: String) -> Result<(), ClickHouseError> {
        let response = self
            .client
            .post(self.url.clone())
            .query(&[
                ("database", self.database.as_str()),
                ("query", query),
                ("wait_end_of_query", "1"),
                // An `ON CLUSTER` statement otherwise answers with a status row
                // per replica, which the empty-body check below would refuse.
                // `none` drops the rows but still fails if any replica fails.
                ("distributed_ddl_output_mode", "none"),
            ])
            .header(header::CONTENT_LENGTH, body.len())
            .body(body)
            .send()
            .await
            .map_err(|error| ClickHouseError::retryable(format!("ClickHouse request failed: {}", error.without_url())))?;
        if !response.status().is_success() {
            let status = response.status();
            return Err(ClickHouseError {
                message: format!("ClickHouse returned HTTP {status}"),
                retryable: status == StatusCode::REQUEST_TIMEOUT || status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error(),
            });
        }
        // A successful INSERT/DDL has an empty body. Check it too: an HTTP 200
        // alone is not proof of success with ClickHouse's streaming HTTP API.
        let mut response = response;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| ClickHouseError::retryable(format!("ClickHouse response failed: {}", error.without_url())))?
        {
            if chunk.iter().any(|byte| !byte.is_ascii_whitespace()) {
                return Err(ClickHouseError::retryable("ClickHouse returned an unexpected INSERT/DDL response"));
            }
        }
        Ok(())
    }

    /// A backend availability check, independent of buffered rows, used to
    /// restore table health after a rejected batch without waiting for another
    /// report. It sends an empty `INSERT` into the same table as real inserts,
    /// so it fails when the table is missing or `INSERT` is not permitted and
    /// adds no row. The body must stay empty, as [`request`] requires of a
    /// successful write.
    async fn probe<T: Row>(&self) -> Result<(), ClickHouseError> {
        self.request(&insert_query::<T>(), String::new()).await
    }

    /// One statement per request: ClickHouse's HTTP API runs one at a time.
    async fn initialize(&self) -> Result<(), Error> {
        self.request(&self.create_table::<QueryFailureEvent>(), String::new()).await?;
        self.request(&self.create_table::<UsageReport>(), String::new()).await?;
        self.request(&self.create_table::<PgUsageReport>(), String::new()).await?;
        Ok(())
    }

    /// On a cluster, the table is created `ON CLUSTER` with the replicated
    /// engine, so it exists on every replica and a row inserted through any
    /// of them reaches all. The single-server statement would create a local
    /// table on whichever replica took the request, and inserts and reads
    /// landing on another replica would fail.
    fn create_table<T: Row>(&self) -> String {
        let Some(cluster) = &self.cluster else {
            return T::SCHEMA.to_owned();
        };
        let create = format!("CREATE TABLE IF NOT EXISTS {}", T::TABLE);
        T::SCHEMA
            .replacen(&create, &format!("{create} ON CLUSTER '{cluster}'"), 1)
            .replacen("ENGINE = ReplacingMergeTree", "ENGINE = ReplicatedReplacingMergeTree", 1)
    }

    async fn insert<T: Row>(&self, rows: &[T]) -> Result<(), ClickHouseError> {
        let mut body = String::new();
        for row in rows {
            // A row that cannot be serialized will never insert; classify it
            // permanent so the worker drops the batch instead of retrying it.
            let value = row
                .row()
                .map_err(|error| ClickHouseError::permanent(format!("failed to serialize {} row: {error}", T::NAME)))?;
            body.push_str(
                &serde_json::to_string(&value)
                    .map_err(|error| ClickHouseError::permanent(format!("failed to serialize {} row: {error}", T::NAME)))?,
            );
            body.push('\n');
        }
        self.request(&insert_query::<T>(), body).await
    }
}

/// The `INSERT` statement [`ClickHouse::insert`] and [`ClickHouse::probe`] send.
fn insert_query<T: Row>() -> String {
    format!("INSERT INTO {} FORMAT JSONEachRow", T::TABLE)
}

async fn receive(State(state): State<Arc<Receiver>>, headers: HeaderMap, Json(event): Json<QueryFailureEvent>) -> StatusCode {
    if let Some(expected) = &state.authorization {
        let supplied = headers.get(header::AUTHORIZATION).map(|value| value.as_bytes()).unwrap_or_default();
        if !bool::from(supplied.ct_eq(expected.as_bytes())) {
            return StatusCode::UNAUTHORIZED;
        }
    }
    if event.schema_version != 1 || event.event_id.is_empty() || !matches!(event.stage.as_str(), "prepare" | "execute") {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    state.admit(&state.failures, event)
}

/// `POST /v1/usage`: no token, by design (see [`Receiver::authorization`]).
/// A report that fails [`hydradb_usage_report::validate`] is refused before it
/// is buffered.
async fn receive_usage(State(state): State<Arc<Receiver>>, Json(report): Json<UsageReport>) -> StatusCode {
    if hydradb_usage_report::validate(&report).is_err() {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    state.admit(&state.usage, report)
}

/// `POST /v1/pg-usage`: pg_hydradb's report, open and checked like
/// `/v1/usage`, with [`hydradb_pg_usage_report::validate`].
async fn receive_pg_usage(State(state): State<Arc<Receiver>>, Json(report): Json<PgUsageReport>) -> StatusCode {
    if hydradb_pg_usage_report::validate(&report).is_err() {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    state.admit(&state.pg_usage, report)
}

async fn health(State(state): State<Arc<Receiver>>) -> Json<serde_json::Value> {
    let inserted = state.inserted.load(Ordering::Relaxed);
    let dropped = state.dropped.load(Ordering::Relaxed);
    let failures_healthy = state.failures_healthy.load(Ordering::Relaxed);
    let usage_healthy = state.usage_healthy.load(Ordering::Relaxed);
    let pg_usage_healthy = state.pg_usage_healthy.load(Ordering::Relaxed);
    let queued = |capacity: usize, max: usize| max - capacity;
    Json(json!({"queued": queued(state.failures.capacity(), state.failures.max_capacity())
            + queued(state.usage.capacity(), state.usage.max_capacity())
            + queued(state.pg_usage.capacity(), state.pg_usage.max_capacity()),
        "pending": state.accepted.load(Ordering::Relaxed).saturating_sub(inserted).saturating_sub(dropped),
        "inserted": inserted, "dropped": dropped, "clickhouse_healthy": failures_healthy && usage_healthy && pg_usage_healthy,
        "clickhouse_healthy_by_table": {"query_failures": failures_healthy, "usage_reports": usage_healthy,
            "pg_usage_reports": pg_usage_healthy}}))
}

async fn ready(State(state): State<Arc<Receiver>>) -> StatusCode {
    if state.failures_healthy.load(Ordering::Relaxed)
        && state.usage_healthy.load(Ordering::Relaxed)
        && state.pg_usage_healthy.load(Ordering::Relaxed)
        && state.failures.capacity() > 0
        && state.usage.capacity() > 0
        && state.pg_usage.capacity() > 0
    {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// Counters a worker updates and the health endpoint reads. `healthy` is per
/// table; `inserted` and `dropped` are shared across the three workers.
struct WorkerStats {
    healthy: Arc<AtomicBool>,
    inserted: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

/// Attempts per batch in the final drain flush, after which the batch is
/// dropped so shutdown cannot hang on a failing ClickHouse.
const MAX_DRAIN_ATTEMPTS: usize = 3;

/// Inserts `batch`, retrying retryable failures with backoff (1s, doubling to
/// a 10s cap). A permanent failure drops the batch — counted in
/// `stats.dropped` and logged — so one poisoned batch cannot wedge the worker
/// for every later batch. While not draining, a backoff sleep aborts as soon
/// as `stop` fires, leaving the batch in place for the worker's final drain
/// flush; while draining, retries stop after [`MAX_DRAIN_ATTEMPTS`] attempts
/// and the batch is dropped instead of stalling shutdown. A failed drain
/// (exhausted retries or a permanent rejection) returns an error.
async fn flush<T: Row>(
    clickhouse: &ClickHouse,
    batch: &mut Vec<T>,
    stats: &WorkerStats,
    stop: &mut watch::Receiver<bool>,
    draining: bool,
) -> Result<(), Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let mut delay = Duration::from_secs(1);
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match clickhouse.insert(batch).await {
            Ok(()) => {
                stats.healthy.store(true, Ordering::Relaxed);
                stats.inserted.fetch_add(batch.len() as u64, Ordering::Relaxed);
                batch.clear();
                return Ok(());
            }
            Err(error) if !error.retryable => {
                // ClickHouse answered and rejected this batch (or a row could
                // not be serialized): retrying it cannot succeed. Drop it so
                // later valid batches still flow instead of wedging the worker
                // behind this one. The table stays unhealthy — ClickHouse is
                // still not accepting our writes — until the recovery probe or a
                // later batch succeeds.
                stats.healthy.store(false, Ordering::Relaxed);
                stats.dropped.fetch_add(batch.len() as u64, Ordering::Relaxed);
                eprintln!(
                    "query telemetry: {} batch insert failed permanently ({error}); dropping {} rows",
                    T::NAME,
                    batch.len()
                );
                batch.clear();
                return if draining {
                    Err(format!("{} batch was rejected during shutdown: {error}", T::NAME).into())
                } else {
                    Ok(())
                };
            }
            Err(error) => {
                stats.healthy.store(false, Ordering::Relaxed);
                if draining && attempt >= MAX_DRAIN_ATTEMPTS {
                    stats.dropped.fetch_add(batch.len() as u64, Ordering::Relaxed);
                    eprintln!(
                        "query telemetry: {} batch insert failed ({error}); dropping {} rows after {attempt} attempts during shutdown",
                        T::NAME,
                        batch.len()
                    );
                    batch.clear();
                    return Err(format!("{} batch failed after {attempt} attempts during shutdown: {error}", T::NAME).into());
                }
                eprintln!(
                    "query telemetry: {} batch insert failed ({error}); retaining {} rows for retry",
                    T::NAME,
                    batch.len()
                );
                if draining {
                    tokio::time::sleep(delay).await;
                } else {
                    tokio::select! {
                        _ = stop.changed() => return Ok(()),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
                delay = (delay * 2).min(Duration::from_secs(10));
            }
        }
    }
}

struct WorkerConfig {
    batch_size: usize,
    interval: Duration,
    stats: WorkerStats,
}

async fn worker<T: Row>(
    clickhouse: Arc<ClickHouse>,
    mut receiver: mpsc::Receiver<T>,
    mut stop: watch::Receiver<bool>,
    config: WorkerConfig,
) -> Result<(), Error> {
    let WorkerConfig {
        batch_size,
        interval,
        stats,
    } = config;
    // `flush` watches its own clone of the stop signal, so its backoff sleep
    // can abort on shutdown without consuming the notification this loop
    // selects on.
    let mut flush_stop = stop.clone();
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut batch = Vec::with_capacity(batch_size);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => { receiver.close(); break; }
            _ = tick.tick() => {
                if batch.is_empty() {
                    // A rejected batch leaves the table unhealthy; probe the
                    // backend even while no reports are arriving so health can
                    // recover without waiting for another insert attempt.
                    if !stats.healthy.load(Ordering::Relaxed) {
                        if clickhouse.probe::<T>().await.is_ok() {
                            stats.healthy.store(true, Ordering::Relaxed);
                        }
                        // Reset only after the probe finishes: a slow probe can
                        // outlast the interval, and a stale tick would win the
                        // biased select again before `recv` gets a turn.
                        tick.reset();
                    }
                } else {
                    flush(&clickhouse, &mut batch, &stats, &mut flush_stop, false).await?;
                }
            }
            row = receiver.recv() => match row {
                Some(row) => {
                    batch.push(row);
                    if batch.len() >= batch_size { flush(&clickhouse, &mut batch, &stats, &mut flush_stop, false).await?; }
                }
                None => break,
            }
        }
    }
    let mut drain_error: Option<Error> = None;
    while let Some(row) = receiver.recv().await {
        batch.push(row);
        if batch.len() >= batch_size {
            if let Err(error) = flush(&clickhouse, &mut batch, &stats, &mut flush_stop, true).await {
                drain_error.get_or_insert(error);
            }
        }
    }
    if let Err(error) = flush(&clickhouse, &mut batch, &stats, &mut flush_stop, true).await {
        drain_error.get_or_insert(error);
    }
    match drain_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn positive(name: &str, default: usize, max: usize) -> Result<usize, Error> {
    let value = env::var(name).ok().map(|v| v.parse::<usize>()).transpose()?.unwrap_or(default);
    if value == 0 || value > max {
        return Err(format!("{name} must be in 1..={max}").into());
    }
    Ok(value)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn router(state: Arc<Receiver>) -> Router {
    Router::new()
        .route("/v1/query-failures", post(receive))
        // Its own, smaller limit: a usage report is a few KB, and this route
        // takes no token.
        .route("/v1/usage", post(receive_usage).layer(DefaultBodyLimit::max(MAX_REPORT_BYTES)))
        .route(
            "/v1/pg-usage",
            post(receive_pg_usage).layer(DefaultBodyLimit::max(hydradb_pg_usage_report::MAX_REPORT_BYTES)),
        )
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .layer(DefaultBodyLimit::max(MAX_EVENT_BYTES))
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let address: SocketAddr = env::var("QUERY_TELEMETRY_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:18500".into())
        .parse()?;
    let capacity = positive("QUERY_TELEMETRY_BUFFER_EVENTS", 1024, 16384)?;
    let batch_size = positive("QUERY_TELEMETRY_BATCH_EVENTS", 100, 1024)?;
    let interval = Duration::from_millis(positive("QUERY_TELEMETRY_FLUSH_MS", 1000, 60000)? as u64);
    let token = env::var("QUERY_TELEMETRY_TOKEN_FILE")
        .ok()
        .map(std::fs::read_to_string)
        .transpose()?;
    hydradb_query_telemetry::bearer_headers(token.as_deref())?;
    let clickhouse = Arc::new(ClickHouse::from_env()?);
    clickhouse.initialize().await?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    let (failures, failure_receiver) = mpsc::channel(capacity);
    let (usage, usage_receiver) = mpsc::channel(capacity);
    let (pg_usage, pg_usage_receiver) = mpsc::channel(capacity);
    let (stop, stopping) = watch::channel(false);
    let inserted = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    let state = Arc::new(Receiver {
        failures,
        usage,
        pg_usage,
        accepted: AtomicU64::new(0),
        authorization: token.map(|t| format!("Bearer {}", t.trim())),
        failures_healthy: Arc::new(AtomicBool::new(true)),
        usage_healthy: Arc::new(AtomicBool::new(true)),
        pg_usage_healthy: Arc::new(AtomicBool::new(true)),
        inserted: inserted.clone(),
        dropped: dropped.clone(),
    });
    let config = |healthy| WorkerConfig {
        batch_size,
        interval,
        stats: WorkerStats {
            healthy,
            inserted: inserted.clone(),
            dropped: dropped.clone(),
        },
    };
    let mut failure_task = tokio::spawn(worker(
        clickhouse.clone(),
        failure_receiver,
        stopping.clone(),
        config(state.failures_healthy.clone()),
    ));
    let mut usage_task = tokio::spawn(worker(
        clickhouse.clone(),
        usage_receiver,
        stopping.clone(),
        config(state.usage_healthy.clone()),
    ));
    let mut pg_usage_task = tokio::spawn(worker(
        clickhouse,
        pg_usage_receiver,
        stopping,
        config(state.pg_usage_healthy.clone()),
    ));
    eprintln!("query telemetry receiver listening on {address}");
    let (shutdown, mut shutting_down) = watch::channel(false);
    let server = axum::serve(listener, router(state)).with_graceful_shutdown(async move {
        shutdown_signal().await;
        let _ = shutdown.send(true);
    });
    let server = std::future::IntoFuture::into_future(server);
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => Some(result),
        _ = shutting_down.changed() => None,
    };
    // One deadline covers HTTP connections and both ClickHouse workers.
    let drain = async {
        let http_result = match result {
            Some(result) => result,
            None => server.await,
        };
        let _ = stop.send(true);
        let worker_results = [(&mut failure_task).await, (&mut usage_task).await, (&mut pg_usage_task).await];
        let mut worker_error: Option<Error> = None;
        for result in worker_results {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    worker_error.get_or_insert(error);
                }
                Err(error) => {
                    worker_error.get_or_insert(error.into());
                }
            }
        }
        http_result?;
        if let Some(error) = worker_error {
            return Err(error);
        }
        Ok::<_, Error>(())
    };
    match tokio::time::timeout(Duration::from_secs(30), drain).await {
        Ok(result) => result?,
        Err(_) => {
            failure_task.abort();
            usage_task.abort();
            pg_usage_task.abort();
            return Err("query telemetry shutdown timed out; buffered events were not persisted".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

    /// A row whose `row()` fails when `value` is `None`, to exercise the
    /// serialization-failure path without a real report type.
    struct TestRow {
        value: Option<String>,
    }

    impl TestRow {
        fn good(value: &str) -> Self {
            Self {
                value: Some(value.to_owned()),
            }
        }
    }

    impl Row for TestRow {
        const TABLE: &'static str = "test_rows";
        const NAME: &'static str = "test row";
        const SCHEMA: &'static str = "";

        fn row(&self) -> Result<serde_json::Value, Error> {
            match &self.value {
                Some(value) => Ok(json!({"value": value})),
                None => Err("test serialization failure".into()),
            }
        }
    }

    /// A request the mock received, for asserting on what was sent.
    #[derive(Clone, Debug)]
    struct RecordedRequest {
        query: String,
        body: String,
    }

    /// A scripted ClickHouse HTTP endpoint: each request pops the next status
    /// from `statuses`, or answers `fallback` once the script runs out.
    #[derive(Clone)]
    struct MockClickHouse {
        url: Url,
        statuses: Arc<Mutex<VecDeque<StatusCode>>>,
        fallback: StatusCode,
        body: String,
        requests: Arc<AtomicUsize>,
        recorded: Arc<Mutex<Vec<RecordedRequest>>>,
        /// Requests whose statement contains this text and whose body is empty
        /// (probes) are delayed by `delay_millis`, to simulate a slow probe.
        delay_query: Arc<Mutex<Option<String>>>,
        delay_millis: Arc<AtomicU64>,
        /// While set, inserts into this table answer `404`, as ClickHouse does
        /// for a missing table.
        missing_table: Arc<Mutex<Option<String>>>,
    }

    async fn mock_handler(
        State(mock): State<MockClickHouse>,
        axum::extract::RawQuery(query): axum::extract::RawQuery,
        body: String,
    ) -> (StatusCode, String) {
        mock.requests.fetch_add(1, Ordering::Relaxed);
        let statement = report_query(query.as_deref().unwrap_or_default());
        let is_probe = body.is_empty();
        mock.recorded.lock().unwrap().push(RecordedRequest {
            query: statement.clone(),
            body,
        });
        let delay_query = mock.delay_query.lock().unwrap().clone();
        if is_probe && delay_query.as_deref().is_some_and(|needle| statement.contains(needle)) {
            tokio::time::sleep(Duration::from_millis(mock.delay_millis.load(Ordering::Relaxed))).await;
        }
        let missing_table = mock.missing_table.lock().unwrap().clone();
        if missing_table
            .as_deref()
            .is_some_and(|table| statement.contains(&format!("INSERT INTO {table} ")))
        {
            return (StatusCode::NOT_FOUND, String::new());
        }
        let status = mock.statuses.lock().unwrap().pop_front().unwrap_or(mock.fallback);
        (status, mock.body.clone())
    }

    /// The `query` parameter of a ClickHouse HTTP request's URL query string.
    fn report_query(raw: &str) -> String {
        raw.split('&')
            .find_map(|pair| {
                let (key, value) = pair.split_once('=')?;
                (key == "query").then(|| value.replace('+', " ").replace("%20", " "))
            })
            .unwrap_or_default()
    }

    async fn mock_clickhouse(statuses: Vec<StatusCode>, fallback: StatusCode, body: &str) -> MockClickHouse {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let mock = MockClickHouse {
            url,
            statuses: Arc::new(Mutex::new(statuses.into())),
            fallback,
            body: body.to_owned(),
            requests: Arc::new(AtomicUsize::new(0)),
            recorded: Arc::new(Mutex::new(Vec::new())),
            delay_query: Arc::new(Mutex::new(None)),
            delay_millis: Arc::new(AtomicU64::new(0)),
            missing_table: Arc::new(Mutex::new(None)),
        };
        let app = Router::new().route("/", post(mock_handler)).with_state(mock.clone());
        let _server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        mock
    }

    fn test_clickhouse(mock: &MockClickHouse) -> ClickHouse {
        ClickHouse {
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
            url: mock.url.clone(),
            database: "default".to_owned(),
            cluster: None,
        }
    }

    fn stats() -> WorkerStats {
        WorkerStats {
            healthy: Arc::new(AtomicBool::new(true)),
            inserted: Arc::new(AtomicU64::new(0)),
            dropped: Arc::new(AtomicU64::new(0)),
        }
    }

    fn stop() -> (watch::Sender<bool>, watch::Receiver<bool>) {
        watch::channel(false)
    }

    async fn wait_until(mut condition: impl FnMut() -> bool) {
        for _ in 0..200 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not met within 2s");
    }

    #[tokio::test]
    async fn permanent_4xx_drops_batch_and_later_batches_still_insert() {
        let mock = mock_clickhouse(vec![StatusCode::BAD_REQUEST], StatusCode::OK, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (_stop_tx, mut stop_rx) = stop();
        let mut batch = vec![TestRow::good("a"), TestRow::good("b")];
        flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 2);
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 0);
        assert!(!stats.healthy.load(Ordering::Relaxed));
        assert_eq!(mock.requests.load(Ordering::Relaxed), 1);

        // The worker is not wedged: the next valid batch inserts normally.
        let mut batch = vec![TestRow::good("c")];
        flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 1);
        assert!(stats.healthy.load(Ordering::Relaxed));
        assert_eq!(mock.requests.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn serialization_failure_drops_batch_without_requesting() {
        let mock = mock_clickhouse(vec![], StatusCode::OK, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (_stop_tx, mut stop_rx) = stop();
        let mut batch = vec![TestRow { value: None }];
        flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(mock.requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn retryable_failure_retries_until_success() {
        let mock = mock_clickhouse(vec![StatusCode::INTERNAL_SERVER_ERROR], StatusCode::OK, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (_stop_tx, mut stop_rx) = stop();
        let mut batch = vec![TestRow::good("a")];
        flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 1);
        assert_eq!(mock.requests.load(Ordering::Relaxed), 2);
        assert!(stats.healthy.load(Ordering::Relaxed));
    }

    /// HTTP 408 is a temporary timeout, not a rejection: like 429 and 5xx it
    /// must retry the same batch instead of dropping it.
    #[tokio::test]
    async fn request_timeout_408_is_retried_and_batch_not_dropped() {
        let mock = mock_clickhouse(vec![StatusCode::REQUEST_TIMEOUT], StatusCode::OK, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (_stop_tx, mut stop_rx) = stop();
        let mut batch = vec![TestRow::good("a"), TestRow::good("b")];
        flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
        assert!(batch.is_empty());
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 2);
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 0);
        assert!(stats.healthy.load(Ordering::Relaxed));
        assert_eq!(mock.requests.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn shutdown_aborts_retry_backoff_and_retains_batch() {
        let mock = mock_clickhouse(vec![], StatusCode::INTERNAL_SERVER_ERROR, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (stop_tx, mut stop_rx) = stop();
        let healthy = stats.healthy.clone();
        let inserted = stats.inserted.clone();
        let dropped = stats.dropped.clone();
        let mut batch = vec![TestRow::good("a")];
        let task = tokio::spawn(async move {
            flush(&clickhouse, &mut batch, &stats, &mut stop_rx, false).await.unwrap();
            batch
        });
        wait_until(|| mock.requests.load(Ordering::Relaxed) >= 1).await;
        stop_tx.send(true).unwrap();
        let batch = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("flush should return promptly on shutdown")
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
        assert_eq!(inserted.load(Ordering::Relaxed), 0);
        assert!(!healthy.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn drain_flush_drops_batch_after_bounded_attempts() {
        let mock = mock_clickhouse(vec![], StatusCode::INTERNAL_SERVER_ERROR, "").await;
        let clickhouse = test_clickhouse(&mock);
        let stats = stats();
        let (_stop_tx, mut stop_rx) = stop();
        let mut batch = vec![TestRow::good("a")];
        assert!(flush(&clickhouse, &mut batch, &stats, &mut stop_rx, true).await.is_err());
        assert!(batch.is_empty());
        assert_eq!(mock.requests.load(Ordering::Relaxed), MAX_DRAIN_ATTEMPTS);
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 1);
        assert!(!stats.healthy.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn request_classifies_failures_by_retryability() {
        for (status, retryable) in [
            (StatusCode::BAD_REQUEST, false),
            (StatusCode::NOT_FOUND, false),
            (StatusCode::REQUEST_TIMEOUT, true),
            (StatusCode::FOUND, false),
            (StatusCode::TOO_MANY_REQUESTS, true),
            (StatusCode::INTERNAL_SERVER_ERROR, true),
            (StatusCode::SERVICE_UNAVAILABLE, true),
        ] {
            let mock = mock_clickhouse(vec![status], StatusCode::OK, "").await;
            let clickhouse = test_clickhouse(&mock);
            let error = clickhouse
                .request("INSERT INTO test_rows FORMAT JSONEachRow", String::new())
                .await
                .unwrap_err();
            assert_eq!(error.retryable, retryable, "status {status}");
        }
    }

    #[tokio::test]
    async fn request_rejects_nonempty_success_body_as_retryable() {
        let mock = mock_clickhouse(vec![StatusCode::OK], StatusCode::OK, "unexpected").await;
        let clickhouse = test_clickhouse(&mock);
        let error = clickhouse
            .request("INSERT INTO test_rows FORMAT JSONEachRow", String::new())
            .await
            .unwrap_err();
        assert!(error.retryable);
    }

    #[tokio::test]
    async fn request_treats_transport_errors_as_retryable() {
        // Bind then drop a listener to get an address nothing listens on.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let clickhouse = ClickHouse {
            client: Client::builder().timeout(Duration::from_secs(2)).build().unwrap(),
            url: Url::parse(&format!("http://{address}/")).unwrap(),
            database: "default".to_owned(),
            cluster: None,
        };
        let error = clickhouse
            .request("INSERT INTO test_rows FORMAT JSONEachRow", String::new())
            .await
            .unwrap_err();
        assert!(error.retryable);
    }

    #[tokio::test]
    async fn shutdown_drains_buffered_batch_when_clickhouse_is_healthy() {
        let mock = mock_clickhouse(vec![], StatusCode::OK, "").await;
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        let (stop_tx, stop_rx) = stop();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 100,
                interval: Duration::from_secs(60),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        // Both rows are buffered in the channel before shutdown, so the
        // worker must drain them into one insert rather than aborting.
        sender.send(TestRow::good("a")).await.unwrap();
        sender.send(TestRow::good("b")).await.unwrap();
        drop(sender);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap()
            .unwrap();
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 2);
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 0);
        assert!(stats.healthy.load(Ordering::Relaxed));
        assert_eq!(mock.requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn worker_drops_poisoned_batch_and_processes_the_next_one() {
        let mock = mock_clickhouse(vec![StatusCode::BAD_REQUEST], StatusCode::OK, "").await;
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        let (stop_tx, stop_rx) = stop();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 1,
                interval: Duration::from_secs(60),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        sender.send(TestRow::good("poisoned")).await.unwrap();
        sender.send(TestRow::good("valid")).await.unwrap();
        wait_until(|| stats.inserted.load(Ordering::Relaxed) == 1 && stats.dropped.load(Ordering::Relaxed) == 1).await;
        // Let the worker's drain loop observe the closed channel and finish.
        drop(sender);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn rejected_batch_recovers_health_with_empty_queue() {
        let mock = mock_clickhouse(vec![StatusCode::BAD_REQUEST], StatusCode::OK, "").await;
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        let (stop_tx, stop_rx) = stop();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 1,
                interval: Duration::from_millis(10),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        sender.send(TestRow::good("poisoned")).await.unwrap();
        wait_until(|| stats.dropped.load(Ordering::Relaxed) == 1).await;
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 0);
        // No further reports arrive; the periodic backend probe must restore
        // health once ClickHouse answers again.
        wait_until(|| stats.healthy.load(Ordering::Relaxed)).await;
        drop(sender);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn probe_fails_on_missing_table_and_recovers_when_table_accepts_inserts() {
        let mock = mock_clickhouse(vec![], StatusCode::OK, "").await;
        *mock.missing_table.lock().unwrap() = Some("test_rows".to_owned());
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        let (stop_tx, stop_rx) = stop();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 1,
                interval: Duration::from_millis(10),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        sender.send(TestRow::good("poisoned")).await.unwrap();
        wait_until(|| stats.dropped.load(Ordering::Relaxed) == 1).await;
        assert!(!stats.healthy.load(Ordering::Relaxed));
        mock.recorded.lock().unwrap().clear();
        // The table is missing, so the empty INSERT probe answers 404. Health
        // must stay failed across several probes instead of flipping back.
        wait_until(|| mock.recorded.lock().unwrap().len() >= 3).await;
        assert!(!stats.healthy.load(Ordering::Relaxed));
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 0);
        // Every probe is the same statement as a real insert, with an empty
        // body: an unrelated query would pass while the table is missing.
        let recorded = mock.recorded.lock().unwrap().clone();
        assert!(!recorded.is_empty());
        for request in &recorded {
            assert_eq!(request.query, "INSERT INTO test_rows FORMAT JSONEachRow");
            assert!(request.body.is_empty(), "{request:?}");
        }
        // Once the table accepts writes, the next probe restores readiness
        // without any further reports.
        *mock.missing_table.lock().unwrap() = None;
        wait_until(|| stats.healthy.load(Ordering::Relaxed)).await;
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 0);
        drop(sender);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn slow_probe_does_not_starve_queued_reports() {
        // Every request fails, so the table stays unhealthy and each tick
        // starts a probe, which is delayed far longer than the tick interval.
        let mock = mock_clickhouse(vec![], StatusCode::BAD_REQUEST, "").await;
        mock.delay_millis.store(300, Ordering::Relaxed);
        *mock.delay_query.lock().unwrap() = Some("INSERT INTO test_rows ".to_owned());
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        let (stop_tx, stop_rx) = stop();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 1,
                interval: Duration::from_millis(20),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        sender.send(TestRow::good("poisoned")).await.unwrap();
        wait_until(|| stats.dropped.load(Ordering::Relaxed) == 1).await;
        assert!(!stats.healthy.load(Ordering::Relaxed));
        // Wait until a slow probe is in flight. Without resetting the timer
        // after the probe, the stale tick wins the biased select and starts
        // another slow probe before the queued report is ever received.
        wait_until(|| mock.recorded.lock().unwrap().iter().any(|request| request.body.is_empty())).await;
        sender.send(TestRow::good("valid")).await.unwrap();
        // The in-flight probe takes 300ms; the queued report must be handled
        // right after it, not after another delayed probe.
        tokio::time::timeout(Duration::from_millis(900), async {
            wait_until(|| stats.dropped.load(Ordering::Relaxed) == 2).await;
        })
        .await
        .expect("queued report should be received after the slow probe");
        drop(sender);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn drain_failure_is_not_cleared_by_a_later_successful_batch() {
        let mock = mock_clickhouse(vec![StatusCode::BAD_REQUEST], StatusCode::OK, "").await;
        let clickhouse = Arc::new(test_clickhouse(&mock));
        let stats = stats();
        let (sender, receiver) = mpsc::channel::<TestRow>(4);
        sender.send(TestRow::good("poisoned")).await.unwrap();
        sender.send(TestRow::good("valid")).await.unwrap();
        drop(sender);
        let (stop_tx, stop_rx) = stop();
        stop_tx.send(true).unwrap();
        let task = tokio::spawn(worker(
            clickhouse,
            receiver,
            stop_rx,
            WorkerConfig {
                batch_size: 1,
                interval: Duration::from_secs(60),
                stats: WorkerStats {
                    healthy: stats.healthy.clone(),
                    inserted: stats.inserted.clone(),
                    dropped: stats.dropped.clone(),
                },
            },
        ));
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker should stop promptly")
            .unwrap();
        assert!(result.is_err());
        assert_eq!(stats.inserted.load(Ordering::Relaxed), 1);
        assert_eq!(stats.dropped.load(Ordering::Relaxed), 1);
    }
}
