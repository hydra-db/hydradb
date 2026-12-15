use crate::core::memory_diagnostics::{request_estimated_bytes, MemoryDiagnosticGuard, MemoryStage, TrackedMemory};
use crate::*;
use slatedb::{config::DurabilityLevel, DbTransaction};
use std::future::Future;
use std::sync::atomic::AtomicU64;
use std::sync::{atomic::Ordering, Arc};
use tokio::sync::OwnedSemaphorePermit;
use tracing::Instrument as _;

pub const MAX_PENDING_DURABLE_WRITES: usize = 16;

/// Writes one scope admits at once, from `GRAPH_WRITE_PIPELINE_DEPTH`; unset is
/// `MAX_PENDING_DURABLE_WRITES`. With `GRAPH_SCOPE_WRITE_PREFETCH`, this is
/// how many writes warm up while one runs.
pub fn write_pipeline_depth() -> usize {
    static DEPTH: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *DEPTH.get_or_init(|| {
        std::env::var("GRAPH_WRITE_PIPELINE_DEPTH")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|depth| *depth > 0)
            .unwrap_or(MAX_PENDING_DURABLE_WRITES)
    })
}

/// How many admitted writes may run their transaction (reads, apply, commit)
/// at once in one scope, from `GRAPH_SCOPE_WRITE_CONCURRENCY`. Unset runs every
/// admitted write at once. `1` runs one transaction at a time, while earlier
/// commits still wait for S3 durability in their own slots.
pub fn scope_write_concurrency() -> usize {
    static CONCURRENCY: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CONCURRENCY.get_or_init(|| {
        std::env::var("GRAPH_SCOPE_WRITE_CONCURRENCY")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|concurrency| *concurrency > 0)
            .map_or(write_pipeline_depth(), |concurrency| concurrency.min(write_pipeline_depth()))
    })
}

/// Whether a write whose transactions are bounded by
/// `GRAPH_SCOPE_WRITE_CONCURRENCY` first runs each transaction once outside
/// the bound, from `GRAPH_SCOPE_WRITE_PREFETCH`. That warm pass reads exactly
/// what the write will read and is never committed, so the real pass, run
/// inside the bound, finds its blocks cached.
pub fn scope_write_prefetch() -> bool {
    static PREFETCH: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PREFETCH.get_or_init(|| std::env::var("GRAPH_SCOPE_WRITE_PREFETCH").is_ok_and(|value| matches!(value.trim(), "1" | "true" | "on")))
}

/// The gate that bounds running transactions, or `None` when admission alone
/// bounds them.
pub fn write_execution_gate() -> Option<Arc<tokio::sync::Semaphore>> {
    let concurrency = scope_write_concurrency();
    (concurrency < write_pipeline_depth()).then(|| Arc::new(tokio::sync::Semaphore::new(concurrency)))
}

/// One write's place under the execution gate.
#[derive(Default)]
enum ExecutionState {
    /// Not yet taken; a write that takes it lazily may still warm up.
    #[default]
    Waiting,
    Held {
        _permit: OwnedSemaphorePermit,
        since: std::time::Instant,
    },
    Finished,
}

struct Execution {
    gate: Option<Arc<tokio::sync::Semaphore>>,
    metrics: Arc<GraphOperationalMetrics>,
    state: std::sync::Mutex<ExecutionState>,
    warming: std::sync::atomic::AtomicBool,
}

impl Execution {
    fn new(shard: &SlateGraphStore) -> Self {
        Self {
            gate: shard.mutation_state().write_execution_gate.clone(),
            metrics: Arc::clone(&shard.mutation_state().operation_metrics),
            state: Default::default(),
            warming: Default::default(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ExecutionState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn acquire(&self) -> Result<()> {
        let Some(gate) = self.gate.as_ref() else {
            return Ok(());
        };
        if !matches!(*self.state(), ExecutionState::Waiting) {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let permit = Arc::clone(gate).acquire_owned().await.map_err(|error| GraphError::CorruptValue {
            key: "write_pipeline/execution".into(),
            reason: error.to_string(),
        })?;
        let mut state = self.state();
        if matches!(*state, ExecutionState::Waiting) {
            self.metrics
                .write_execution_wait_us
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            self.metrics.write_execution_holds.fetch_add(1, Ordering::Relaxed);
            *state = ExecutionState::Held {
                _permit: permit,
                since: std::time::Instant::now(),
            };
        }
        Ok(())
    }

    fn finish(&self) {
        let mut state = self.state();
        if let ExecutionState::Held { since, .. } = &*state {
            self.metrics
                .write_execution_hold_us
                .fetch_add(since.elapsed().as_micros() as u64, Ordering::Relaxed);
        }
        *state = ExecutionState::Finished;
    }
}

/// Clears a write's warm-pass flag however the warm pass ends.
pub struct WarmPass(Arc<WritePipeline>);

impl Drop for WarmPass {
    fn drop(&mut self) {
        self.0.execution.warming.store(false, Ordering::Release);
    }
}

tokio::task_local! {
    static PIPELINE: Arc<WritePipeline>;
}

pub struct WritePipeline {
    writer: TrackedMemory<slatedb::Db>,
    path: String,
    writer_epoch: u64,
    required_sequence: AtomicU64,
    _admission: OwnedSemaphorePermit,
    /// Held while the write runs its transactions, released before the S3 wait.
    execution: Execution,
}

pub fn current() -> Option<Arc<WritePipeline>> {
    PIPELINE.try_with(Arc::clone).ok()
}

pub fn read_durability() -> DurabilityLevel {
    if current().is_some() {
        DurabilityLevel::Memory
    } else {
        DurabilityLevel::Remote
    }
}

pub async fn wait_durable(writer: &slatedb::Db, sequence: u64) -> Result<()> {
    let mut status = writer.subscribe();
    loop {
        if status.borrow_and_update().durable_seq >= sequence {
            return Ok(());
        }
        // Surface the exact closed/fenced error from this writer generation.
        writer.snapshot()?;
        status.changed().await.map_err(|error| GraphError::CorruptValue {
            key: "write_pipeline/durability".into(),
            reason: format!("writer status channel closed: {error}"),
        })?;
    }
}

impl WritePipeline {
    /// Whether this write should warm up before its first transaction:
    /// prefetch is on and it has not yet taken its place under the gate.
    pub fn wants_warm_pass(&self) -> bool {
        scope_write_prefetch()
            && self.execution.gate.is_some()
            && !self.is_warming()
            && matches!(*self.execution.state(), ExecutionState::Waiting)
    }

    /// Marks this write's transactions as a warm pass until the guard drops:
    /// their commit epoch takes no ticket, and their commit fails without
    /// writing anything.
    pub fn begin_warm_pass(self: &Arc<Self>) -> WarmPass {
        self.execution.warming.store(true, Ordering::Release);
        WarmPass(Arc::clone(self))
    }

    /// Whether this pipeline is the one for `storage`'s scope.
    pub fn applies_to(&self, storage: &SlateGraphStore) -> bool {
        self.path == storage.store_path().as_ref()
    }

    /// The writer epoch this write's transactions run on.
    pub fn writer_epoch(&self) -> u64 {
        self.writer_epoch
    }

    pub fn is_warming(&self) -> bool {
        self.execution.warming.load(Ordering::Acquire)
    }

    /// Takes this write's place under the execution gate, if there is one and
    /// it has not taken it yet.
    pub async fn acquire_execution(&self) -> Result<()> {
        self.execution.acquire().await
    }

    fn finish_execution(&self) {
        self.execution.finish();
    }

    fn validate_writer(&self, storage: &SlateGraphStore) -> Result<()> {
        if storage.writer_epoch() != Some(self.writer_epoch) {
            return Err(GraphError::ConditionalWriteConflict {
                operation: "write_pipeline_writer_changed",
                key: self.path.clone(),
            });
        }
        Ok(())
    }

    /// Commits `txn` at its ticket's sequence in a task of its own, once every
    /// earlier ticket has finished.
    pub async fn commit_local(
        self: &Arc<Self>,
        txn: DbTransaction,
        mut ticket: crate::sequencer::Ticket,
    ) -> Result<Option<StorageSequence>> {
        let context = Arc::clone(self);
        let (send, receive) = tokio::sync::oneshot::channel();
        let commit_span = tracing::Span::current();
        // The owned task retains admission, the exact writer and the ticket
        // until durability, even if its client disappears while it waits its
        // turn, during local apply or during the S3 wait.
        tokio::spawn(async move {
            ticket.turn().await;
            ticket.submit();
            let committed = txn
                .commit_with_options(&crate::codec::pinned_write_options(ticket.sequence()))
                .instrument(commit_span)
                .await;
            ticket.finish(&committed);
            match committed {
                Ok(handle) => {
                    let committed = handle.map(|handle| handle.seqnum());
                    if let Some(sequence) = committed {
                        context.required_sequence.fetch_max(sequence, Ordering::AcqRel);
                    }
                    let _ = send.send(Ok(committed));
                    let _durability = MemoryDiagnosticGuard::new(MemoryStage::ShardWriteDurability, 0);
                    let _ = wait_durable(&context.writer, context.required_sequence.load(Ordering::Acquire)).await;
                }
                Err(error) => {
                    let _ = send.send(Err(error.into()));
                }
            }
        });
        receive.await.map_err(|error| GraphError::CorruptValue {
            key: "write_pipeline/local_commit".into(),
            reason: format!("local commit task did not complete: {error}"),
        })?
    }
}

/// Admission context retained by a provider mutation session. Unlike
/// `run_write_pipeline`, the transaction spans several async session calls, so
/// its local durability context is owned explicitly rather than task-locally.
#[cfg(feature = "datafusion-cypher-engine")]
pub async fn begin_datafusion_write_pipeline(shard: &SlateGraphStore) -> Result<Option<Arc<WritePipeline>>> {
    if !shard.mutation_state().await_durable_writes {
        return Ok(None);
    }
    let admission = Arc::clone(&shard.mutation_state().write_pipeline_gate)
        .acquire_owned()
        .await
        .map_err(|error| GraphError::CorruptValue {
            key: "datafusion_cypher/write_pipeline".into(),
            reason: error.to_string(),
        })?;
    let execution = Execution::new(shard);
    execution.acquire().await?;
    let writer = shard.writer()?;
    let snapshot = writer.snapshot()?;
    let writer_epoch = writer.status().current_manifest.writer_epoch();
    Ok(Some(Arc::new(WritePipeline {
        writer,
        writer_epoch,
        path: shard.store_path().to_string(),
        required_sequence: AtomicU64::new(snapshot.seq()),
        _admission: admission,
        execution,
    })))
}

#[cfg(feature = "datafusion-cypher-engine")]
pub async fn commit_datafusion_write_pipeline(
    shard: &SlateGraphStore,
    pipeline: Arc<WritePipeline>,
    txn: crate::ScopeTxn,
) -> Result<Option<StorageSequence>> {
    pipeline.validate_writer(shard)?;
    let (txn, ticket, _) = txn.into_parts()?;
    let committed = pipeline.commit_local(txn, ticket).await;
    pipeline.finish_execution();
    let committed = committed?;
    if let Some(sequence) = committed {
        wait_durable(&pipeline.writer, sequence)
            .await
            .map_err(|error| GraphError::DurabilityUnknown {
                sequence,
                message: error.to_string(),
            })?;
    }
    Ok(committed)
}

impl SlateGraphStore {
    pub async fn await_prior_write_durability(&self) -> Result<()> {
        if !self.mutation_state().await_durable_writes {
            return Ok(());
        }
        if let Some(context) = current().filter(|context| context.path == self.store_path().as_ref()) {
            return context.validate_writer(self);
        }
        // Legacy/maintenance transactions still read Remote. Drain predecessors
        // under their local guard so they never base a new sequence on old data.
        let writer = self.writer()?;
        let mut draining = None;
        let result = async {
            let sequence = writer.snapshot()?.seq();
            // Record only a real drain; an already durable writer waits for nothing.
            if writer.status().durable_seq < sequence {
                draining = Some(MemoryDiagnosticGuard::new(MemoryStage::ShardWritePriorDurability, 0));
            }
            wait_durable(&writer, sequence).await
        }
        .await;
        if result.is_err() {
            self.refresh_writer_fence().await?;
        }
        drop(draining);
        result
    }
}

impl SlateGraphStore {
    pub async fn run_write_pipeline_with<T>(&self, operation: impl Future<Output = Result<T>>, fence_noops: bool) -> Result<T> {
        if !self.mutation_state().await_durable_writes {
            return operation.await;
        }
        if let Some(context) = current().filter(|context| context.path == self.store_path().as_ref()) {
            context.validate_writer(self)?;
            let result = operation.await;
            // A sibling in this context may commit while this call runs, so an
            // advanced sequence does not prove this call committed. Fence every
            // success; no caller nests a fencing family today.
            if fence_noops && result.is_ok() {
                self.refresh_writer_fence().await?;
            }
            return result;
        }
        let waiting = MemoryDiagnosticGuard::new(MemoryStage::ShardWritePipelineWait, request_estimated_bytes());
        if self.mutation_state().write_pipeline_gate.available_permits() == 0 {
            self.mutation_state()
                .operation_metrics
                .backpressure_waits
                .fetch_add(1, Ordering::Relaxed);
        }
        let acquire = Arc::clone(&self.mutation_state().write_pipeline_gate)
            .acquire_owned()
            .instrument(tracing::info_span!("shard.write_pipeline_admission"));
        let admission = match crate::QueryCancellationToken::current() {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(GraphError::QueryTimeout { operation: "query_cancelled", elapsed_ms: 0, limit_ms: 0 }),
                permit = acquire => permit,
            },
            None => acquire.await,
        }
        .map_err(|error| GraphError::CorruptValue {
            key: "write_pipeline/admission".into(),
            reason: error.to_string(),
        })?;
        // With prefetch on, a write takes its place under the execution gate
        // only after its warm pass (see `transact`), or at its first commit.
        let execution = Execution::new(self);
        if !scope_write_prefetch() {
            match crate::QueryCancellationToken::current() {
                Some(token) => tokio::select! {
                    biased;
                    _ = token.cancelled() => return Err(GraphError::QueryTimeout { operation: "query_cancelled", elapsed_ms: 0, limit_ms: 0 }),
                    acquired = execution.acquire() => acquired?,
                },
                None => execution.acquire().await?,
            }
        }
        drop(waiting);
        let writer = self.writer()?;
        let sequence = match writer.snapshot() {
            Ok(snapshot) => snapshot.seq(),
            Err(error) => {
                // Preserve fenced-handle cleanup and re-open backoff. Healthy
                // writers never need a manifest GET at this entry point.
                self.refresh_writer_fence().await?;
                return Err(error.into());
            }
        };
        let writer_epoch = writer.status().current_manifest.writer_epoch();
        let context = Arc::new(WritePipeline {
            writer,
            writer_epoch,
            path: self.store_path().to_string(),
            required_sequence: AtomicU64::new(sequence),
            _admission: admission,
            execution,
        });
        let result = PIPELINE.scope(Arc::clone(&context), operation).await;
        context.finish_execution();
        // A no-op wrote no WAL, so no create-only upload fences it: check the
        // manifest now, after the permit is released, before acknowledging.
        if fence_noops && result.is_ok() && context.required_sequence.load(Ordering::Acquire) == sequence {
            self.refresh_writer_fence().await?;
        }
        // All local guards and the graph admission permit have dropped here.
        // No-op and replay responses also wait for the state they observed.
        let required = context
            .required_sequence
            .load(Ordering::Acquire)
            .max(context.writer.snapshot()?.seq());
        let durable = wait_durable(&context.writer, required)
            .instrument(tracing::info_span!("storage.durability_wait", hydradb.storage_sequence = required));
        match crate::QueryCancellationToken::current() {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(GraphError::QueryTimeout { operation: "query_cancelled", elapsed_ms: 0, limit_ms: 0 }),
                result = durable => result?,
            },
            None => durable.await?,
        }
        result
    }
}
