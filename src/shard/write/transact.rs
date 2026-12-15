//! The one entry point for a graph write: [`GraphShard::transact`].
//!
//! A write is an attempt: a closure returning a future that opens a `ScopeTxn`, reads, writes
//! and commits. `transact` runs attempts until one commits. It owns
//! everything around the attempt that every write needs and that used to
//! be copied into each write path:
//! - retrying a conflicted commit;
//! - the active-write memory stages;
//! - the attempt, commit and retry counters, and `hydradb.writer.retries` on the
//!   write's span;
//! - the span record of the commit epoch.
//!
//! What an attempt returns says what it did, through [`WriteOutcome`]: did it
//! change the graph, and at which epoch.

use super::*;
use crate::core::memory_diagnostics::{request_estimated_bytes, MemoryDiagnosticGuard, MemoryStage};

/// What a committed write reports to [`GraphShard::transact`].
pub(crate) trait WriteOutcome {
    /// Whether the write changed the graph, as opposed to replaying an
    /// earlier write or finding nothing to do. Counts toward `write_commits`.
    fn changed(&self) -> bool {
        true
    }

    /// The epoch the write committed at, recorded on the write's span.
    fn commit_epoch(&self) -> Option<StorageSequence> {
        None
    }
}

impl WriteOutcome for () {}

impl WriteOutcome for bool {
    fn changed(&self) -> bool {
        *self
    }
}

impl WriteOutcome for usize {
    fn changed(&self) -> bool {
        *self > 0
    }
}

impl WriteOutcome for CommitResult {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        Some(self.epoch)
    }
}

impl WriteOutcome for DeleteResult {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        Some(self.epoch)
    }
}

impl WriteOutcome for VertexCreateResult {
    fn changed(&self) -> bool {
        !self.already_created
    }
}

impl WriteOutcome for RelationshipCreateResult {}

impl WriteOutcome for BulkImportResult {}

impl WriteOutcome for EdgeMutationBatchResult {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        Some(self.end_epoch)
    }
}

impl WriteOutcome for EdgeDeleteBatchResult {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        Some(self.end_epoch)
    }
}

#[cfg(feature = "opencypher")]
impl WriteOutcome for RelationshipDeleteBatchResult {}

impl WriteOutcome for GraphCellDropResult {}

impl WriteOutcome for SegmentCompactionResult {}

impl WriteOutcome for RelationshipImportResult {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        Some(self.end_epoch)
    }
}

#[cfg(feature = "opencypher")]
impl WriteOutcome for OwnedRelationshipSetResult {
    fn changed(&self) -> bool {
        self.applied
    }

    fn commit_epoch(&self) -> Option<StorageSequence> {
        self.applied.then_some(self.storage_sequence)
    }
}

/// A batch of the things a write changed, such as the projections a GDS
/// drop removed.
impl<T> WriteOutcome for Vec<T> {
    fn changed(&self) -> bool {
        !self.is_empty()
    }
}

/// A vertex delete batch: each vertex's result, and the statement's
/// relationship deletes written in the same transaction.
impl WriteOutcome for (Vec<VertexDeleteResult>, RelationshipDeleteBatchResult) {
    fn commit_epoch(&self) -> Option<StorageSequence> {
        self.0.iter().map(|result| result.epoch).max()
    }
}

/// A write whose result is a sequence it allocated, such as a write-back
/// generation.
impl WriteOutcome for StorageSequence {}

impl GraphShard {
    /// Runs `attempt` until it commits, and returns what it committed.
    ///
    /// Writes run concurrently. Their transactions are serializable, and their
    /// commits are ordered by the scope's sequencer. Admission is the write
    /// pipeline the caller runs in. A retryable conflict (see `is_retryable_write_conflict`) runs the attempt
    /// again from the start, up to `GRAPH_TXN_MAX_RETRIES` times. Each attempt
    /// must therefore be a pure function of what it reads: it begins its own
    /// transaction, and nothing it did survives a conflict.
    pub(crate) async fn transact<T: WriteOutcome, F: std::future::Future<Output = Result<T>>>(
        &self,
        cell_id: &str,
        operation: &'static str,
        attempt: impl FnMut() -> F,
    ) -> Result<T> {
        self.transact_within(cell_id, operation, None, attempt).await
    }

    /// [`Self::transact`] for a write that answers a query: each attempt first
    /// checks `budget`, so an expired query stops retrying.
    pub(crate) async fn transact_within<T: WriteOutcome, F: std::future::Future<Output = Result<T>>>(
        &self,
        cell_id: &str,
        operation: &'static str,
        budget: Option<&QueryBudget>,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T> {
        validate_component("cell_id", cell_id)?;
        // One write, however many attempts it takes: retries count apart.
        self.operation_metrics.write_attempts.fetch_add(1, Ordering::Relaxed);
        let _active = ActiveWrite::begin();
        if let Some(pipeline) = super::write_pipeline::current() {
            if pipeline.is_warming() {
                // A transaction inside another write's warm pass: run it
                // once, as part of that pass, and never retry.
                return cancellable(attempt().instrument(tracing::info_span!("storage.txn_warm"))).await;
            }
            if pipeline.wants_warm_pass() {
                // Run the write once outside the execution gate, so the real
                // attempt below finds every block it reads already cached. The
                // warm pass fails at its commit and writes nothing.
                if let Some(budget) = budget {
                    budget.check(operation)?;
                }
                let warm = pipeline.begin_warm_pass();
                let _ = cancellable(attempt().instrument(tracing::info_span!("storage.txn_warm"))).await;
                drop(warm);
            }
            cancellable(pipeline.acquire_execution()).await?;
        }
        let mut retries = super::WriteRetryCount::new();
        for retry in 0..GRAPH_TXN_MAX_RETRIES {
            if let Some(budget) = budget {
                budget.check(operation)?;
            }
            // Outside a write pipeline, reads see only durable rows: let the
            // writes before this one become durable before it reads.
            self.storage.await_prior_write_durability().await?;
            match cancellable(attempt().instrument(tracing::info_span!("storage.txn"))).await {
                Err(error) if is_retryable_write_conflict(&error) && retry + 1 < GRAPH_TXN_MAX_RETRIES => {
                    retries.note_retry();
                    self.operation_metrics.write_retries.fetch_add(1, Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
                Ok(outcome) => {
                    if outcome.changed() {
                        self.operation_metrics.write_commits.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some(epoch) = outcome.commit_epoch() {
                        tracing::Span::current().record("hydradb.commit_epoch", epoch);
                    }
                    return Ok(outcome);
                }
                Err(error) => return Err(error).inspect_err(super::record_error_class),
            }
        }
        Err(GraphError::RetryExhausted {
            operation: "graph transaction",
            attempts: GRAPH_TXN_MAX_RETRIES,
        })
    }
}

/// Runs an attempt until it finishes or the query it answers is cancelled.
/// Dropping the attempt drops its transaction and releases its ticket. An
/// attempt cancelled while its commit is in flight may still land; the
/// write's idempotency key makes the client's retry safe.
async fn cancellable<T>(attempt: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match crate::QueryCancellationToken::current() {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => Err(GraphError::QueryTimeout {
                operation: "query_cancelled",
                elapsed_ms: 0,
                limit_ms: 0,
            }),
            result = attempt => result,
        },
        None => attempt.await,
    }
}

/// The memory-diagnostic stages of a write running its transactions: its
/// request's estimated bytes under `shard_write_active`, and whether its
/// commits wait for durability inline or hand it to a write pipeline.
struct ActiveWrite {
    _request: MemoryDiagnosticGuard,
    _commits: MemoryDiagnosticGuard,
}

impl ActiveWrite {
    fn begin() -> Self {
        let commits = if super::write_pipeline::current().is_some() {
            MemoryStage::ShardWriteActivePipeline
        } else {
            MemoryStage::ShardWriteActiveInline
        };
        Self {
            _request: MemoryDiagnosticGuard::new(MemoryStage::ShardWriteActive, request_estimated_bytes()),
            _commits: MemoryDiagnosticGuard::new(commits, 0),
        }
    }
}
