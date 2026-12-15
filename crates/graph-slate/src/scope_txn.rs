//! A scope write transaction: SlateDB's serializable transaction together
//! with the [`Ticket`] that orders its commit.
//!
//! [`ScopeTxn`] dereferences to [`DbTransaction`], so every helper that only
//! reads and writes keeps taking `&DbTransaction`. Two things are new:
//! - [`ScopeTxn::commit_epoch`] takes the transaction's commit sequence, its
//!   epoch, from the scope's [`Sequencer`] the first time it is asked;
//! - [`ScopeTxn::commit`] commits at exactly that sequence, in ticket order.
//!
//! [`ScopeTxn::read_epoch`] is the snapshot the transaction reads at.
//!
//! Take the epoch as late as the write allows. A ticket holds back every
//! later ticket's commit, though not its reads or its work.
//!
//! [`Sequencer`]: crate::sequencer::Sequencer

use crate::sequencer::Ticket;
use crate::{Result, SlateGraphStore, StorageSequence};
use slatedb::{DbTransaction, IsolationLevel};
use std::ops::Deref;
use std::sync::OnceLock;

pub struct ScopeTxn {
    txn: DbTransaction,
    store: SlateGraphStore,
    ticket: OnceLock<Ticket>,
}

impl Deref for ScopeTxn {
    type Target = DbTransaction;

    fn deref(&self) -> &DbTransaction {
        &self.txn
    }
}

impl SlateGraphStore {
    /// Begins a serializable write transaction on this scope's writer.
    ///
    /// Outside a write pipeline, reads see durable data only. The snapshot can
    /// still include writes committed but not yet durable, for example one
    /// that landed after the caller's last durability wait. SSI never treats
    /// a write inside the snapshot as a conflict, and a durable-only read
    /// cannot see it, so the transaction could overwrite it from stale data.
    /// Such a transaction therefore waits until its snapshot is durable
    /// before it returns, and every read then sees exactly the snapshot.
    ///
    /// Inside a write pipeline the transaction must belong to it: to the
    /// pipeline's store, on a writer of the pipeline's epoch. Everything keyed
    /// on the task's pipeline assumes so: its reads are at memory durability,
    /// [`Self::commit`] commits through the pipeline and waits on its writer,
    /// and the write path remembers what it saw for the pipeline's epoch
    /// (`topology_marks`). So both are checked against the very handle the
    /// transaction begins on:
    /// - a transaction on another store is refused (no caller does this);
    /// - a replacement writer installed after the pipeline checked its own is
    ///   refused with the error the pipeline gives when its writer changed.
    pub async fn begin_scope_txn(&self) -> Result<ScopeTxn> {
        let writer = self.writer()?;
        if let Some(pipeline) = crate::write_pipeline::current() {
            if !pipeline.applies_to(self) {
                return Err(crate::GraphError::ConditionalWriteConflict {
                    operation: "write_pipeline_other_store",
                    key: self.store_path().to_string(),
                });
            }
            if writer.status().current_manifest.writer_epoch() != pipeline.writer_epoch() {
                return Err(crate::GraphError::ConditionalWriteConflict {
                    operation: "write_pipeline_writer_changed",
                    key: self.store_path().to_string(),
                });
            }
        }
        let txn = writer.begin(IsolationLevel::SerializableSnapshot)?;
        if self.mutation_state().await_durable_writes
            && crate::write_pipeline::read_durability() == slatedb::config::DurabilityLevel::Remote
        {
            crate::write_pipeline::wait_durable(&writer, txn.seqnum()).await?;
        }
        Ok(ScopeTxn {
            txn,
            store: self.clone(),
            ticket: OnceLock::new(),
        })
    }

    /// Writes a plain batch, without a transaction's conflict checks, as one
    /// more ordered commit: it takes a ticket like every transaction does, so
    /// it cannot claim a sequence a ticket holds. Returns the committed
    /// sequence once it is durable.
    pub async fn write_batch(&self, batch: slatedb::WriteBatch) -> Result<StorageSequence> {
        if let Some(pipeline) = crate::write_pipeline::current() {
            pipeline.acquire_execution().await?;
        }
        let writer = self.writer()?;
        let mut ticket = self.take_ticket()?;
        ticket.turn().await;
        ticket.submit();
        let written = writer
            .write_with_options(batch, &crate::codec::pinned_write_options(ticket.sequence()))
            .await
            .map(Some);
        ticket.finish(&written);
        let handle = written?.expect("a batch write returns a handle");
        handle.await_durable().await?;
        Ok(handle.seqnum())
    }

    fn take_ticket(&self) -> Result<Ticket> {
        let writer = self.writer()?;
        let writer_epoch = writer.status().current_manifest.writer_epoch();
        let committed = writer.snapshot()?.seq();
        self.mutation_state().sequencer.ticket(writer_epoch, committed)
    }
}

impl ScopeTxn {
    /// The snapshot this transaction reads at.
    pub fn read_epoch(&self) -> StorageSequence {
        self.txn.seqnum()
    }

    /// The sequence this transaction commits at. The first call takes a ticket
    /// from the scope's sequencer, and every later call returns the same one.
    pub fn commit_epoch(&self) -> Result<StorageSequence> {
        // A warm pass never commits, so it takes no ticket: any sequence after
        // its snapshot stands in for the epoch it would have had.
        if crate::write_pipeline::current().is_some_and(|pipeline| pipeline.is_warming()) {
            return Ok(self.read_epoch() + 1);
        }
        if let Some(ticket) = self.ticket.get() {
            return Ok(ticket.sequence());
        }
        // Two racing first calls each take a ticket; the loser's is dropped,
        // which only leaves a gap.
        let ticket = self.store.take_ticket()?;
        Ok(self.ticket.get_or_init(|| ticket).sequence())
    }

    /// The transaction and its ticket, taking the ticket now if no write asked
    /// for the epoch.
    pub(crate) fn into_parts(self) -> Result<(DbTransaction, Ticket, SlateGraphStore)> {
        let Self { txn, store, ticket } = self;
        let ticket = match ticket.into_inner() {
            Some(ticket) => ticket,
            None => store.take_ticket()?,
        };
        Ok((txn, ticket, store))
    }

    /// Commits at [`Self::commit_epoch`] once every earlier ticket has
    /// finished, through the write pipeline when one is active. When
    /// `await_durable` is set and no pipeline is active, it also waits for
    /// durability. Returns the committed sequence, or `None` if the
    /// transaction wrote nothing.
    pub async fn commit(self, await_durable: bool) -> Result<Option<StorageSequence>> {
        if let Some(pipeline) = crate::write_pipeline::current() {
            if pipeline.is_warming() {
                // The warm pass has read everything the write needs: drop the
                // transaction like a conflicted attempt, so nothing after
                // this commit runs.
                return Err(crate::GraphError::ConditionalWriteConflict {
                    operation: "write_warm_pass",
                    key: self.store.store_path().to_string(),
                });
            }
            pipeline.acquire_execution().await?;
        }
        let (txn, mut ticket, _) = self.into_parts()?;
        let sequence = ticket.sequence();
        #[cfg(feature = "datafusion-cypher-engine")]
        crate::provider::mutation::stage_legacy_statement_receipt(&txn, sequence).await?;
        if await_durable {
            if let Some(pipeline) = crate::write_pipeline::current() {
                return pipeline.commit_local(txn, ticket).await;
            }
        }
        ticket.turn().await;
        ticket.submit();
        let committed = txn.commit_with_options(&crate::codec::pinned_write_options(sequence)).await;
        ticket.finish(&committed);
        let Some(handle) = committed? else {
            return Ok(None);
        };
        if await_durable {
            // Outside a pipeline a foreground write waits here under its graph
            // permit. Maintenance commits without a permit land here too.
            let _durability = crate::core::memory_diagnostics::MemoryDiagnosticGuard::new(
                crate::core::memory_diagnostics::MemoryStage::ShardWriteDurabilityInline,
                0,
            );
            handle.await_durable().await?;
        }
        Ok(Some(handle.seqnum()))
    }
}
