//! Relationship ids, handed out from memory.
//!
//! A scope has one writer process: the manifest's writer epoch fences any
//! other. So a cell's ids can come from a counter in memory instead of
//! from `last_relationship_id`, which every relationship insert used to read
//! and rewrite. The stored value stays as the durable high-water mark:
//!
//! - **Raising it.** Each transaction that takes ids raises the mark past them
//!   with a max-merge ([`raise_counter_txn`]). Concurrent raises commute, and
//!   the mark never moves back, so a deleted relationship's id is never handed
//!   out again.
//! - **No write-write conflicts.** The mark is unmarked as a write: nothing
//!   reads it to decide anything except the seeding below, which runs once per
//!   cell per writer epoch.
//! - **Seeding.** A cell's counter is seeded from the stored mark the first
//!   time the writer epoch hands out an id, and seeded again after any change
//!   of epoch, because another writer may have handed out ids in between.
//!   The seed reads the writer's newest committed mark, not only the seeding
//!   transaction's snapshot, which may be older than that mark.
//! - **Collisions.** Every id is still checked against `rel_id/` before it is
//!   used, so an id an older process used without raising the mark is skipped.
//! - **Gaps.** A transaction that aborts leaves a gap. Ids are unique and
//!   increasing, not dense.

use crate::counter::raise_counter_txn;
use crate::{keys, next_relationship_id, read_counter_txn, read_txn_remote_many, GraphError, RelationshipId, Result, SlateGraphStore};
use slatedb::DbTransaction;
use std::collections::HashMap;
use std::sync::Mutex;

/// The ids one writer process has handed out, per cell.
#[derive(Debug, Default)]
pub struct RelationshipIds {
    cells: Mutex<HashMap<String, Issued>>,
}

/// The last id handed out for a cell under one writer epoch.
#[derive(Debug, Clone, Copy)]
struct Issued {
    writer_epoch: u64,
    last: RelationshipId,
}

impl RelationshipIds {
    /// The last id handed out for `cell_id` under `writer_epoch`, if this
    /// epoch has seeded the cell.
    fn last(&self, cell_id: &str, writer_epoch: u64) -> Option<RelationshipId> {
        self.lock()
            .get(cell_id)
            .filter(|issued| issued.writer_epoch == writer_epoch)
            .map(|issued| issued.last)
    }

    /// Records that ids up to `id` are taken for `cell_id`.
    fn observe(&self, cell_id: &str, writer_epoch: u64, id: RelationshipId) {
        let mut cells = self.lock();
        let issued = cells.entry(cell_id.to_string()).or_insert(Issued { writer_epoch, last: id });
        if issued.writer_epoch != writer_epoch {
            *issued = Issued { writer_epoch, last: id };
        }
        issued.last = issued.last.max(id);
    }

    /// Takes the next `count` ids for `cell_id`, or `None` if this epoch has
    /// not seeded the cell yet.
    fn take(&self, cell_id: &str, writer_epoch: u64, count: usize) -> Option<Result<Vec<RelationshipId>>> {
        let mut cells = self.lock();
        let issued = cells.get_mut(cell_id).filter(|issued| issued.writer_epoch == writer_epoch)?;
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            match next_relationship_id(issued.last, cell_id) {
                Ok(id) => {
                    issued.last = id;
                    ids.push(id);
                }
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(ids))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Issued>> {
        // The map holds plain numbers: a panic mid-update cannot leave it
        // inconsistent, so a poisoned lock is still safe to use.
        self.cells.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SlateGraphStore {
    /// `count` relationship ids for `cell_id` that no relationship uses, in
    /// increasing order. `txn` raises the cell's high-water mark past them.
    pub async fn allocate_relationship_ids(
        &self,
        txn: &DbTransaction,
        cell_id: &str,
        count: usize,
        operation: &str,
    ) -> Result<Vec<RelationshipId>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let writer_epoch = self.relationship_id_epoch(txn, cell_id).await?;
        let ids = &self.mutation_state().relationship_ids;
        let mut available = Vec::with_capacity(count);
        if crate::write_pipeline::current().is_some_and(|pipeline| pipeline.is_warming()) {
            // A warm pass never commits: it reads the ids the real pass will
            // check, without taking them from the counter.
            let mut cursor = ids
                .last(cell_id, writer_epoch)
                .expect("relationship_id_epoch seeded the cell for this epoch");
            while available.len() < count {
                let mut candidates = Vec::with_capacity(count - available.len());
                for _ in available.len()..count {
                    cursor = next_relationship_id(cursor, cell_id).map_err(|error| with_operation(error, operation))?;
                    candidates.push(cursor);
                }
                let existing = read_txn_remote_many(txn, candidates.iter().map(|id| keys::relationship_id(cell_id, *id))).await?;
                available.extend(
                    candidates
                        .into_iter()
                        .filter(|id| matches!(existing.get(&keys::relationship_id(cell_id, *id)), Some(None))),
                );
            }
            return Ok(available);
        }
        while available.len() < count {
            let candidates = ids
                .take(cell_id, writer_epoch, count - available.len())
                .expect("relationship_id_epoch seeded the cell for this epoch")
                .map_err(|error| with_operation(error, operation))?;
            let existing = read_txn_remote_many(txn, candidates.iter().map(|id| keys::relationship_id(cell_id, *id))).await?;
            available.extend(
                candidates
                    .into_iter()
                    .filter(|id| matches!(existing.get(&keys::relationship_id(cell_id, *id)), Some(None))),
            );
        }
        let last = *available.last().expect("count is positive");
        self.raise_last_relationship_id(txn, cell_id, last)?;
        Ok(available)
    }

    /// Records that `txn` uses `id` for `cell_id`, an id the caller chose
    /// rather than allocated, so neither this writer nor a later one hands it
    /// out.
    pub async fn observe_relationship_id(&self, txn: &DbTransaction, cell_id: &str, id: RelationshipId) -> Result<()> {
        let writer_epoch = self.relationship_id_epoch(txn, cell_id).await?;
        // A warm pass never commits, so the id it chose stays free.
        if !crate::write_pipeline::current().is_some_and(|pipeline| pipeline.is_warming()) {
            self.mutation_state().relationship_ids.observe(cell_id, writer_epoch, id);
        }
        self.raise_last_relationship_id(txn, cell_id, id)
    }

    /// The current writer epoch, with `cell_id` seeded for it from the
    /// stored high-water mark.
    ///
    /// The seed is the larger of two reads of the mark. The writer's newest
    /// committed value covers every id an earlier writer handed out: `txn`
    /// alone may be a snapshot from before this writer opened, or from before
    /// a commit that raised the mark. `txn`'s own value covers a raise it has
    /// staged itself.
    async fn relationship_id_epoch(&self, txn: &DbTransaction, cell_id: &str) -> Result<u64> {
        let writer = self.writer()?;
        let writer_epoch = writer.status().current_manifest.writer_epoch();
        let ids = &self.mutation_state().relationship_ids;
        if ids.last(cell_id, writer_epoch).is_none() {
            let key = keys::last_relationship_id(cell_id);
            let committed = match writer.get(key.as_bytes()).await? {
                Some(value) => crate::counter::decode_counter(&key, &value)?,
                None => 0,
            };
            let stored = read_counter_txn(txn, &key).await?;
            ids.observe(cell_id, writer_epoch, stored.max(committed));
        }
        Ok(writer_epoch)
    }

    fn raise_last_relationship_id(&self, txn: &DbTransaction, cell_id: &str, id: RelationshipId) -> Result<()> {
        let key = keys::last_relationship_id(cell_id);
        raise_counter_txn(txn, &key, id)
    }
}

fn with_operation(error: GraphError, operation: &str) -> GraphError {
    match error {
        GraphError::CorruptValue { key, reason } => GraphError::CorruptValue {
            key,
            reason: format!("{reason} during {operation}"),
        },
        other => other,
    }
}
