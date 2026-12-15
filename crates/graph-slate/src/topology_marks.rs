//! What this process knows about a scope's per-edge-type topology marks.
//!
//! Every structural write of an edge type stamps two marks for its cell and
//! type (`write::mark_topology_change_txn_inner`): the dirty mark
//! (`meta/matrix_dirty/<type>`) and the adjacency generation. Both are
//! high-water marks, raised with untracked `Max` merges. A changelog write also
//! needs the type's xlog low-water mark to exist.
//!
//! Before raising the dirty mark a write used to read it, for two answers:
//! whether the key exists (a type's first mark must be a tracked put, because
//! vertex delete lists a cell's edge types by scanning these keys inside its
//! transaction), and whether this transaction already stamped it. The read
//! folds every `Max` operand merged into the key since the memtable was last
//! flushed: one per write of that type. Under steady writes of one type that
//! chain is long, and that read was about a third of a node's CPU.
//!
//! Neither answer needs the read once known:
//! - **Existence.** A mark is never deleted while its scope lives, so once
//!   this process has seen one it exists, with one caveat below.
//! - **This transaction already stamped it.** Each mark remembers the id of
//!   the last transaction that stamped it. A transaction id is unique, so a
//!   match means this very transaction; a miss at worst merges one more
//!   operand that `Max` folds away.
//!
//! **The caveat: what a read saw may not survive.** A write inside a write
//! pipeline reads at memory durability, so it can see a mark that a commit of
//! the same writer applied but has not yet made durable. If that writer is
//! fenced before the WAL upload lands, the mark is lost. So a sighting made at
//! memory durability is kept for that writer epoch only. A later epoch's write
//! (a new writer for the scope, in this process or another) must see the mark
//! again. Every commit of the epoch that saw the mark follows, in WAL order,
//! the commit that created it, so it either lands with it or not at all. A
//! sighting made at remote durability is already in object storage and holds
//! for any epoch.

use std::collections::HashMap;
use std::sync::{PoisonError, RwLock};

use slatedb::DbTransaction;

/// Under which writer a mark was seen to exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Seen {
    /// Read at remote durability: in object storage, so it holds for every
    /// writer epoch.
    Durable,
    /// Read at memory durability by a write of this writer epoch.
    InEpoch(u64),
}

impl Seen {
    fn holds_for(self, epoch: Option<u64>) -> bool {
        match self {
            Self::Durable => true,
            Self::InEpoch(seen) => epoch == Some(seen),
        }
    }
}

#[derive(Default)]
struct Mark {
    seen: Option<Seen>,
    /// The last transaction that stamped this mark, so one transaction stamps
    /// it once however many edges of the type it writes.
    stamped_by: Option<u128>,
}

/// One per scope's store, shared by every write to it.
#[derive(Default)]
pub struct TopologyMarks {
    dirty: RwLock<HashMap<String, Mark>>,
    xlog_floor: RwLock<HashMap<String, Seen>>,
}

/// The durability context a write reads in: `None` when its reads are remote
/// (durable), else the writer epoch of its write pipeline.
pub fn read_epoch() -> Option<u64> {
    crate::write_pipeline::current().map(|pipeline| pipeline.writer_epoch())
}

fn token(cell_id: &str, edge_type: &str) -> String {
    format!("{cell_id}/{edge_type}")
}

impl TopologyMarks {
    /// What a write in `epoch` knows about the dirty mark of `(cell_id,
    /// edge_type)` without reading it.
    pub fn dirty(&self, cell_id: &str, edge_type: &str, epoch: Option<u64>, txn: &DbTransaction) -> DirtyMark {
        let marks = self.dirty.read().unwrap_or_else(PoisonError::into_inner);
        match marks.get(&token(cell_id, edge_type)) {
            Some(mark) if mark.seen.is_some_and(|seen| seen.holds_for(epoch)) => {
                if mark.stamped_by == Some(txn.id().as_u128()) {
                    DirtyMark::StampedByThisTransaction
                } else {
                    DirtyMark::Exists
                }
            }
            _ => DirtyMark::Unknown,
        }
    }

    /// Whether a write in `epoch` would raise the dirty mark of `(cell_id,
    /// edge_type)` without reading it.
    pub fn dirty_exists(&self, cell_id: &str, edge_type: &str, epoch: Option<u64>) -> bool {
        self.dirty
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&token(cell_id, edge_type))
            .and_then(|mark| mark.seen)
            .is_some_and(|seen| seen.holds_for(epoch))
    }

    /// A write in `epoch` read the dirty mark and found it.
    pub fn saw_dirty(&self, cell_id: &str, edge_type: &str, epoch: Option<u64>) {
        let mut marks = self.dirty.write().unwrap_or_else(PoisonError::into_inner);
        let mark = marks.entry(token(cell_id, edge_type)).or_default();
        mark.seen = Some(strongest(mark.seen, epoch));
    }

    /// `txn` stamped the dirty mark of `(cell_id, edge_type)`. Only a mark
    /// already seen to exist records it: a transaction that creates a mark
    /// finds its own pending put if it stamps again, and a rolled-back
    /// creation must leave nothing behind.
    pub fn stamped_dirty(&self, cell_id: &str, edge_type: &str, txn: &DbTransaction) {
        let mut marks = self.dirty.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(mark) = marks.get_mut(&token(cell_id, edge_type)) {
            mark.stamped_by = Some(txn.id().as_u128());
        }
    }

    /// Whether a write in `epoch` knows the xlog low-water mark of `(cell_id,
    /// edge_type)` exists.
    pub fn xlog_floor_exists(&self, cell_id: &str, edge_type: &str, epoch: Option<u64>) -> bool {
        self.xlog_floor
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&token(cell_id, edge_type))
            .is_some_and(|seen| seen.holds_for(epoch))
    }

    /// A write in `epoch` read the xlog low-water mark and found it.
    pub fn saw_xlog_floor(&self, cell_id: &str, edge_type: &str, epoch: Option<u64>) {
        let mut floors = self.xlog_floor.write().unwrap_or_else(PoisonError::into_inner);
        let key = token(cell_id, edge_type);
        let seen = strongest(floors.get(&key).copied(), epoch);
        floors.insert(key, seen);
    }
}

/// The sighting to keep: a durable one is never weakened, and a memory one
/// moves to the epoch that saw it last.
fn strongest(previous: Option<Seen>, epoch: Option<u64>) -> Seen {
    match (previous, epoch) {
        (Some(Seen::Durable), _) | (_, None) => Seen::Durable,
        (_, Some(epoch)) => Seen::InEpoch(epoch),
    }
}

/// What a write knows about a dirty mark before deciding how to stamp it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DirtyMark {
    /// Not known to exist for this writer epoch: read it.
    Unknown,
    /// Exists: raise it without reading.
    Exists,
    /// This transaction already stamped it.
    StampedByThisTransaction,
}
