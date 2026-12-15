//! Commit sequences as tickets, committed in ticket order.
//!
//! HydraDB stores a write's commit sequence (its epoch) in keys and values:
//! xlog entries, segments, tombstones, topology generations, idempotency
//! records and statement receipts. Readers then compare those epochs with
//! their snapshot. So a transaction has to know its commit sequence while it
//! is still writing, not only once it has committed.
//!
//! A [`Sequencer`] gives each transaction that sequence up front, as a
//! [`Ticket`]. This is Viewstamped Replication's op number, and Iggy's
//! `LocalSequencer`. Tickets are committed in ticket order:
//! - a commit pins SlateDB to its ticket (`WriteOptions::seqnum`);
//! - a ticket's commit waits until every earlier ticket has committed or
//!   been released.
//!
//! Two things follow from that order:
//! - the sequence a ticket names is exactly the sequence its commit lands
//!   at;
//! - no committed row carries an epoch above the snapshot of a transaction
//!   that can read it.
//!
//! Reads, deciding what to write, and encoding all run concurrently. Only
//! the commit waits its turn.
//!
//! **Releasing a ticket.** A ticket whose sequence never reached SlateDB
//! (the transaction wrote nothing, or was dropped before committing) is
//! released:
//! - if it is the newest ticket, the counter rewinds, so serial writers see
//!   dense sequences as before;
//! - otherwise it leaves a gap. SlateDB accepts gaps: a pinned sequence only
//!   has to be above the last one.
//!
//! A ticket handed to SlateDB is never reused, whatever the outcome. A
//! conflicted commit has consumed its sequence, because SlateDB assigns the
//! sequence before it checks for conflicts.
//!
//! **Never wait on a later ticket.** A ticket's commit waits for every
//! earlier ticket, so a task holding an earlier ticket must not wait on
//! anything that needs a later ticket's commit: not a second transaction's
//! commit, and not a lock its holder keeps until it commits. Doing so
//! deadlocks. A transaction takes its ticket at its first
//! `ScopeTxn::commit_epoch` and keeps it until it commits or is dropped.
//!
//! **One writer per scope.** Every commit to the scope's writer must take a
//! ticket. A commit SlateDB numbered on its own would take a sequence some
//! ticket has already been given.
//!
//! **Writer changes.** The counter is per writer epoch. A new epoch (a new
//! writer, after a fence) reseeds it from the writer's committed sequence,
//! and finishes nothing an older epoch's ticket asks for. An older epoch's
//! ticket therefore stops waiting for its turn when the epoch changes: its
//! commit goes to its own, closed writer and fails there.

use crate::{GraphError, GraphOperationalMetrics, Result, StorageSequence};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;

/// Hands out commit sequences for one scope's writer and orders their commits.
pub struct Sequencer {
    state: Mutex<State>,
    /// The writer epoch, and the sequence at or below which every ticket of
    /// that epoch has committed or been released.
    finished: watch::Sender<(u64, StorageSequence)>,
    /// `commit_turns` and `commit_turn_wait_us`.
    metrics: Arc<GraphOperationalMetrics>,
}

#[derive(Debug, Default)]
struct State {
    writer_epoch: u64,
    /// The last sequence handed out.
    issued: StorageSequence,
    /// Every ticket at or below this sequence has finished.
    finished: StorageSequence,
    /// Tickets above `finished` that finished before an earlier one did.
    finished_early: BTreeSet<StorageSequence>,
}

impl std::fmt::Debug for Sequencer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sequencer").field("state", &self.state).finish_non_exhaustive()
    }
}

impl Default for Sequencer {
    fn default() -> Self {
        Self::new(Arc::default())
    }
}

impl Sequencer {
    /// A sequencer that records its turns in `metrics`.
    pub fn new(metrics: Arc<GraphOperationalMetrics>) -> Self {
        Self {
            state: Mutex::default(),
            finished: watch::Sender::new((0, 0)),
            metrics,
        }
    }

    /// The next ticket for the writer at `writer_epoch`. `committed` is the
    /// writer's committed sequence, which seeds the counter the first time
    /// an epoch asks.
    pub fn ticket(self: &Arc<Self>, writer_epoch: u64, committed: StorageSequence) -> Result<Ticket> {
        let mut state = self.lock();
        if state.writer_epoch != writer_epoch {
            *state = State {
                writer_epoch,
                issued: committed,
                finished: committed,
                finished_early: BTreeSet::new(),
            };
            self.finished.send_replace((writer_epoch, committed));
        }
        let sequence = state.issued.checked_add(1).ok_or_else(|| GraphError::CorruptValue {
            key: "storage_sequence".into(),
            reason: "SlateDB storage sequence overflow".into(),
        })?;
        state.issued = sequence;
        Ok(Ticket {
            sequencer: Arc::clone(self),
            writer_epoch,
            sequence,
            submitted: false,
            finished: false,
        })
    }

    /// The newest sequence handed out as a ticket.
    pub fn issued(&self) -> StorageSequence {
        self.lock().issued
    }

    fn finish(&self, writer_epoch: u64, sequence: StorageSequence, outcome: Outcome) {
        let mut state = self.lock();
        if state.writer_epoch != writer_epoch || sequence <= state.finished {
            return;
        }
        if outcome == Outcome::Unused && sequence == state.issued {
            // Nothing later was handed out, and SlateDB never saw this
            // sequence: give it back.
            state.issued -= 1;
            return;
        }
        state.finished_early.insert(sequence);
        let state = &mut *state;
        while state.finished_early.remove(&(state.finished + 1)) {
            state.finished += 1;
        }
        let finished = state.finished;
        self.finished.send_if_modified(|(epoch, current)| {
            let advanced = *epoch == writer_epoch && finished > *current;
            if advanced {
                *current = finished;
            }
            advanced
        });
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // The state is a few numbers; a panic mid-update cannot break an
        // invariant a reader relies on, so a poisoned lock stays usable.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether a ticket's sequence reached SlateDB.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Handed to SlateDB: it may be committed or consumed, never reused.
    Submitted,
    /// SlateDB never took it.
    Unused,
}

/// A transaction's commit sequence. Its commit lands at exactly
/// [`Ticket::sequence`], after every earlier ticket has finished. Dropping
/// it unfinished releases the sequence.
#[derive(Debug)]
#[must_use = "a ticket orders a commit; dropping it releases its sequence"]
pub struct Ticket {
    sequencer: Arc<Sequencer>,
    writer_epoch: u64,
    sequence: StorageSequence,
    submitted: bool,
    finished: bool,
}

impl Ticket {
    pub fn sequence(&self) -> StorageSequence {
        self.sequence
    }

    /// Waits until every earlier ticket has committed or been released, so
    /// this one may commit. A ticket of an older writer epoch does not wait:
    /// its writer is gone, nothing of the new epoch finishes its
    /// predecessors, and its commit fails on the closed writer.
    pub async fn turn(&self) {
        let started = std::time::Instant::now();
        let mut finished = self.sequencer.finished.subscribe();
        // The sender lives as long as the sequencer, which this ticket holds.
        let _ = finished
            .wait_for(|(epoch, finished)| *epoch != self.writer_epoch || *finished + 1 >= self.sequence)
            .await;
        let metrics = &self.sequencer.metrics;
        metrics.commit_turns.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let waited = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        metrics.commit_turn_wait_us.fetch_add(waited, std::sync::atomic::Ordering::Relaxed);
    }

    /// Records that the commit is being handed to SlateDB. From here the
    /// sequence is never reused, even if the commit fails or is cancelled.
    pub fn submit(&mut self) {
        self.submitted = true;
    }

    /// The commit is done, or SlateDB wrote nothing (`committed` is `None`):
    /// let the next ticket commit.
    pub fn finish<T>(mut self, committed: &std::result::Result<Option<T>, impl Sized>) {
        let outcome = match committed {
            Ok(None) => Outcome::Unused,
            _ => self.outcome(),
        };
        self.release(outcome);
    }

    fn outcome(&self) -> Outcome {
        if self.submitted {
            Outcome::Submitted
        } else {
            Outcome::Unused
        }
    }

    fn release(&mut self, outcome: Outcome) {
        if !std::mem::replace(&mut self.finished, true) {
            self.sequencer.finish(self.writer_epoch, self.sequence, outcome);
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let outcome = self.outcome();
        self.release(outcome);
    }
}
