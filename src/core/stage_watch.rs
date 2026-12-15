//! Name the stage a stuck write is waiting in.
//!
//! A repair write on a few prod scopes ran to the 120 s client runtime limit
//! on every retry, while the same statement against a copy of the same scope
//! finished in milliseconds. Its traces held `client.mutate`, `query.page` and
//! `query.admission` and nothing else, so nothing said where the 120 s went.
//!
//! [`watched`] wraps one stage of the write path. While the stage keeps
//! waiting past [`FIRST_REPORT`] it logs one WARN, repeated every
//! [`REPEAT_REPORT`], and if it is then dropped (the client's runtime limit
//! cancelling it) it logs that too. A log line is not subject to span
//! sampling, and it carries the trace id and the span stack's fields (scope,
//! tenant, fingerprint), so the next stuck write names its stage. A stage that
//! finishes before [`FIRST_REPORT`] logs nothing.
//!
//! The wrapper and the stage it wraps live in one heap allocation: a caller's
//! future grows by a pointer, not by the stage's future or the timer. Prod
//! tokio workers run on a 2 MiB stack, and #549 crash-looped every node by
//! growing the write path's futures inline.
//!
//! A stage can be too coarse. The repair write's reports named
//! `mutation_match`, which is a dozen reads deep. [`watched_with_progress`]
//! adds the [`StepTracker`] a stage's reads report to, so a report also says
//! which reads are still pending, which step the stage entered last, and how
//! many it has entered. Two reports with the same count mean the stage is
//! parked; a rising count means it is working, slowly.
//!
//! Pending reads, not the last step, name the blocker. One query can run
//! reads side by side (`try_join!` of a metadata get and a relationship
//! scan), and when the quick one finishes after the slow one started, the
//! last step names the read that is done. A read [`StepTracker::enter`]s for
//! as long as it is pending, so a finished read cannot be reported as the
//! one being waited on. The last step still matters for an await nothing
//! entered: it names where the stage was when it parked there.
//!
//! [`StepTracker::mark`] runs on every budget check, once per edge on some
//! paths, so it never allocates and never blocks. Entering a read takes a
//! short lock, once per storage read.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// How long a stage may wait before it is reported.
pub(crate) const FIRST_REPORT: Duration = Duration::from_secs(10);

/// How often a stage that keeps waiting is reported again.
pub(crate) const REPEAT_REPORT: Duration = Duration::from_secs(30);

/// One write-path stage, boxed with its watch.
pub(crate) type WatchedStage<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What the watch reports about a stage that waited past [`FIRST_REPORT`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StageReport {
    /// Still waiting after `waited`.
    Waiting { stage: &'static str, waited: Duration },
    /// Finished after `waited`, having been reported as waiting.
    Finished { stage: &'static str, waited: Duration },
    /// Dropped after `waited` without finishing.
    Dropped { stage: &'static str, waited: Duration },
}

/// Where a stage had got to when it was reported.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StageProgress {
    /// Reads entered and not yet finished, in the order first entered.
    pub(crate) waiting_on: Vec<&'static str>,
    /// The last step the stage entered, or `""` if it entered none.
    pub(crate) step: &'static str,
    /// Steps entered so far.
    pub(crate) steps: u64,
}

/// The reads a query has pending, the last named step it entered, and how
/// many it has entered. Shared by every clone of one query's budget, so reads
/// on any branch of the query report to the same tracker.
#[derive(Debug, Default)]
pub(crate) struct StepTracker {
    last: Mutex<&'static str>,
    steps: AtomicU64,
    /// Each pending read's name and how many of it are pending. A handful of
    /// entries at most: a query's concurrent reads, not its total.
    pending: Mutex<Vec<(&'static str, usize)>>,
}

impl StepTracker {
    /// Record entering `step`. Never blocks: when two branches of one query
    /// mark at once, the one that loses the lock still counts, and the name
    /// kept is the other branch's, which is as current.
    pub(crate) fn mark(&self, step: &'static str) {
        self.steps.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut last) = self.last.try_lock() {
            *last = step;
        }
    }

    /// Mark `step` and hold it as pending until the returned guard drops:
    /// when the read finishes, fails, or is cancelled with its future.
    pub(crate) fn enter(&self, step: &'static str) -> PendingRead<'_> {
        self.mark(step);
        let mut pending = lock(&self.pending);
        match pending.iter_mut().find(|(name, _)| *name == step) {
            Some((_, count)) => *count = count.saturating_add(1),
            None => pending.push((step, 1)),
        }
        PendingRead { tracker: self, step }
    }

    pub(crate) fn progress(&self) -> StageProgress {
        StageProgress {
            waiting_on: lock(&self.pending).iter().map(|(name, _)| *name).collect(),
            step: *lock(&self.last),
            steps: self.steps.load(Ordering::Relaxed),
        }
    }
}

/// A read [`StepTracker::enter`]ed and not yet finished.
#[must_use = "a read is pending only while its guard is alive"]
pub(crate) struct PendingRead<'t> {
    tracker: &'t StepTracker,
    step: &'static str,
}

impl Drop for PendingRead<'_> {
    fn drop(&mut self) {
        let mut pending = lock(&self.tracker.pending);
        let finished = pending.iter_mut().enumerate().find_map(|(index, (name, count))| {
            (*name == self.step).then(|| {
                *count = count.saturating_sub(1);
                (*count == 0).then_some(index)
            })
        });
        if let Some(Some(index)) = finished {
            pending.remove(index);
        }
    }
}

/// Neither lock is held across code that can panic mid-update, so a
/// poisoned one still holds whole values.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `future` as the write-path stage `stage`, logged while it waits past
/// [`FIRST_REPORT`] and when it is dropped after that.
pub(crate) fn watched<'a, T, F>(stage: &'static str, future: F) -> WatchedStage<'a, T>
where
    T: Send + 'a,
    F: Future<Output = T> + Send + 'a,
{
    watched_with(stage, future, FIRST_REPORT, REPEAT_REPORT, |report| log_report(report, None))
}

/// [`watched`], with each report also naming the reads `steps` holds pending,
/// the last step it recorded, and how many it has recorded. Without a tracker
/// (a query that does not track its steps) it reports as [`watched`] does.
pub(crate) fn watched_with_progress<'a, T, F>(stage: &'static str, steps: Option<&'a StepTracker>, future: F) -> WatchedStage<'a, T>
where
    T: Send + 'a,
    F: Future<Output = T> + Send + 'a,
{
    watched_with(stage, future, FIRST_REPORT, REPEAT_REPORT, move |report| {
        log_report(report, steps.map(StepTracker::progress));
    })
}

fn watched_with<'a, T, F, R>(stage: &'static str, future: F, first: Duration, repeat: Duration, report: R) -> WatchedStage<'a, T>
where
    T: Send + 'a,
    F: Future<Output = T> + Send + 'a,
    R: Fn(StageReport) + Send + Sync + 'a,
{
    Box::pin(async move {
        // Pinned before the guard so it drops after it: a cancelled stage's
        // drop report runs while the reads it was parked on are still pending.
        let mut future = std::pin::pin!(future);
        let started = Instant::now();
        let mut guard = DropReport {
            stage,
            started,
            first,
            report: &report,
            armed: true,
        };
        let mut next = started + first;
        let mut reported = false;
        loop {
            tokio::select! {
                biased;
                output = &mut future => {
                    guard.armed = false;
                    if reported {
                        report(StageReport::Finished { stage, waited: started.elapsed() });
                    }
                    return output;
                }
                () = tokio::time::sleep_until(next) => {
                    reported = true;
                    report(StageReport::Waiting { stage, waited: started.elapsed() });
                    next += repeat;
                }
            }
        }
    })
}

/// Reports a stage dropped after it waited past the first report.
struct DropReport<'r, R: Fn(StageReport)> {
    stage: &'static str,
    started: Instant,
    first: Duration,
    report: &'r R,
    armed: bool,
}

impl<R: Fn(StageReport)> Drop for DropReport<'_, R> {
    fn drop(&mut self) {
        let waited = self.started.elapsed();
        if self.armed && waited >= self.first {
            (self.report)(StageReport::Dropped { stage: self.stage, waited });
        }
    }
}

/// `progress` adds `hydradb.write.waiting_on` (pending reads, comma
/// separated; absent when none is), `hydradb.write.step` and
/// `hydradb.write.steps`. A stage watched without a tracker logs none of them.
fn log_report(report: StageReport, progress: Option<StageProgress>) {
    let waiting_on = progress
        .as_ref()
        .filter(|progress| !progress.waiting_on.is_empty())
        .map(|progress| progress.waiting_on.join(","));
    let waiting_on = waiting_on.as_deref();
    let step = progress.as_ref().map(|progress| progress.step).filter(|step| !step.is_empty());
    let steps = progress.as_ref().map(|progress| progress.steps);
    match report {
        StageReport::Waiting { stage, waited } => tracing::warn!(
            hydradb.write.stage = stage,
            hydradb.write.waiting_on = waiting_on,
            hydradb.write.step = step,
            hydradb.write.steps = steps,
            waited_ms = waited.as_millis() as u64,
            "write stage still waiting"
        ),
        StageReport::Finished { stage, waited } => tracing::warn!(
            hydradb.write.stage = stage,
            hydradb.write.waiting_on = waiting_on,
            hydradb.write.step = step,
            hydradb.write.steps = steps,
            waited_ms = waited.as_millis() as u64,
            "write stage finished after a long wait"
        ),
        StageReport::Dropped { stage, waited } => tracing::warn!(
            hydradb.write.stage = stage,
            hydradb.write.waiting_on = waiting_on,
            hydradb.write.step = step,
            hydradb.write.steps = steps,
            waited_ms = waited.as_millis() as u64,
            "write stage dropped while waiting"
        ),
    }
}
