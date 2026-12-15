//! Index change hints, coalesced per (scope, cell).
//!
//! A committed mutation tells the background indexer that its scope changed by
//! writing a hint object through [`ObjectStoreGraphScopeDirectory::notify_changed`].
//! One object per mutation costs one S3 PUT per write, plus the indexer's
//! DELETE of it later, all under one prefix: at a few thousand writes per second
//! that alone reaches S3's per-prefix request limit.
//!
//! The indexer does not need one hint per mutation. A hint for `(scope, cell)`
//! at sequence `s` is acknowledged once the index covers `s`, and covering `s`
//! covers every earlier sequence of that cell. So one hint carrying the highest
//! sequence written since the previous hint says everything the hints it
//! replaces would have said.
//!
//! Each `(scope, cell)` with writes gets one flusher task. The first hint after
//! a quiet spell is written at once, so a sparse writer's indexer latency is
//! unchanged. While a hint is being written, and for [`MIN_HINT_INTERVAL`] after
//! it started, further mutations only raise the pending sequence; the next hint
//! carries the highest. Hint writes per `(scope, cell)` are therefore at most
//! one per interval, whatever the write rate.
//!
//! A hint whose write fails is written again at the next interval, up to
//! [`MAX_HINT_ATTEMPTS`] writes in a row, since it now stands for a whole
//! burst rather than one mutation.
//!
//! Hints stay best effort, as before: one still in memory when the process
//! exits is lost, and the indexer's fair sweep repairs it.
//!
//! The indexer's change-lag gauge starts at a hint object's creation time, not
//! at the commit. A coalesced hint is created up to one interval plus one hint
//! write after the oldest mutation it stands for, so the gauge can read that
//! much lower than the true commit-to-index lag.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::ObjectStoreGraphScopeDirectory;
use crate::{GraphScope, StorageSequence};

/// The least time between the starts of two hint writes for one `(scope, cell)`.
pub(crate) const MIN_HINT_INTERVAL: Duration = Duration::from_millis(250);

/// How many times in a row a flusher writes a hint that keeps failing before
/// it gives the hint up to the indexer's fair sweep.
const MAX_HINT_ATTEMPTS: usize = 3;

type HintKey = (GraphScope, String);

#[derive(Clone)]
pub(crate) struct IndexChangeHints {
    inner: Arc<Inner>,
}

struct Inner {
    directory: ObjectStoreGraphScopeDirectory,
    wake: Option<Arc<Notify>>,
    interval: Duration,
    /// A key is present exactly while its flusher task runs. The value is the
    /// highest sequence recorded since that task last took one, if any.
    pending: Mutex<HashMap<HintKey, Option<StorageSequence>>>,
}

impl IndexChangeHints {
    pub(crate) fn new(directory: ObjectStoreGraphScopeDirectory, wake: Option<Arc<Notify>>) -> Self {
        Self::with_interval(directory, wake, MIN_HINT_INTERVAL)
    }

    fn with_interval(directory: ObjectStoreGraphScopeDirectory, wake: Option<Arc<Notify>>, interval: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                directory,
                wake,
                interval,
                pending: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Record that `cell_id` of `scope` committed a mutation at `sequence`.
    /// Never blocks on storage.
    pub(crate) fn record(&self, scope: GraphScope, cell_id: String, sequence: StorageSequence) {
        let key = (scope, cell_id);
        let mut pending = self.inner.pending.lock().expect("index change hints poisoned");
        match pending.entry(key) {
            Entry::Occupied(mut slot) => {
                let slot = slot.get_mut();
                *slot = Some(slot.map_or(sequence, |current| current.max(sequence)));
            }
            Entry::Vacant(slot) => {
                let key = slot.key().clone();
                slot.insert(Some(sequence));
                tokio::spawn(Arc::clone(&self.inner).flush(key));
            }
        }
    }
}

impl Inner {
    async fn flush(self: Arc<Self>, key: HintKey) {
        let mut last_write: Option<Instant> = None;
        // Failed writes in a row, counting the one about to be made.
        let mut failures = 0;
        loop {
            if let Some(started) = last_write {
                tokio::time::sleep_until(started + self.interval).await;
            }
            // Taking the sequence and retiring the task happen under the lock
            // `record` takes, so a mutation recorded in between either lands
            // in this take or finds no task and starts one.
            let sequence = {
                let mut pending = self.pending.lock().expect("index change hints poisoned");
                let slot = pending.get_mut(&key).expect("a running flusher keeps its key");
                match slot.take() {
                    Some(sequence) => sequence,
                    None => {
                        pending.remove(&key);
                        return;
                    }
                }
            };
            last_write = Some(Instant::now());
            let (scope, cell_id) = &key;
            match self.directory.notify_changed(scope, cell_id, sequence).await {
                Ok(()) => {
                    failures = 0;
                    if let Some(wake) = &self.wake {
                        wake.notify_one();
                    }
                }
                Err(error) => {
                    // One failed write would otherwise lose the hint for every
                    // mutation it coalesced. Put it back, so the next write
                    // carries it with whatever was recorded since. Once the
                    // writes have failed `MAX_HINT_ATTEMPTS` times in a row,
                    // each later hint is written once until one succeeds.
                    failures += 1;
                    let retried = failures < MAX_HINT_ATTEMPTS;
                    if retried {
                        let mut pending = self.pending.lock().expect("index change hints poisoned");
                        let slot = pending.get_mut(&key).expect("a running flusher keeps its key");
                        *slot = Some(slot.map_or(sequence, |current| current.max(sequence)));
                    }
                    tracing::warn!(
                        hydradb.scope = %scope,
                        hydradb.cell_id = %cell_id,
                        hydradb.base_sequence = sequence,
                        retried,
                        error = %error,
                        "failed to persist graph index change hint"
                    );
                }
            }
        }
    }
}
