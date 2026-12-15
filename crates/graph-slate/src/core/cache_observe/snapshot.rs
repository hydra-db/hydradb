use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::DurationHistogramSnapshot;

use super::{CacheObserver, ScopeHandle, ScopeRecord, SHARD_COUNT};

impl<K: Clone + Eq + Hash> CacheObserver<K> {
    pub(crate) fn profile(&self) -> CacheObserveProfile {
        let total = |counts: &[AtomicU64]| counts.iter().map(|n| n.load(Ordering::Relaxed)).sum();
        CacheObserveProfile {
            generation: self.generation,
            hits: total(&self.counters.hits),
            reloads: self.counters.reload_executions.load(Ordering::Relaxed),
            reload_bytes: self.counters.reload_success_bytes.load(Ordering::Relaxed),
            coalesced_waiters: total(&self.counters.coalesced_waiters),
        }
    }

    pub fn snapshot(&self) -> CacheObserveSnapshot {
        self.collect_snapshot(true)
    }

    pub(crate) fn collect_snapshot(&self, include_scopes: bool) -> CacheObserveSnapshot {
        let scopes = self.scopes.lock().unwrap_or_else(|p| p.into_inner());
        let fixed_metadata_bytes = std::mem::size_of::<Self>()
            + std::mem::size_of::<[AtomicUsize; SHARD_COUNT]>()
            + 16
            + std::mem::size_of::<ScopeRecord>()
            + self.overflow.0.path.capacity()
            + 16
            + scopes.capacity() * std::mem::size_of::<ScopeHandle>()
            + scopes
                .iter()
                .map(|scope| std::mem::size_of::<ScopeRecord>() + scope.0.path.capacity() + 16)
                .sum::<usize>();
        let mut scope_handles = vec![self.overflow.clone()];
        scope_handles.extend(scopes.iter().cloned());
        drop(scopes);
        let mut owners = if include_scopes {
            vec![ScopeObserveSnapshot::default(); scope_handles.len()]
        } else {
            Vec::new()
        };
        let mut resident_tracked = 0;
        let mut ghost_records = 0;
        for shard in &self.shards {
            let mut state = shard.lock().unwrap_or_else(|p| p.into_inner());
            self.expire(&mut state, self.clock.now_us());
            resident_tracked += state.resident.len() as u64;
            ghost_records += state.ghost.len() as u64;
            if !include_scopes {
                continue;
            }
            for residency in state.resident.values() {
                if let Some(owner) = owners.get_mut(residency.owner.0.slot) {
                    owner.resident_tracked += 1;
                    owner.resident_bytes += residency.bytes;
                }
            }
            for ghost in state.ghost.values() {
                if let Some(owner) = owners.get_mut(ghost.owner.0.slot) {
                    owner.ghost_records += 1;
                }
            }
        }
        // Snapshot cumulative scope counters after expiry too, so an expiry
        // first observed by this snapshot reconciles with aggregate counters.
        let mut metadata_bytes = 0;
        let mut pending_admissions = 0;
        for (slot, handle) in scope_handles.iter().enumerate() {
            let counters = &handle.0.counters;
            let metadata = counters.metadata.iter().map(|n| n.load(Ordering::Relaxed) as u64).sum::<u64>();
            let pending = counters.pending_publications.iter().map(|n| n.load(Ordering::Acquire)).sum::<u64>();
            metadata_bytes += metadata;
            pending_admissions += pending;
            if let Some(owner) = owners.get_mut(slot) {
                *owner = ScopeObserveSnapshot {
                    resident_tracked: owner.resident_tracked,
                    resident_bytes: owner.resident_bytes,
                    ghost_records: owner.ghost_records,
                    metadata_bytes: metadata,
                    pending_admissions: pending,
                    ..ScopeObserveSnapshot::from_scope(handle)
                };
            }
        }
        let intervals = self.counters.reinsertion_intervals.load(Ordering::Relaxed);
        macro_rules! vector {
            ($field:ident) => {
                self.counters
                    .$field
                    .iter()
                    .map(|counter| counter.load(Ordering::Relaxed))
                    .collect()
            };
        }
        macro_rules! scalar {
            ($field:ident) => {
                self.counters.$field.load(Ordering::Relaxed)
            };
        }
        CacheObserveSnapshot {
            generation: self.generation,
            fetches: vector!(fetches),
            gets: vector!(gets),
            hits: vector!(hits),
            tracked_hits: vector!(tracked_hits),
            misses_after_eviction: vector!(misses_after_eviction),
            misses_unknown: vector!(misses_unknown),
            admissions: vector!(admissions),
            loader_executions: vector!(loader_executions),
            loader_success_bytes: vector!(loader_success_bytes),
            loader_failures: vector!(loader_failures),
            coalesced_waiters: vector!(coalesced_waiters),
            fetch_served_from_resident: vector!(fetch_served_from_resident),
            removals_by_reason: vector!(removals_by_reason),
            removal_bytes_by_reason: vector!(removal_bytes_by_reason),
            misses_by_removal_reason: vector!(misses_by_removal_reason),
            returns_by_removal_reason: vector!(returns_by_removal_reason),
            removals_untracked: scalar!(removals_untracked),
            episodes_opened: scalar!(episodes_opened),
            episodes_closed_returned: scalar!(episodes_closed_returned),
            episodes_closed_expired: scalar!(episodes_closed_expired),
            episodes_closed_dropped: scalar!(episodes_closed_dropped),
            reinsertion_intervals: intervals,
            reinsertion_interval_ms_avg: scalar!(reinsertion_interval_ms_sum).checked_div(intervals).unwrap_or(0),
            reinsertion_interval_ms_max: scalar!(reinsertion_interval_ms_max),
            zero_hit_evictions: scalar!(zero_hit_evictions),
            readmissions_while_resident: scalar!(readmissions_while_resident),
            ghost_dropped: scalar!(ghost_dropped),
            ghost_expired: scalar!(ghost_expired),
            resident_overflow: scalar!(resident_overflow),
            untracked_hits: scalar!(untracked_hits),
            ordering_gaps: scalar!(ordering_gaps),
            resident_tracked,
            ghost_records,
            drops_observed: u64::from(
                scalar!(resident_overflow) + scalar!(ghost_dropped) + scalar!(ghost_expired) + scalar!(ordering_gaps) > 0,
            ),
            loader_cancelled: scalar!(loader_cancelled),
            reload_executions: scalar!(reload_executions),
            reload_success_bytes: scalar!(reload_success_bytes),
            reload_failures: scalar!(reload_failures),
            eviction_to_miss: self.eviction_to_miss.snapshot(),
            reload_duration: self.reload_duration.snapshot(),
            reload_failed_duration: self.reload_failed_duration.snapshot(),
            metadata_bytes,
            fixed_metadata_bytes: fixed_metadata_bytes as u64,
            envelope_metadata_bytes: 0,
            max_metadata_bytes: self.config.max_metadata_bytes as u64,
            max_resident_records: self.config.max_resident_records as u64,
            max_ghost_records: self.config.max_ghost_records as u64,
            ghost_retention_secs: self.config.ghost_retention.as_secs(),
            scope_overflow: scalar!(scope_overflow),
            pending_admissions,
            scopes: owners,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CacheObserveProfile {
    pub generation: u64,
    pub hits: u64,
    pub reloads: u64,
    pub reload_bytes: u64,
    pub coalesced_waiters: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScopeObserveSnapshot {
    pub path: String,
    pub evictions: u64,
    pub evicted_bytes: u64,
    pub misses_after_eviction: u64,
    pub reload_executions: u64,
    pub reload_bytes: u64,
    pub reload_failures: u64,
    pub reload_duration_us: u64,
    pub resident_tracked: u64,
    pub resident_bytes: u64,
    pub ghost_records: u64,
    pub metadata_bytes: u64,
    pub resident_dropped: u64,
    pub ghost_dropped: u64,
    pub ghost_expired: u64,
    pub pending_admissions: u64,
}

impl ScopeObserveSnapshot {
    fn from_scope(scope: &ScopeHandle) -> Self {
        let counters = &scope.0.counters;
        Self {
            path: scope.0.path.clone(),
            evictions: counters.evictions.load(Ordering::Relaxed),
            evicted_bytes: counters.evicted_bytes.load(Ordering::Relaxed),
            misses_after_eviction: counters.misses_after_eviction.load(Ordering::Relaxed),
            reload_executions: counters.reload_executions.load(Ordering::Relaxed),
            reload_bytes: counters.reload_bytes.load(Ordering::Relaxed),
            reload_failures: counters.reload_failures.load(Ordering::Relaxed),
            reload_duration_us: counters.reload_duration_us.load(Ordering::Relaxed),
            resident_dropped: counters.resident_dropped.load(Ordering::Relaxed),
            ghost_dropped: counters.ghost_dropped.load(Ordering::Relaxed),
            ghost_expired: counters.ghost_expired.load(Ordering::Relaxed),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CacheObserveSnapshot {
    pub generation: u64,
    pub fetches: Vec<u64>,
    pub gets: Vec<u64>,
    pub hits: Vec<u64>,
    pub tracked_hits: Vec<u64>,
    pub misses_after_eviction: Vec<u64>,
    pub misses_unknown: Vec<u64>,
    pub admissions: Vec<u64>,
    pub loader_executions: Vec<u64>,
    pub loader_success_bytes: Vec<u64>,
    pub loader_failures: Vec<u64>,
    pub coalesced_waiters: Vec<u64>,
    pub fetch_served_from_resident: Vec<u64>,
    pub removals_by_reason: Vec<u64>,
    pub removal_bytes_by_reason: Vec<u64>,
    pub misses_by_removal_reason: Vec<u64>,
    pub returns_by_removal_reason: Vec<u64>,
    pub removals_untracked: u64,
    pub episodes_opened: u64,
    pub episodes_closed_returned: u64,
    pub episodes_closed_expired: u64,
    pub episodes_closed_dropped: u64,
    pub reinsertion_intervals: u64,
    pub reinsertion_interval_ms_avg: u64,
    pub reinsertion_interval_ms_max: u64,
    pub zero_hit_evictions: u64,
    pub readmissions_while_resident: u64,
    pub ghost_dropped: u64,
    pub ghost_expired: u64,
    pub resident_overflow: u64,
    pub untracked_hits: u64,
    pub resident_tracked: u64,
    pub ghost_records: u64,
    pub drops_observed: u64,
    pub ordering_gaps: u64,
    pub loader_cancelled: u64,
    pub reload_executions: u64,
    pub reload_success_bytes: u64,
    pub reload_failures: u64,
    pub eviction_to_miss: DurationHistogramSnapshot,
    pub reload_duration: DurationHistogramSnapshot,
    pub reload_failed_duration: DurationHistogramSnapshot,
    pub metadata_bytes: u64,
    pub fixed_metadata_bytes: u64,
    pub envelope_metadata_bytes: u64,
    pub max_metadata_bytes: u64,
    pub max_resident_records: u64,
    pub max_ghost_records: u64,
    pub ghost_retention_secs: u64,
    pub scope_overflow: u64,
    pub pending_admissions: u64,
    pub scopes: Vec<ScopeObserveSnapshot>,
}
