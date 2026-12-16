use slatedb_common::metrics::DefaultMetricsRecorder;

/// SlateDB storage-engine counters and gauges, snapshotted from the recorder
/// each `Db`/`DbReader` was opened with. These describe the LSM the write and
/// read paths sit on top of — most importantly `l0_sst_count`, the number of
/// L0 SSTs a prefix scan has to consult. Legacy SSTs and prefixes outside the
/// configured incident-prefix extractor cannot use Bloom filters to skip
/// files. Newly built incident-prefix filters expose their pruning through
/// `sst_filter_prefix_negatives`. Values are
/// best-effort: a scope with no open writer or reader reports zeroes.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GraphStorageMetricsSnapshot {
    /// Live count of L0 SSTs across the store. Gauge, updated on manifest poll.
    pub l0_sst_count: u64,
    /// Live count of compacted sorted runs. Gauge, updated on manifest poll.
    /// Its change over a window is the net of runs written and runs merged.
    pub sorted_run_count: u64,
    /// Live count of SSTs across the store, L0 and sorted runs. Gauge.
    pub sst_count: u64,
    /// Largest L0 SST count in any single segment tree. Gauge.
    pub segment_max_l0_sst_count: u64,
    /// Immutable memtables flushed to L0 over the store's life. Counter.
    pub immutable_memtable_flushes: u64,
    /// SlateDB `get` requests served (point lookups). Counter.
    pub get_requests: u64,
    /// SlateDB `scan` requests served (range scans). Counter.
    pub scan_requests: u64,
    /// Total in-memory size (memtables + immutable memtables), bytes. Gauge.
    pub total_mem_size_bytes: u64,
    /// Point lookups where an SST's bloom said "might be present" (the SST had
    /// to be opened). Counter.
    pub sst_filter_point_positives: u64,
    /// Point lookups where an SST's bloom proved absence — the SST was skipped
    /// with zero I/O. Counter. The whole benefit of a point-lookup index over a
    /// prefix scan lives in this counter.
    pub sst_filter_point_negatives: u64,
    /// Point-lookup filter positives that found nothing after opening the SST
    /// (bloom false-positive rate, numerator). Counter.
    pub sst_filter_point_false_positives: u64,
    /// Prefix scans where an SST's filter allowed the read. With no prefix
    /// extractor applicable this counts every SST every scan consults, making
    /// `sst_filter_prefix_positives / scan_requests` the average number of
    /// SSTs a single prefix scan opens. Counter.
    pub sst_filter_prefix_positives: u64,
    /// Prefix scans where an SST was skipped by a filter. Legacy SSTs and
    /// unsupported prefixes receive no prefix-filter help. Counter.
    pub sst_filter_prefix_negatives: u64,
    /// Prefix-scan filter positives that yielded no matching key — SSTs opened
    /// purely to prove emptiness (wasted I/O, measured directly). Counter.
    pub sst_filter_prefix_false_positives: u64,
    /// Writes throttled because unflushed bytes exceeded `max_unflushed_bytes`.
    /// Counter.
    pub backpressure_writes: u64,
    /// Writes stalled waiting on L0 (too many L0 SSTs, either globally or per
    /// key range). Counter, both stall types summed.
    pub l0_write_stalls: u64,
    /// Bytes written into output SSTs by compaction, all workers summed.
    /// Counter.
    pub compaction_bytes: u64,
    /// Compaction jobs currently executing, all workers summed. Gauge.
    pub running_compactions: u64,
    /// Unix timestamp (seconds) of the last completed compaction. Gauge; the
    /// distance from `now` is the compaction lag.
    pub last_compaction_timestamp_sec: u64,
    /// Bytes of collapsed key-value data written into memtables — the
    /// write-amplification denominator. Counter.
    pub memtable_write_bytes: u64,
    /// Bytes flushed to the WAL. Counter (write-amp numerator term).
    pub wal_flush_bytes: u64,
    /// WAL object upload attempts, including retries and failures. Counter.
    /// `write_commits / wal_buffer_flushes` approximates how many committed
    /// transactions share one upload (group commit size).
    pub wal_buffer_flushes: u64,
    /// WAL flush requests (timer, size and explicit triggers). Counter.
    pub wal_buffer_flush_requests: u64,
    /// Bytes flushed from immutable memtables into L0 SSTs. Counter
    /// (write-amp numerator term).
    pub l0_flush_bytes: u64,
    /// Block-cache hits on data blocks. Counter.
    pub block_cache_data_hits: u64,
    /// Block-cache misses on data blocks. Counter.
    pub block_cache_data_misses: u64,
    /// Block-cache hits on filter blocks (a bloom probe that cost no I/O).
    /// Counter.
    pub block_cache_filter_hits: u64,
    /// Block-cache misses on filter blocks. Counter.
    pub block_cache_filter_misses: u64,
    /// Object-store GET-family requests (get, get_range, head, …) across every
    /// component of the store. Counter — the actual I/O bill.
    pub object_store_get_requests: u64,
    /// Object-store PUT-family requests. Counter.
    pub object_store_put_requests: u64,
    /// [`Self::object_store_get_requests`] by the SlateDB component that made
    /// them, so foreground reads (`db`, `reader`) can be told from the
    /// compactor's and the garbage collector's. Counters.
    pub object_store_get_requests_by_component: ObjectStoreRequestsByComponent,
    /// [`Self::object_store_put_requests`] by component. Counters.
    pub object_store_put_requests_by_component: ObjectStoreRequestsByComponent,
    /// Disk-cache part reads answered from the node's volume. Counter.
    /// `disk_cache_part_accesses - disk_cache_part_hits` is the parts that went
    /// to the object store.
    pub disk_cache_part_hits: u64,
    /// Disk-cache part reads, hit or miss. Counter.
    pub disk_cache_part_accesses: u64,
    /// Bytes the disk cache holds on the node's volume. Gauge.
    pub disk_cache_bytes: u64,
    /// Bytes the disk cache has evicted to stay under its budget. Counter.
    pub disk_cache_evicted_bytes: u64,
}

/// Object-store requests of one op family by the SlateDB component that made
/// them: the `component` label of SlateDB's request counter. The writer `Db`
/// serves reads and writes its WAL and manifests as `db`, a `DbReader` reads
/// as `reader`, and the compactor and the garbage collector run beside them.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ObjectStoreRequestsByComponent {
    pub db: u64,
    pub reader: u64,
    pub compactor: u64,
    pub gc: u64,
}

impl ObjectStoreRequestsByComponent {
    /// The `component` label values, in the order [`Self::by_label`] lists them.
    pub const COMPONENTS: [&'static str; 4] = ["db", "reader", "compactor", "gc"];

    pub fn by_label(&self) -> [(&'static str, u64); 4] {
        let [db, reader, compactor, gc] = Self::COMPONENTS;
        [(db, self.db), (reader, self.reader), (compactor, self.compactor), (gc, self.gc)]
    }
}

/// Snapshot the SlateDB storage metrics for one scope's open handles.
///
/// A writer node also holds a reader for the same cell; both point at the same
/// object-store path and the same manifest. Gauges (`l0_sst_count`, mem size)
/// therefore describe the same underlying state on both, so we take the writer's
/// value when a writer is present and fall back to the reader's — summing would
/// double-count. Counters (`request_count`, flushes) record each handle's own
/// distinct activity, so those are summed.
pub(crate) fn collect_storage_metrics(
    writer: Option<&DefaultMetricsRecorder>,
    reader: Option<&DefaultMetricsRecorder>,
) -> GraphStorageMetricsSnapshot {
    use slatedb::cached_object_store_stats::{
        CACHE_BYTES as DISK_CACHE_BYTES, EVICTED_BYTES as DISK_CACHE_EVICTED_BYTES, PART_ACCESS_COUNT as DISK_CACHE_PART_ACCESSES,
        PART_HIT_COUNT as DISK_CACHE_PART_HITS,
    };
    use slatedb::compactor::stats::{BYTES_COMPACTED, LAST_COMPACTION_TS_SEC, RUNNING_COMPACTIONS};
    use slatedb::db_cache_stats::ACCESS_COUNT;
    use slatedb::db_stats::{
        BACKPRESSURE_COUNT, FILTER_KIND_LABEL, FILTER_KIND_POINT, FILTER_KIND_PREFIX, IMMUTABLE_MEMTABLE_FLUSHES, L0_FLUSH_BYTES,
        L0_SST_COUNT, L0_STALL_COUNT, MEMTABLE_WRITE_BYTES, REQUEST_COUNT, SEGMENT_MAX_L0_SST_COUNT, SORTED_RUN_COUNT, SST_COUNT,
        SST_FILTER_FALSE_POSITIVE_COUNT, SST_FILTER_NEGATIVE_COUNT, SST_FILTER_POSITIVE_COUNT, TOTAL_MEM_SIZE_BYTES,
    };
    use slatedb::instrumented_object_store_stats::REQUEST_COUNT as OBJECT_STORE_REQUEST_COUNT;
    use slatedb::wal_buffer_stats::{WAL_BUFFER_FLUSHES, WAL_BUFFER_FLUSH_REQUESTS, WAL_FLUSH_BYTES};
    use slatedb_common::metrics::MetricValue;

    let writer_snap = writer.map(DefaultMetricsRecorder::snapshot);
    let reader_snap = reader.map(DefaultMetricsRecorder::snapshot);

    let as_u64 = |value: &MetricValue| -> u64 {
        match value {
            MetricValue::Counter(v) => *v,
            MetricValue::Gauge(v) | MetricValue::UpDownCounter(v) => (*v).max(0) as u64,
            MetricValue::Histogram { .. } => 0,
        }
    };
    let read = |snap: &Option<slatedb_common::metrics::Metrics>, name: &str, labels: &[(&str, &str)]| -> Option<u64> {
        let snap = snap.as_ref()?;
        let metric = if labels.is_empty() {
            snap.by_name(name).into_iter().next()
        } else {
            snap.by_name_and_labels(name, labels)
        }?;
        Some(as_u64(&metric.value))
    };
    // Gauge: writer preferred, reader fallback (same manifest, do not sum).
    let gauge = |name: &str| -> u64 { read(&writer_snap, name, &[]).or_else(|| read(&reader_snap, name, &[])).unwrap_or(0) };
    // Counter: distinct per handle, sum both.
    let counter = |name: &str, labels: &[(&str, &str)]| -> u64 {
        read(&writer_snap, name, labels).unwrap_or(0) + read(&reader_snap, name, labels).unwrap_or(0)
    };
    // Some families fan out over labels we do not want to preserve —
    // `worker_id` on compactor counters, `(component, store_type, api)` on
    // object-store counters, the two `type`s of L0 stall. Sum every series of
    // the name whose labels include `required`, on both handles.
    let counter_sum = |name: &str, required: &[(&str, &str)]| -> u64 {
        let sum_one = |snap: &Option<slatedb_common::metrics::Metrics>| -> u64 {
            snap.as_ref().map_or(0, |snap| {
                snap.by_name(name)
                    .into_iter()
                    .filter(|metric| {
                        required
                            .iter()
                            .all(|(key, value)| metric.labels.iter().any(|(k, v)| k == key && v == value))
                    })
                    .map(|metric| as_u64(&metric.value))
                    .sum()
            })
        };
        sum_one(&writer_snap) + sum_one(&reader_snap)
    };
    let filter_kind = |name: &str, kind: &str| -> u64 { counter(name, &[(FILTER_KIND_LABEL, kind)]) };
    let requests_by_component = |op: &str| {
        let requests = |component: &str| counter_sum(OBJECT_STORE_REQUEST_COUNT, &[("op", op), ("component", component)]);
        let [db, reader, compactor, gc] = ObjectStoreRequestsByComponent::COMPONENTS;
        ObjectStoreRequestsByComponent {
            db: requests(db),
            reader: requests(reader),
            compactor: requests(compactor),
            gc: requests(gc),
        }
    };

    GraphStorageMetricsSnapshot {
        l0_sst_count: gauge(L0_SST_COUNT),
        sorted_run_count: gauge(SORTED_RUN_COUNT),
        sst_count: gauge(SST_COUNT),
        segment_max_l0_sst_count: gauge(SEGMENT_MAX_L0_SST_COUNT),
        immutable_memtable_flushes: counter(IMMUTABLE_MEMTABLE_FLUSHES, &[]),
        get_requests: counter(REQUEST_COUNT, &[("op", "get")]),
        scan_requests: counter(REQUEST_COUNT, &[("op", "scan")]),
        total_mem_size_bytes: gauge(TOTAL_MEM_SIZE_BYTES),
        sst_filter_point_positives: filter_kind(SST_FILTER_POSITIVE_COUNT, FILTER_KIND_POINT),
        sst_filter_point_negatives: filter_kind(SST_FILTER_NEGATIVE_COUNT, FILTER_KIND_POINT),
        sst_filter_point_false_positives: filter_kind(SST_FILTER_FALSE_POSITIVE_COUNT, FILTER_KIND_POINT),
        sst_filter_prefix_positives: filter_kind(SST_FILTER_POSITIVE_COUNT, FILTER_KIND_PREFIX),
        sst_filter_prefix_negatives: filter_kind(SST_FILTER_NEGATIVE_COUNT, FILTER_KIND_PREFIX),
        sst_filter_prefix_false_positives: filter_kind(SST_FILTER_FALSE_POSITIVE_COUNT, FILTER_KIND_PREFIX),
        backpressure_writes: counter(BACKPRESSURE_COUNT, &[]),
        l0_write_stalls: counter_sum(L0_STALL_COUNT, &[]),
        compaction_bytes: counter_sum(BYTES_COMPACTED, &[]),
        // The compactor only runs inside the writer `Db`; summing the reader in
        // is harmless (its series do not exist) and keeps the closure uniform.
        running_compactions: counter_sum(RUNNING_COMPACTIONS, &[]),
        last_compaction_timestamp_sec: gauge(LAST_COMPACTION_TS_SEC),
        memtable_write_bytes: counter(MEMTABLE_WRITE_BYTES, &[]),
        wal_flush_bytes: counter(WAL_FLUSH_BYTES, &[]),
        wal_buffer_flushes: counter(WAL_BUFFER_FLUSHES, &[]),
        wal_buffer_flush_requests: counter(WAL_BUFFER_FLUSH_REQUESTS, &[]),
        l0_flush_bytes: counter(L0_FLUSH_BYTES, &[]),
        block_cache_data_hits: counter(ACCESS_COUNT, &[("entry_kind", "data_block"), ("result", "hit")]),
        block_cache_data_misses: counter(ACCESS_COUNT, &[("entry_kind", "data_block"), ("result", "miss")]),
        block_cache_filter_hits: counter(ACCESS_COUNT, &[("entry_kind", "filter"), ("result", "hit")]),
        block_cache_filter_misses: counter(ACCESS_COUNT, &[("entry_kind", "filter"), ("result", "miss")]),
        object_store_get_requests: counter_sum(OBJECT_STORE_REQUEST_COUNT, &[("op", "get")]),
        object_store_put_requests: counter_sum(OBJECT_STORE_REQUEST_COUNT, &[("op", "put")]),
        object_store_get_requests_by_component: requests_by_component("get"),
        object_store_put_requests_by_component: requests_by_component("put"),
        // The writer and the reader each build their own disk cache over the
        // scope's one cache directory. Their hit, access and eviction counts
        // are each handle's own reads, so they sum; the byte gauge is each
        // handle's view of the same directory, so it takes one of them.
        disk_cache_part_hits: counter(DISK_CACHE_PART_HITS, &[]),
        disk_cache_part_accesses: counter(DISK_CACHE_PART_ACCESSES, &[]),
        disk_cache_bytes: gauge(DISK_CACHE_BYTES),
        disk_cache_evicted_bytes: counter(DISK_CACHE_EVICTED_BYTES, &[]),
    }
}
