#[path = "metrics/runtime.rs"]
pub(crate) mod runtime;

/// The unit an exported histogram's bounds and sum are **rendered** in.
///
/// The kernel measures in microseconds and only ever measures in microseconds.
/// This is a boundary conversion, and it exists because
/// `db.client.operation.duration` is a stable semantic convention fixed in
/// seconds — a series claiming that name in microseconds is worse than a series
/// with a HydraDB name.
///
/// It is deliberately shared by both exports. The names may diverge; the *unit*
/// must not, or `histogram_quantile` over the Prometheus family and the same
/// query over the OTLP family answer differently.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExportUnit {
    /// Export as the kernel measures. UCUM `us`.
    Microseconds,
    /// Divide by 1e6 at the boundary. UCUM `s`.
    Seconds,
}

impl ExportUnit {
    /// Render one finite bucket bound as an `le` label value.
    ///
    /// Character-for-character what `hydradb_telemetry::meter::HistogramUnit`
    /// does, and it has to be: two renderings of the same bound that differ by
    /// a trailing zero are two series to every backend downstream. `{}` on
    /// `f64` is the shortest representation that round-trips, so 100 µs renders
    /// as `0.0001` and 30 s as `30`.
    pub fn render_bound(self, bound_us: u64) -> String {
        match self {
            Self::Microseconds => bound_us.to_string(),
            Self::Seconds => (bound_us as f64 / 1_000_000.0).to_string(),
        }
    }

    /// Render a microsecond sum in the export unit.
    pub fn render_sum(self, sum_us: u64) -> String {
        match self {
            Self::Microseconds => sum_us.to_string(),
            Self::Seconds => (sum_us as f64 / 1_000_000.0).to_string(),
        }
    }
}

/// Whether `graph-node` holds a live source for a metric field, or whether only
/// some other process does.
///
/// # Why the type exists
///
/// The kernel enumerates four metrics snapshots. `graph-node` obtains three of
/// them and cannot obtain the fourth, and before this type said so the fact lived
/// in three doc comments that a reader had to trust. It is now declared per row
/// and checked against the kernel's own enumeration, so a name table with more
/// rows than there are live sources reads as a deliberate shape rather than as an
/// abandoned migration.
///
/// # The evidence, as of `1d66650`
///
/// It is **not** a feature gap. `graph-node` requires `server-runtime`
/// (`Cargo.toml:117`), which implies `query-service-discovery` and therefore
/// `query-transport` (`Cargo.toml:89-98`), so `TcpQueryServer` and
/// `TcpQueryCellClient` are compiled into the binary. It is an architectural
/// fact: nothing constructs one.
///
/// - `graph-node`'s query fan-in is Bolt (`ClientBoltServer::bind`,
///   `src/bin/graph-node.rs:247`) and HTTP (`ClientHttpServer::bind`, `:260`),
///   both over one `ClientQueryService` whose cell client is
///   `Arc<ScopedRoutedGraphCluster>` — in-process (`:194-196`).
/// - Cross-node work is routed at the **Bolt protocol** layer, by handing the
///   client a routing table (`ObjectStoreBoltRoutingTableProvider`, `:236-241`),
///   so there is no server-to-server query hop for a transport client to make.
/// - `QueryTransportMetrics` is owned only by `TcpQueryCellClient`
///   (`src/query/coordination.rs:1757`) and by `TcpQueryServer` and its runtime
///   (`:1874`, `:1881`, `:1937`). The only non-test construction of either in the
///   tree is `MultiCellQueryCoordinator::from_service_directory`
///   (`src/query/coordination.rs:2799`), which no binary calls — it is a library
///   facility for an embedder that brings its own fan-out.
///
/// So the transport snapshot has no `graph-node` source under any feature set or
/// configuration, and inventing a transport server to have something to enumerate
/// would be building production code to satisfy a name table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldSource {
    /// `graph-node` holds a live snapshot of this field at runtime, so both
    /// exports carry real series for it.
    GraphNode,
    /// Only a process that constructs a `TcpQueryServer` or a
    /// `TcpQueryCellClient` holds this field's source. See the type's docs for
    /// why `graph-node` is not such a process.
    ///
    /// A row marked this way is named and rendered — the field lives in the
    /// kernel and an export must not be the thing that decides which binary is
    /// allowed to have it — but on this binary it renders zeroes from a
    /// default-constructed snapshot in a test and nothing at all in production.
    TransportOnly,
}

/// Which snapshot type a counter row belongs to.
///
/// Every counter table is keyed by `(source, field)` rather than by `field`
/// alone, because the kernel's identifiers are **not** unique across the three
/// snapshots: `backpressure_waits` is a field of both
/// `ClientQueryMetricsSnapshot` and `GraphOperationalMetricsSnapshot`, and they
/// count different events at different layers. A flat table keyed by the
/// identifier would silently give one of them the other's name.
///
/// There is deliberately **no variant for `QueryTransportMetricsSnapshot`**,
/// whose twenty-three counters this binary cannot obtain — see [`FieldSource`]
/// for the evidence and [`crate::otel_metrics::TRANSPORT_ONLY_COUNTERS`] for the pinned list. Its two
/// *histograms* are named in both tables because `graph-node` renders them from a
/// snapshot handed in by a test, and a name table that decided which binary may
/// have a field would be the wrong thing -- but a counter with no value to render
/// and no name to render it under is better absent than invented.
///
/// **This enum is the trip-wire.** Both counter name tables are keyed by
/// `(source, field)` and every renderer in [`crate::admin`] takes a
/// `CounterSource`, so a transport counter cannot reach either export without a
/// variant here. Adding one does not compile until
/// [`CounterSource::field_source`]'s exhaustive match classifies it, and
/// classifying it as [`FieldSource::TransportOnly`] fails
/// [`crate::otel_metrics::tests::every_counter_source_has_a_graph_node_snapshot`] until the tables and
/// a renderer exist. That is what stops the series staying quietly missing on the
/// day a source appears.
///
/// `Hash` because [`crate::otel_metrics::NodeCounters`] keys its registered instruments by
/// `(source, field)`; see that type for why the pair and not the field alone.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum CounterSource {
    /// `ClientQueryMetricsSnapshot`. One per node, not per shard.
    Client,
    /// `GraphOperationalMetricsSnapshot`. One per shard.
    Shard,
    /// `GraphCacheMetricsSnapshot`. One per shard.
    ShardCache,
}

impl CounterSource {
    /// Every variant, so the tests that must be total over them can be.
    ///
    /// Kept in step with the enum by
    /// [`crate::otel_metrics::tests::every_counter_source_has_a_graph_node_snapshot`], which asserts
    /// the length alongside the classification — the one place a variant added
    /// without being listed here would otherwise slip through.
    pub const ALL: &'static [Self] = &[Self::Client, Self::Shard, Self::ShardCache];

    /// Where `graph-node` obtains a snapshot of this source, or that it cannot.
    ///
    /// The match is exhaustive on purpose. A variant added to
    /// [`CounterSource`] stops this compiling until its author decides which
    /// answer is true, and the accompanying comment is where the runtime
    /// call site goes.
    pub const fn field_source(self) -> FieldSource {
        match self {
            // `ClientQueryService::metrics()`, held by `graph-node.rs:194` and
            // read by `admin::metrics` at `admin.rs:648`.
            Self::Client => FieldSource::GraphNode,
            // `ScopedRoutedGraphCluster::local_shard_runtime_metrics()`, read by
            // `admin::metrics` at `admin.rs:668`. Both snapshots arrive on the
            // same `GraphShardRuntimeMetrics`.
            Self::Shard | Self::ShardCache => FieldSource::GraphNode,
        }
    }
}

/// What an exported counter counts, which is what fixes its unit.
///
/// Derived from the kernel's field identifier rather than declared per row, and
/// the derivation is the `_us` suffix: every cumulative microsecond total the
/// kernel keeps is named for it — `gc_duration_us`, `bulk_import_commit_us`,
/// `graph_compute_queue_us` — while `_bytes` identifies byte totals. A column
/// would be seventy-seven values to distinguish three cases, and it would be free to drift from the names
/// the *other* export already derives from the same convention: every one of
/// these rows is spelled `_microseconds` in [`crate::admin::PROMETHEUS_COUNTERS`].
/// [`crate::otel_metrics::tests::counters_are_named_for_their_unit`] holds the
/// derivation and both name tables together in all three directions, which is
/// what a column could not do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CounterQuantity {
    /// A count of events. UCUM `1`.
    Events,
    /// A cumulative sum of microseconds — the counter an operator divides by the
    /// matching event count to get a mean. UCUM `us`.
    Microseconds,
    /// A cumulative sum of bytes. UCUM `By`.
    Bytes,
}

impl CounterQuantity {
    /// The quantity a kernel counter field measures.
    pub fn of_field(field: &str) -> Self {
        if field.ends_with("_us") {
            Self::Microseconds
        } else if field.ends_with("_bytes") {
            Self::Bytes
        } else {
            Self::Events
        }
    }
}
