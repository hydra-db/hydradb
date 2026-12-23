use hydradb::cgroup_directory;

/// Thread, scheduler and CPU-throttling gauges, sampled with the memory
/// snapshot and exported by `crate::otel_metrics::node_runtime`.
///
/// Every field is optional and an absent one is not exported: there is no
/// `/proc` on macOS, cgroup v1 has no `cpu.stat` in the unified layout, and a
/// cgroup v2 without the cpu controller enabled reports usage but no
/// throttling. A zero would claim a measurement nobody took.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeGauges {
    /// The `Threads:` row of `/proc/self/status`.
    pub(crate) threads: Option<u64>,
    pub(crate) cgroup_cpu: Option<CgroupCpu>,
    pub(crate) tokio: Option<TokioRuntime>,
}

/// Cumulative CPU accounting from cgroup v2 `cpu.stat`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub(crate) struct CgroupCpu {
    pub(crate) usage_usec: Option<u64>,
    /// Enforcement periods in which the cgroup was throttled.
    pub(crate) nr_throttled: Option<u64>,
    pub(crate) throttled_usec: Option<u64>,
}

/// The tokio runtime's stable metrics, read from the handle the sampler runs on.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TokioRuntime {
    pub(crate) workers: u64,
    pub(crate) alive_tasks: u64,
    pub(crate) global_queue_depth: u64,
}

impl TokioRuntime {
    /// `None` outside a runtime. Three loads from the scheduler's own counters,
    /// cheap enough to read on a worker.
    pub(crate) fn current() -> Option<Self> {
        let metrics = tokio::runtime::Handle::try_current().ok()?.metrics();
        Some(Self {
            workers: metrics.num_workers() as u64,
            alive_tasks: metrics.num_alive_tasks() as u64,
            global_queue_depth: metrics.global_queue_depth() as u64,
        })
    }
}

impl RuntimeGauges {
    /// A fresh reading, for an exporter that does not hold the sampler. The
    /// file reads run on the blocking pool, like the sampler's own.
    #[cfg_attr(not(feature = "otlp"), allow(dead_code))]
    pub(crate) async fn read() -> Self {
        let tokio = TokioRuntime::current();
        let (threads, cgroup_cpu) = run_blocking(|| (read_threads(), cgroup_directory().as_deref().and_then(read_cgroup_cpu)))
            .await
            .unwrap_or_default();
        Self {
            threads,
            cgroup_cpu,
            tokio,
        }
    }
}

pub(crate) async fn run_blocking<F, T>(operation: F) -> Result<T, tokio::task::JoinError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation).await
}

pub(crate) fn field(input: &str, key: &str) -> Option<u64> {
    input.lines().find_map(|line| {
        let mut words = line.split_ascii_whitespace();
        (words.next()? == key).then(|| words.next()?.parse().ok()).flatten()
    })
}

pub(crate) fn read_cgroup_cpu(dir: &std::path::Path) -> Option<CgroupCpu> {
    parse_cgroup_cpu(&std::fs::read_to_string(dir.join("cpu.stat")).ok()?)
}

/// `None` when the file carries none of the three rows, so an unreadable or
/// foreign file is absent rather than a set of zeroes.
pub(crate) fn parse_cgroup_cpu(stat: &str) -> Option<CgroupCpu> {
    let cpu = CgroupCpu {
        usage_usec: field(stat, "usage_usec"),
        nr_throttled: field(stat, "nr_throttled"),
        throttled_usec: field(stat, "throttled_usec"),
    };
    (cpu != CgroupCpu::default()).then_some(cpu)
}

/// `None` wherever `/proc` does not exist, which is every non-Linux target.
pub(crate) fn read_threads() -> Option<u64> {
    parse_threads(&std::fs::read_to_string("/proc/self/status").ok()?)
}

pub(crate) fn parse_threads(status: &str) -> Option<u64> {
    status.lines().find_map(|line| line.strip_prefix("Threads:")?.trim().parse().ok())
}
