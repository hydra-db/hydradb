//! Service identity and the environment-driven configuration.

use std::time::Duration;

/// Which binary is emitting.
///
/// The two binaries currently log in two different formats with no service or
/// binary name on either, so the only way to tell a `graph-node` line from a
/// `graph-indexer` line in a shared sink is to recognise the message text.
/// This type is what fixes that, and it is the one argument [`crate::init`]
/// cannot default.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ServiceIdentity {
    /// `src/bin/graph-node.rs` — serves Bolt and HTTP, owns cell writers.
    GraphNode,
    /// `src/bin/graph-indexer.rs` — the artifact compile loop.
    GraphIndexer,
}

impl ServiceIdentity {
    /// The OTel `service.name` resource attribute. This is what a backend
    /// groups and filters by.
    pub fn service_name(self) -> &'static str {
        match self {
            Self::GraphNode => "hydradb-graph-node",
            Self::GraphIndexer => "hydradb-graph-indexer",
        }
    }

    /// A flat `binary` field stamped on every log line.
    ///
    /// Redundant with `service.name` on purpose. Resource attributes live
    /// outside the log record, so somebody tailing a pod with `grep` at 2am
    /// cannot see them. Both, not one.
    pub fn binary(self) -> &'static str {
        match self {
            Self::GraphNode => "graph-node",
            Self::GraphIndexer => "graph-indexer",
        }
    }

    /// The binary's own `EnvFilter` variable, checked before `RUST_LOG`.
    ///
    /// Separate variables matter more than they look: today both binaries read
    /// `RUST_LOG`, so turning the indexer up to `debug` in a shared chart also
    /// turns up three graph-nodes serving live query traffic.
    pub fn log_env_var(self) -> &'static str {
        match self {
            Self::GraphNode => "GRAPH_NODE_LOG",
            Self::GraphIndexer => "GRAPH_INDEXER_LOG",
        }
    }
}

/// Which OTLP wire encoding to use.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub enum OtlpProtocol {
    /// `http/protobuf`. The default: no `tonic`/`hyper` stack, and it traverses
    /// proxies and service meshes without configuration.
    #[default]
    HttpProtobuf,
    /// `grpc`. Somewhat more efficient at high span volume, which is not
    /// currently the constraint.
    Grpc,
}

impl OtlpProtocol {
    fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "http/protobuf" | "http/proto" => Some(Self::HttpProtobuf),
            "grpc" => Some(Self::Grpc),
            _ => None,
        }
    }
}

/// Trace sampler selected by `OTEL_TRACES_SAMPLER`.
///
/// When the standard selector is unset, HydraDB keeps its existing sampler:
/// the configured ratio plus the small set of spans that are always retained.
/// Once an operator selects a standard OTel sampler, its standard semantics
/// apply and the ratio argument is only read by the two ratio-based samplers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TraceSampler {
    /// HydraDB's default ratio sampler with its forced-keep span rules.
    #[default]
    HydraDb,
    /// OTel `always_on`.
    AlwaysOn,
    /// OTel `always_off`.
    AlwaysOff,
    /// OTel `traceidratio`.
    TraceIdRatio,
    /// OTel `parentbased_always_on`.
    ParentBasedAlwaysOn,
    /// OTel `parentbased_always_off`.
    ParentBasedAlwaysOff,
    /// OTel `parentbased_traceidratio`.
    ParentBasedTraceIdRatio,
}

/// Everything [`crate::init`] needs.
///
/// Built with [`TelemetryConfig::from_env`] in the binaries and by hand in
/// tests. Nothing here reads a clock or opens a socket; construction is pure,
/// which is what makes the resolution rules below testable without an
/// environment.
#[derive(Clone, Debug)]
pub struct TelemetryConfig {
    /// Which binary. No default.
    pub identity: ServiceIdentity,
    /// `EnvFilter` directives.
    pub filter: String,
    /// Emit JSON rather than human-readable text.
    pub json: bool,
    /// OTLP collector endpoint. `None` disables the exporter entirely.
    pub otlp_endpoint: Option<String>,
    /// Extra OTLP headers, typically auth, as `key=value` pairs.
    pub otlp_headers: Vec<(String, String)>,
    /// OTLP wire encoding.
    pub otlp_protocol: OtlpProtocol,
    /// Whether the OTLP *log* pipeline is installed.
    ///
    /// Separate from [`Self::otlp_endpoint`] because logs are the one signal
    /// that has a second, independent route out of the pod. In Kubernetes the
    /// stdout JSON lines are collected by the Vector DaemonSet, which parses
    /// them and dual-writes to ClickHouse and the OTLP collectors — so with
    /// this on, every line reaches the backend *twice*, once from here and once
    /// from Vector. Traces and metrics have no such second path and are not
    /// affected by this flag.
    pub otlp_logs: bool,
    /// Ratio used by HydraDB's default sampler or an explicitly selected OTel ratio sampler.
    pub sample_ratio: f64,
    /// OTel trace sampler selected by `OTEL_TRACES_SAMPLER`, if any.
    pub trace_sampler: TraceSampler,
    /// Export batch timeout.
    pub export_timeout: Duration,
    /// How often the metrics reader collects and exports.
    ///
    /// Also the period of the collection task that feeds the observable
    /// instruments, and therefore how often the two cache-gauge sets take their
    /// mutexes — the one metrics cost that is not a relaxed atomic load.
    pub metric_export_interval: Duration,
    /// `service.version`, and the `version` field `layers.rs` stamps on every
    /// log line.
    ///
    /// Defaults to [`BuildInfo::version_string`] — `0.1.0+a1b2c3d4e5f6` — not
    /// the bare `CARGO_PKG_VERSION`. That single substitution is what puts the
    /// commit on all of a deployment's logs: the Vector agent buckets any field
    /// without a dedicated column into ClickHouse's `attributes` map, so this
    /// lands as `attributes['version']` on every row with no pipeline change.
    ///
    /// [`BuildInfo::version_string`]: crate::BuildInfo::version_string
    pub service_version: String,
    /// `service.instance.id` — the pod name.
    pub instance_id: String,
    /// `deployment.environment.name`.
    pub deployment_environment: Option<String>,
    /// Read-path slow-query threshold, in milliseconds.
    pub slow_query_ms: u64,
}

impl TelemetryConfig {
    /// Default sampling ratio. A starting guess, not a derived number — revisit
    /// once the span volume from a three-node staging cluster is known.
    pub const DEFAULT_SAMPLE_RATIO: f64 = 0.05;

    /// Default slow-query threshold.
    pub const DEFAULT_SLOW_QUERY_MS: u64 = 1_000;

    /// Default metric export interval: 60s.
    ///
    /// Matched to a Prometheus scrape rather than picked for smoothness. The
    /// counters are lock-free atomic loads and could be collected far more
    /// often; the two cache-gauge sets take a dozen cache mutexes per cell per
    /// collection, and those are the same mutexes the read path takes on every
    /// lookup. 60s keeps that to once a minute.
    pub const DEFAULT_METRIC_EXPORT_INTERVAL: Duration = Duration::from_secs(60);

    /// A config that installs the fmt layer only. The base for tests, and what
    /// [`Self::from_env`] degrades to when no OTLP endpoint is set.
    pub fn new(identity: ServiceIdentity) -> Self {
        Self {
            identity,
            filter: "info".to_string(),
            json: true,
            otlp_endpoint: None,
            otlp_headers: Vec::new(),
            otlp_protocol: OtlpProtocol::default(),
            otlp_logs: true,
            sample_ratio: Self::DEFAULT_SAMPLE_RATIO,
            trace_sampler: TraceSampler::default(),
            export_timeout: Duration::from_secs(10),
            metric_export_interval: Self::DEFAULT_METRIC_EXPORT_INTERVAL,
            service_version: crate::build_info::BUILD_INFO.version_string(),
            instance_id: "unknown".to_string(),
            deployment_environment: None,
            slow_query_ms: Self::DEFAULT_SLOW_QUERY_MS,
        }
    }

    /// Read the configuration from the process environment.
    ///
    /// Standard `OTEL_*` names wherever OTel defines one — the collector
    /// sidecar already sets those, and nobody should have to learn a
    /// HydraDB-specific spelling for an endpoint.
    ///
    /// **An unset `OTEL_EXPORTER_OTLP_ENDPOINT` means no exporter.** Tests,
    /// `cargo run` and the examples must not need a collector, must not block
    /// on startup, and must not print a connection error every five seconds.
    pub fn from_env(identity: ServiceIdentity) -> Self {
        Self::from_env_with(identity, |key| std::env::var(key).ok())
    }

    /// [`Self::from_env`] against an arbitrary lookup, so the resolution rules
    /// can be tested without mutating the real environment — which is process
    /// global and makes concurrent tests flaky.
    pub fn from_env_with<F>(identity: ServiceIdentity, get: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut config = Self::new(identity);

        // Per-binary filter first, then RUST_LOG, then the `info` default.
        config.filter = get(identity.log_env_var())
            .or_else(|| get("RUST_LOG"))
            .unwrap_or_else(|| "info".to_string());

        if let Some(value) = get("GRAPH_LOG_FORMAT") {
            config.json = !value.eq_ignore_ascii_case("text");
        }

        config.otlp_endpoint = get("OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        if let Some(raw) = get("OTEL_EXPORTER_OTLP_HEADERS") {
            config.otlp_headers = parse_headers(&raw);
        }

        if let Some(protocol) = get("OTEL_EXPORTER_OTLP_PROTOCOL").as_deref().and_then(OtlpProtocol::parse) {
            config.otlp_protocol = protocol;
        }

        // `OTEL_LOGS_EXPORTER` is the OTel-defined per-signal selector, and
        // `none` is its defined value for "install no exporter for this
        // signal". Only that exact value disables the pipeline: an unrecognised
        // spelling (`console`, a typo) leaves logs exporting, because silently
        // dropping a signal is a worse failure than exporting one the operator
        // meant to route elsewhere. In Kubernetes this is set to `none` and
        // Vector carries the stdout lines instead — see `otlp_logs`.
        if let Some(value) = get("OTEL_LOGS_EXPORTER") {
            config.otlp_logs = !value.trim().eq_ignore_ascii_case("none");
        }

        // Match the six samplers implemented by opentelemetry_sdk. Unknown
        // values retain HydraDB's conservative default rather than unexpectedly
        // sampling every trace.
        if let Some(sampler) = get("OTEL_TRACES_SAMPLER").filter(|value| !value.trim().is_empty()) {
            config.trace_sampler = match sampler.trim() {
                "always_on" => TraceSampler::AlwaysOn,
                "always_off" => TraceSampler::AlwaysOff,
                "traceidratio" => TraceSampler::TraceIdRatio,
                "parentbased_always_on" => TraceSampler::ParentBasedAlwaysOn,
                "parentbased_always_off" => TraceSampler::ParentBasedAlwaysOff,
                "parentbased_traceidratio" => TraceSampler::ParentBasedTraceIdRatio,
                value => {
                    eprintln!("hydradb-telemetry: unrecognized OTEL_TRACES_SAMPLER={value:?}; using HydraDB's default sampler");
                    TraceSampler::HydraDb
                }
            };

            if matches!(
                config.trace_sampler,
                TraceSampler::TraceIdRatio | TraceSampler::ParentBasedTraceIdRatio
            ) {
                // Match the OTel SDK fallback: a missing or invalid ratio is
                // 1.0 for an explicitly selected ratio sampler.
                let sampler_arg = get("OTEL_TRACES_SAMPLER_ARG");
                let ratio = sampler_arg
                    .as_deref()
                    .and_then(|value| value.trim().parse::<f64>().ok())
                    .filter(|ratio| (0.0..=1.0).contains(ratio));

                config.sample_ratio = match ratio {
                    Some(ratio) => ratio,
                    None => {
                        if let Some(value) = sampler_arg {
                            eprintln!("hydradb-telemetry: invalid OTEL_TRACES_SAMPLER_ARG={value:?}; using 1.0");
                        }
                        1.0
                    }
                };
            }
        } else if let Some(ratio) = get("OTEL_TRACES_SAMPLER_ARG")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|ratio| (0.0..=1.0).contains(ratio))
        {
            // Without a selector, preserve HydraDB's standalone ratio setting
            // and its forced-keep rules. Invalid ratios retain the 5% default.
            config.sample_ratio = ratio;
        }

        if let Some(ms) = get("GRAPH_SLOW_QUERY_MS").and_then(|value| value.trim().parse().ok()) {
            config.slow_query_ms = ms;
        }

        // `OTEL_METRIC_EXPORT_INTERVAL` is the OTel-defined name and is in
        // milliseconds. Zero is rejected rather than honoured: it would spin the
        // reader thread and, with it, the collection task holding the cache
        // mutexes — a telemetry setting that can stall the read path is one a
        // typo must not be able to reach.
        if let Some(interval) = get("OTEL_METRIC_EXPORT_INTERVAL")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis)
        {
            config.metric_export_interval = interval;
        }

        // Kept as an escape hatch, but no longer the way the build is
        // identified: the default now carries the commit, and an operator who
        // sets this replaces a value the compiler proved with one a chart
        // asserts. Worth doing to name a release train; not worth doing to
        // restate a version.
        if let Some(version) = get("GRAPH_BUILD_VERSION") {
            config.service_version = version;
        }

        config.instance_id = get("POD_NAME").or_else(|| get("HOSTNAME")).unwrap_or_else(|| "unknown".to_string());

        config.deployment_environment = get("DEPLOYMENT_ENVIRONMENT").or_else(|| get("ENVIRONMENT"));

        config
    }

    /// Whether an OTLP exporter will be installed.
    pub fn otlp_enabled(&self) -> bool {
        self.otlp_endpoint.is_some()
    }
}

/// Parse the `OTEL_EXPORTER_OTLP_HEADERS` format: comma-separated `key=value`.
///
/// A value may itself contain `=` (base64 padding in a bearer token is the
/// common case), so the split is on the *first* `=` only.
fn parse_headers(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            let key = key.trim();
            if key.is_empty() {
                return None;
            }
            Some((key.to_string(), value.trim().to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{ServiceIdentity, TelemetryConfig, TraceSampler};

    fn config(sampler: Option<&str>, sampler_arg: Option<&str>) -> TelemetryConfig {
        TelemetryConfig::from_env_with(ServiceIdentity::GraphNode, |key| match key {
            "OTEL_TRACES_SAMPLER" => sampler.map(str::to_owned),
            "OTEL_TRACES_SAMPLER_ARG" => sampler_arg.map(str::to_owned),
            _ => None,
        })
    }

    #[test]
    fn standalone_sampler_arg_updates_hydradb_default_ratio() {
        let config = config(None, Some("0.8"));

        assert_eq!(config.trace_sampler, TraceSampler::HydraDb);
        assert_eq!(config.sample_ratio, 0.8);
    }

    #[test]
    fn invalid_standalone_sampler_arg_keeps_hydradb_default_ratio() {
        for ratio in ["not-a-ratio", "-0.1", "1.1"] {
            let config = config(None, Some(ratio));

            assert_eq!(config.trace_sampler, TraceSampler::HydraDb);
            assert_eq!(config.sample_ratio, TelemetryConfig::DEFAULT_SAMPLE_RATIO);
        }
    }

    #[test]
    fn always_on_sampler_is_honored_and_ignores_ratio_argument() {
        let config = config(Some("always_on"), Some("0.0"));

        assert_eq!(config.trace_sampler, TraceSampler::AlwaysOn);
        assert_eq!(config.sample_ratio, TelemetryConfig::DEFAULT_SAMPLE_RATIO);
    }

    #[test]
    fn ratio_sampler_uses_its_argument() {
        let config = config(Some("traceidratio"), Some("0.8"));

        assert_eq!(config.trace_sampler, TraceSampler::TraceIdRatio);
        assert_eq!(config.sample_ratio, 0.8);
    }

    #[test]
    fn parent_based_ratio_sampler_uses_its_argument() {
        let config = config(Some("parentbased_traceidratio"), Some("0.25"));

        assert_eq!(config.trace_sampler, TraceSampler::ParentBasedTraceIdRatio);
        assert_eq!(config.sample_ratio, 0.25);
    }

    #[test]
    fn parent_based_always_samplers_are_recognized() {
        assert_eq!(
            config(Some("parentbased_always_on"), Some("0.0")).trace_sampler,
            TraceSampler::ParentBasedAlwaysOn
        );
        assert_eq!(
            config(Some("parentbased_always_off"), Some("1.0")).trace_sampler,
            TraceSampler::ParentBasedAlwaysOff
        );
    }

    #[test]
    fn invalid_ratio_for_selected_ratio_sampler_falls_back_to_one() {
        for (sampler, expected) in [
            ("traceidratio", TraceSampler::TraceIdRatio),
            ("parentbased_traceidratio", TraceSampler::ParentBasedTraceIdRatio),
        ] {
            for ratio in ["not-a-ratio", "5%", "20", "-0.1", "1.1"] {
                let config = config(Some(sampler), Some(ratio));

                assert_eq!(config.trace_sampler, expected);
                assert_eq!(config.sample_ratio, 1.0);
            }
        }
    }

    #[test]
    fn unknown_sampler_keeps_hydradb_default_and_ignores_ratio_argument() {
        let config = config(Some("typo"), Some("1.0"));

        assert_eq!(config.trace_sampler, TraceSampler::HydraDb);
        assert_eq!(config.sample_ratio, TelemetryConfig::DEFAULT_SAMPLE_RATIO);
    }

    #[test]
    fn empty_sampler_is_treated_as_unset() {
        for sampler in ["", " \t "] {
            let config = config(Some(sampler), Some("1.0"));

            assert_eq!(config.trace_sampler, TraceSampler::HydraDb);
            assert_eq!(config.sample_ratio, 1.0);
        }
    }
}
