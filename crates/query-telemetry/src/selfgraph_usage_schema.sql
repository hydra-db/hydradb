CREATE TABLE IF NOT EXISTS selfgraph_usage_reports
(
    received_at DateTime64(3) DEFAULT now64(3),
    schema_version UInt8,
    sdk LowCardinality(String),
    version LowCardinality(String),
    os LowCardinality(String),
    arch LowCardinality(String),
    operations Map(LowCardinality(String), Array(UInt64)),
    errors Map(LowCardinality(String), UInt64)
)
ENGINE = MergeTree
ORDER BY (sdk, version, received_at)
TTL toDateTime(received_at) + INTERVAL 2 YEAR
