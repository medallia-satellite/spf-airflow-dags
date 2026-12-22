-- Cost Observability: metrics the services measure about themselves, one snapshot per row.
--
-- Written by: cost_obs_collect_kafka_service_metrics_dag -> spf.service_metrics_raw
--
-- Apply once per ClickHouse cluster, after cost_obs_initial_schema.sql (which creates the spf
-- Replicated database):
--   clickhouse-client --multiquery < cost_obs/sql/service_metrics_schema.sql
--
-- Long format, so a new service only adds metric values, never columns:
--   ts             when the node answered (UTC); each node has its own
--   deployment_id  namespace of the cluster
--   node           broker id, or 'heartbeat' for cluster-wide values
--   resource       topic; '' for metrics of the whole node
--   metric         *_cumulative: counter since the node started; the rest are values at ts
CREATE TABLE IF NOT EXISTS spf.service_metrics_raw
(
    `ts` DateTime,
    `dc` LowCardinality(String),
    `service` LowCardinality(String),
    `deployment_id` LowCardinality(String),
    `node` LowCardinality(String),
    `resource` String,
    `metric` LowCardinality(String),
    `value` Float64
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toYYYYMM(ts)
ORDER BY (dc, service, deployment_id, metric, resource, node, ts)
TTL ts + INTERVAL 1 MONTH
SETTINGS index_granularity = 8192;
