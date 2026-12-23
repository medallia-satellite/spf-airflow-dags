-- Cost Observability: per-tenant metrics published by the services, one hour per row.
--
-- Written by: cost_obs_collect_tenant_metrics_dag -> spf.tenant_metrics
--
-- Apply once per ClickHouse cluster, after cost_obs_initial_schema.sql (which creates the spf
-- Replicated database):
--   clickhouse-client --multiquery < cost_obs/sql/tenant_metrics_schema.sql
--
-- Long format, so a new service only adds metric values, never columns:
--   ts            start of the hour the value covers (UTC)
--   service       elasticsearch, kafka...; deployment_id is the label the service publishes
--   tenant_id     the tenant_id label as published ('unknown' when the team couldn't resolve it, '' if the label is missing)
--   resource      the service's resource label: index, topic, database...
--   operation     operation label of counters ('' for gauges)
--   metric        short metric name: operations, operation_seconds, documents...
--   value         counters: increase() over the hour; gauges: average over the hour
--   collected_at  when the row was written; a rerun of the same hour replaces the older rows
--
-- ReplacingMergeTree dedupes reruns only after merges: read with FINAL.
CREATE TABLE IF NOT EXISTS spf.tenant_metrics
(
    `ts` DateTime,
    `dc` LowCardinality(String),
    `service` LowCardinality(String),
    `deployment_id` LowCardinality(String),
    `tenant_id` String,
    `resource` String,
    `operation` LowCardinality(String),
    `metric` LowCardinality(String),
    `value` Float64,
    `collected_at` DateTime
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', collected_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (dc, service, deployment_id, metric, ts, tenant_id, resource, operation)
TTL ts + INTERVAL 13 MONTH
SETTINGS index_granularity = 8192;
