-- One day of a Kafka cluster's usage, per topic. Params: dc, namespace, date.
--
-- Snapshots are hourly, so the day's are those in (00:30, 24:30] UTC, like in elasticsearch_tenant_usage.sql.
-- The counters are cumulative per broker, so usage is the difference with the previous snapshot of the
-- same broker, which adds up across any number of snapshots. The day before is read only to have it.
--   - A lower value means the broker restarted: it counts from 0, so the value is the usage since then.
--   - A topic that wasn't in the broker's previous snapshots is new there, so its whole value counts.
--   - A broker without previous snapshots has no baseline: its first one counts as 0.
-- Storage is averaged over the heartbeat's snapshots, so a topic missing from some counts as 0 for those.
WITH
    toDateTime(%(date)s, 'UTC') + INTERVAL 30 MINUTE AS day_start,
    day_start + INTERVAL 1 DAY AS day_end,
    snapshots AS (
        SELECT ts, node, resource, metric, value
        FROM spf.service_metrics_raw
        WHERE service = 'kafka' AND dc = %(dc)s AND deployment_id = %(namespace)s
          AND ts > day_start - INTERVAL 1 DAY AND ts <= day_end
          AND metric IN ('fetch_requests_cumulative', 'bytes_in_cumulative', 'bytes_out_cumulative', 'log_size_bytes')
    ),
    (SELECT uniqExact(ts) FROM snapshots WHERE metric = 'log_size_bytes' AND ts > day_start) AS size_snapshots,
    samples AS (
        SELECT
            ts, resource, metric, value,
            min(ts) OVER (PARTITION BY node) AS node_first_ts,
            lagInFrame(toNullable(value)) OVER (
                PARTITION BY node, resource, metric ORDER BY ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS previous
        FROM snapshots
    ),
    usage AS (
        SELECT
            resource, metric,
            multiIf(
                metric = 'log_size_bytes', value,
                previous IS NULL, if(ts = node_first_ts, 0, value),
                value >= previous, value - previous,
                value
            ) AS used
        FROM samples
        WHERE ts > day_start
    )
SELECT
    resource AS topic,
    assumeNotNull(sumIf(used, metric = 'fetch_requests_cumulative')) AS fetch_requests,
    assumeNotNull(sumIf(used, metric IN ('bytes_in_cumulative', 'bytes_out_cumulative'))) AS traffic_bytes,
    if(size_snapshots = 0, 0, assumeNotNull(sumIf(used, metric = 'log_size_bytes')) / size_snapshots / 1073741824) AS storage_gib,
    size_snapshots
FROM usage
GROUP BY resource
