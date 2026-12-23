-- One day of the metrics the teams publish about their Kafka topics, per topic and tenant.
-- Params: dc, namespace, date. ts is the start of the hour each row covers.
-- FINAL because a rerun of the same hour replaces the older rows only after merges.
SELECT
    resource AS topic,
    tenant_id,
    operation,
    metric,
    sum(value) AS value
FROM spf.tenant_metrics FINAL
WHERE service = 'kafka' AND dc = %(dc)s AND deployment_id = %(namespace)s
  AND ts >= toDateTime(%(date)s, 'UTC') AND ts < toDateTime(%(date)s, 'UTC') + INTERVAL 1 DAY
  AND metric IN ('operations', 'payload_bytes', 'topic_owner')
GROUP BY topic, tenant_id, operation, metric
