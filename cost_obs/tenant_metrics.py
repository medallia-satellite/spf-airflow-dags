"""Cost Observability: tenant metrics read from Prometheus, turned into ``spf.tenant_metrics`` rows.

Services publish per-tenant metrics with the standard contract ``medallia_tenant_<service>_<metric>``,
labelled with ``tenant_id``, ``deployment_id`` and ``service``, plus the service's resource label
(``index`` for Elasticsearch, ``topic`` for Kafka) and ``operation`` on counters.
``SERVICE_METRICS`` lists, per service, the resource label and the metrics to collect; adding a
service means adding its entry here, with no change to the table.

For one hour ``[start, end)`` every metric gets one instant query at ``end``:

- counters: ``increase(<name>_total[1h])``, summed across the publishing pods, so a counter reset
  (pod restart) doesn't turn into a negative or huge value;
- gauges: ``avg_over_time(<name>[1h])``, then ``max`` across pods, so a gauge published by several
  replicas of the same heartbeat isn't counted once per replica.

Each resulting series becomes one row, stored with ``ts = start``. Nothing here imports Airflow, so
it can be unit tested on its own.
"""

import logging
import math
from datetime import datetime, timezone
from typing import Any, Dict, List

log = logging.getLogger(__name__)

# Metrics per service. "resource_label" is the label naming the resource the work ran on (index,
# topic, database...); it's stored in the ``resource`` column. Counter names are without "_total".
SERVICE_METRICS: Dict[str, Dict[str, Any]] = {
    "elasticsearch": {
        "resource_label": "index",
        "counters": [
            "operations",
            "operation_seconds",
            "request_payload_bytes",
            "response_payload_bytes",
        ],
        "gauges": [
            "documents",
            "logical_data_bytes",
            "index_owner",
        ],
    },
    "kafka": {
        "resource_label": "topic",
        "counters": [
            "operations",
            "payload_bytes",
        ],
        "gauges": [
            "topic_owner",
        ],
    },
}

SOURCES_VARIABLE = "cost_obs_tenant_metrics_sources"
SOURCE_FIELDS = ("prometheus_conn_id", "dc", "service")
WINDOW = "1h"

CLICKHOUSE_TABLE = "spf.tenant_metrics"
CLICKHOUSE_COLUMNS = [
    "ts",
    "dc",
    "service",
    "deployment_id",
    "tenant_id",
    "resource",
    "operation",
    "metric",
    "value",
    "collected_at",
]


def validate_sources(sources: Any) -> List[Dict[str, str]]:
    """Check the ``SOURCES_VARIABLE`` value and return its sources.

    Raises ``ValueError`` unless it's a non-empty list whose entries all have ``SOURCE_FIELDS`` and
    name a service in ``SERVICE_METRICS``. Extra keys are dropped.
    """
    if not isinstance(sources, list) or not sources:
        raise ValueError(f"Variable {SOURCES_VARIABLE} must be a non-empty JSON list of sources")
    for i, source in enumerate(sources):
        if not isinstance(source, dict):
            raise ValueError(f"Variable {SOURCES_VARIABLE} entry {i} must be a JSON object")
        missing = [field for field in SOURCE_FIELDS if field not in source]
        if missing:
            raise ValueError(f"Variable {SOURCES_VARIABLE} entry {i} is missing {missing}")
        if source["service"] not in SERVICE_METRICS:
            raise ValueError(
                f"Variable {SOURCES_VARIABLE} entry {i} has unknown service {source['service']!r}; "
                f"known services: {sorted(SERVICE_METRICS)}"
            )
    log.info("Collecting tenant metrics from %d sources: %s", len(sources), sources)
    return [{field: source[field] for field in SOURCE_FIELDS} for source in sources]


def hour_end(data_interval_end: datetime) -> datetime:
    """The end of the last full hour before ``data_interval_end`` (the run at 13:10 collects 12:00-13:00)."""
    return data_interval_end.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def build_queries(service: str) -> List[Dict[str, str]]:
    """Return ``[{"metric", "promql"}]``, one per metric of ``service``, for an hour ending at query time.

    ``metric`` is the short name stored in ClickHouse (``operations``, ``documents``...).
    """
    config = SERVICE_METRICS[service]
    resource_label = config["resource_label"]
    selector = f'{{service="{service}"}}'
    queries = []
    for metric in config["counters"]:
        name = f"medallia_tenant_{service}_{metric}_total"
        by = f"deployment_id, tenant_id, {resource_label}, operation"
        queries.append({"metric": metric, "promql": f"sum by ({by}) (increase({name}{selector}[{WINDOW}]))"})
    for metric in config["gauges"]:
        name = f"medallia_tenant_{service}_{metric}"
        by = f"deployment_id, tenant_id, {resource_label}"
        queries.append({"metric": metric, "promql": f"max by ({by}) (avg_over_time({name}{selector}[{WINDOW}]))"})
    return queries


def parse_query_result(response: dict, service: str, metric: str) -> List[Dict[str, Any]]:
    """Turn a Prometheus ``/api/v1/query`` response into rows.

    Each row is ``{deployment_id, tenant_id, resource, operation, metric, value}``.

    Raises ``ValueError`` if the query failed or didn't return a vector. Missing labels become
    ``""`` (teams publish ``tenant_id="unknown"`` for unresolved tenants; ``""`` means the label was
    missing). NaN and infinite values are skipped with a warning.
    """
    if response.get("status") != "success":
        raise ValueError(f"Prometheus query for {metric} failed: {response.get('errorType')}: {response.get('error')}")
    data = response.get("data", {})
    if data.get("resultType") != "vector":
        raise ValueError(f"Prometheus query for {metric} returned {data.get('resultType')!r}, expected 'vector'")

    resource_label = SERVICE_METRICS[service]["resource_label"]
    rows = []
    for series in data.get("result", []):
        labels = series.get("metric", {})
        value = float(series["value"][1])
        if not math.isfinite(value):
            log.warning("Skipping %s %s: value %s", metric, labels, series["value"][1])
            continue
        rows.append(
            {
                "deployment_id": labels.get("deployment_id", ""),
                "tenant_id": labels.get("tenant_id", ""),
                "resource": labels.get(resource_label, ""),
                "operation": labels.get("operation", ""),
                "metric": metric,
                "value": value,
            }
        )
    return rows


def build_clickhouse_rows(
    series: List[Dict[str, Any]], ts: datetime, dc: str, service: str, collected_at: datetime
) -> List[tuple]:
    """Turn ``parse_query_result`` output into ``spf.tenant_metrics`` rows, in ``CLICKHOUSE_COLUMNS`` order.

    ``ts`` is the start of the hour the values cover; ``collected_at`` is the row version, so a rerun
    of the same hour replaces the earlier rows (the table is a ReplacingMergeTree).
    """
    rows = []
    for s in series:
        row = {"ts": ts, "dc": dc, "service": service, "collected_at": collected_at, **s}
        rows.append(tuple(row[column] for column in CLICKHOUSE_COLUMNS))
    return rows
