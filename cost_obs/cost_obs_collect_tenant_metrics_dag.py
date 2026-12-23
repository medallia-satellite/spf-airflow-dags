"""Cost Observability: collect tenant metrics from Prometheus.

Runs hourly and stores one hour of the per-tenant metrics that services publish to Prometheus
(``medallia_tenant_<service>_*``, see ``cost_obs/tenant_metrics.py``) in ClickHouse
``spf.tenant_metrics``. Tasks:

- ``load_tenant_metrics_sources``: reads the sources to collect from (see below) and fails early
  if the configuration is invalid.
- ``tenant_metrics_source`` (task group, one mapped instance per source, labelled
  ``<dc>/<service>``), which runs:

  - ``collect_tenant_metrics``: one instant query per metric of the service on the source's
    Prometheus HTTP API (``/api/v1/query``), at the end of the hour: ``increase()`` over the hour
    for counters, ``avg_over_time()`` for gauges. Every series becomes one row.
  - ``insert_tenant_metrics``: writes the rows to ClickHouse with ``ts`` = start of the hour.

  Each source's group runs, fails and retries on its own (2 retries, 5 minutes apart).

The hour collected is the last full hour before the run's ``data_interval_end``. The DAG runs at
minute 10 so the samples at the end of the hour have reached Prometheus. Unlike the Elasticsearch
``_stats`` snapshot, Prometheus keeps the history, so reruns and backfills (``airflow dags
backfill``) can recollect any hour still in its retention. A rerun of the same hour writes the same
rows with a newer ``collected_at`` and ``spf.tenant_metrics`` (ReplacingMergeTree) keeps only the
newest; read it with ``FINAL``.

Sources are configured per Airflow deployment in the JSON Variable
``cost_obs_tenant_metrics_sources``. Each entry ties a Prometheus HTTP connection to the ``dc``
written to ClickHouse and the service whose metrics are collected (a key of
``SERVICE_METRICS``). Every ``deployment_id`` of that service found in that Prometheus is
collected::

    [
        {
            "prometheus_conn_id": "prometheus-den",
            "dc": "den",
            "service": "elasticsearch"
        },
        {
            "prometheus_conn_id": "prometheus-den",
            "dc": "den",
            "service": "kafka"
        }
    ]

Connections: each source's ``prometheus_conn_id`` (HTTP, host = the base URL of the Prometheus API,
with its prefix if it has one, like ``/prometheus`` in Mimir; headers such as ``X-Scope-OrgID`` go in
the connection's extra) and ``sharedservices-clickhouse-spf-test`` (ClickHouse).
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from airflow.decorators import dag, task, task_group
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.http.hooks.http import HttpHook

from cost_obs.tenant_metrics import (
    CLICKHOUSE_COLUMNS,
    CLICKHOUSE_TABLE,
    SOURCES_VARIABLE,
    build_clickhouse_rows,
    build_queries,
    hour_end,
    parse_query_result,
    validate_sources,
)

log = logging.getLogger(__name__)

CLICKHOUSE_CONN_ID = "sharedservices-clickhouse-spf-test"
PROMETHEUS_QUERY_ENDPOINT = "/api/v1/query"
PROMETHEUS_TIMEOUT_SECONDS = 60


@dag(
    dag_display_name="Cost Observability: Collect Tenant Metrics",
    tags=["spf", "prometheus", "clickhouse", "cost-observability"],
    description=(
        "Collect the hourly medallia_tenant_<service>_* metrics from Prometheus "
        "into ClickHouse spf.tenant_metrics."
    ),
    doc_md=__doc__,
    max_active_runs=1,
    start_date=datetime(2026, 12, 1),
    schedule="10 * * * *",
    is_paused_upon_creation=True,
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def cost_obs_collect_tenant_metrics_dag():
    @task
    def load_tenant_metrics_sources() -> List[Dict[str, str]]:
        return validate_sources(Variable.get(SOURCES_VARIABLE, deserialize_json=True))

    @task(map_index_template="{{ source_label }}")
    def collect_tenant_metrics(prometheus_conn_id: str, dc: str, service: str) -> Dict[str, Any]:
        context = get_current_context()
        context["source_label"] = f"{dc}/{service}"
        end = hour_end(context["data_interval_end"])

        hook = HttpHook(method="GET", http_conn_id=prometheus_conn_id)
        series = []
        for query in build_queries(service):
            response = hook.run(
                endpoint=PROMETHEUS_QUERY_ENDPOINT,
                data={"query": query["promql"], "time": end.timestamp()},
                headers={"Accept": "application/json"},
                extra_options={"timeout": PROMETHEUS_TIMEOUT_SECONDS},
            )
            rows = parse_query_result(response.json(), service, query["metric"])
            log.info("%s: %d series", query["metric"], len(rows))
            series.extend(rows)
        return {"ts": end - timedelta(hours=1), "series": series}

    @task(map_index_template="{{ source_label }}")
    def insert_tenant_metrics(collected: Dict[str, Any], dc: str, service: str) -> int:
        get_current_context()["source_label"] = f"{dc}/{service}"
        rows = build_clickhouse_rows(
            collected["series"], collected["ts"], dc, service, collected_at=datetime.now(timezone.utc)
        )
        if rows:
            ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID).bulk_insert_rows(
                CLICKHOUSE_TABLE, rows, column_names=CLICKHOUSE_COLUMNS
            )
        log.info("Wrote %d rows ts=%s dc=%s service=%s", len(rows), collected["ts"], dc, service)
        return len(rows)

    # One group instance per source: collect its hour of metrics, then insert them with its dc / service.
    @task_group
    def tenant_metrics_source(prometheus_conn_id: str, dc: str, service: str):
        insert_tenant_metrics(collect_tenant_metrics(prometheus_conn_id, dc, service), dc, service)

    tenant_metrics_source.expand_kwargs(load_tenant_metrics_sources())


cost_obs_collect_tenant_metrics_dag()
