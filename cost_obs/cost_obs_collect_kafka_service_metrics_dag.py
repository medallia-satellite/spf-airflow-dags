"""Cost Observability: collect Kafka service metrics.

Runs hourly and takes one snapshot of the per-topic metrics of every configured Kafka cluster, stored in
ClickHouse ``spf.service_metrics_raw``. Tasks:

- ``load_kafka_targets``: reads the clusters (see below), fails early if the configuration is invalid and
  returns one target per broker, plus the heartbeat of each cluster that has one.
- ``collect_service_metrics`` (one mapped instance per target, labelled ``<dc>/<namespace>/<node>``):
  ``GET /metrics`` on the target, keeps the metrics in ``cost_obs/kafka_service_metrics.py`` and inserts
  them. Collecting and inserting are one task because a snapshot is too big for XCom. Each target fails
  and retries on its own (2 retries, 5 minutes apart), so a broker that is down doesn't lose the others.

``ts`` is when the target answered (UTC), not the run's data interval: like the Elasticsearch ``_stats``
snapshot it can't be backfilled, and a rerun adds an extra snapshot. ``*_cumulative`` metrics count since
the broker started, so usage is the difference between two snapshots of the same broker, and a lower value
means the broker restarted.

Clusters are configured per Airflow deployment in the JSON Variable ``cost_obs_kafka_clusters``.
``{broker}`` is replaced with 0 to ``brokers`` - 1; ``heartbeat_url`` is optional and adds topic sizes::

    [
        {
            "dc": "den",
            "namespace": "sharedservices-kafka-qa",
            "broker_url": "http://kafka-{broker}.kafka.sharedservices-kafka-qa:9273/metrics",
            "brokers": 5,
            "heartbeat_url": "http://kafka-heartbeat-tenant-metrics.sharedservices-kafka-qa:9464/metrics"
        }
    ]

Connection: ``sharedservices-clickhouse-spf-test`` (ClickHouse).
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, List

import requests
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

from cost_obs.kafka_service_metrics import (
    CLICKHOUSE_COLUMNS,
    CLICKHOUSE_TABLE,
    CLUSTERS_VARIABLE,
    HEARTBEAT_NODE,
    build_clickhouse_rows,
    build_targets,
    parse_broker_metrics,
    parse_topic_sizes,
)

log = logging.getLogger(__name__)

CLICKHOUSE_CONN_ID = "sharedservices-clickhouse-spf-test"
METRICS_TIMEOUT_SECONDS = 60


@dag(
    dag_display_name="Cost Observability: Collect Kafka Service Metrics",
    tags=["spf", "kafka", "clickhouse", "cost-observability"],
    description="Collect per-topic traffic, requests and storage from Kafka into ClickHouse spf.service_metrics_raw.",
    doc_md=__doc__,
    max_active_runs=1,
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    is_paused_upon_creation=True,
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def cost_obs_collect_kafka_service_metrics_dag():
    @task
    def load_kafka_targets() -> List[Dict[str, str]]:
        return build_targets(Variable.get(CLUSTERS_VARIABLE, deserialize_json=True))

    @task(map_index_template="{{ target_label }}")
    def collect_service_metrics(url: str, dc: str, namespace: str, node: str) -> int:
        get_current_context()["target_label"] = f"{dc}/{namespace}/{node}"
        response = requests.get(url, timeout=METRICS_TIMEOUT_SECONDS)
        response.raise_for_status()
        ts = datetime.now(timezone.utc)
        lines = response.text.splitlines()
        samples = parse_topic_sizes(lines, ts) if node == HEARTBEAT_NODE else parse_broker_metrics(lines)
        rows = build_clickhouse_rows(samples, ts, dc, namespace, node)
        ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID).bulk_insert_rows(
            CLICKHOUSE_TABLE, rows, column_names=CLICKHOUSE_COLUMNS
        )
        log.info("Wrote %d rows ts=%s dc=%s namespace=%s node=%s", len(rows), ts, dc, namespace, node)
        return len(rows)

    collect_service_metrics.expand_kwargs(load_kafka_targets())


cost_obs_collect_kafka_service_metrics_dag()
