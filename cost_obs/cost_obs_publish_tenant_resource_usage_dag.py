"""Cost Observability: publish daily per-tenant resource usage.

Splits one day of each cluster's measured CPU, memory and storage between its tenants and writes the
result to ClickHouse ``tenant_resource_usage_daily``. There is one DAG per service, all with the same
tasks: a service only adds how to read its usage per tenant (``fetch_*_usage`` below) and how to split
each resource (``RESOURCES`` in ``cost_obs/tenant_rows.py``). Each cluster (``namespaces``
param) is a separate deployment with its own mapped task instances, so one cluster failing doesn't
block the others. Tasks:

- ``fetch_cluster_totals``: the cluster's CPU and memory for the day from ``cost.workload_usage_daily``
  (sc4 costopt), added up over every container in the cluster's namespace, both usage and requests.
  Fails if the day has no rows, so a missing collection is never published as zero.
- ``fetch_tenant_usage``: the day's usage of the service per ``tenant_id`` (0 = without a tenant).
  Elasticsearch: the hourly ``elasticsearch_index_stats``, whose ``tenant_id`` comes from the
  materialized view that fills it. Kafka: the hourly ``service_metrics_raw`` per topic, split between
  tenants with ``tenant_metrics`` (see ``cost_obs/kafka_tenant_usage.py``).
- ``publish_tenant_resource_usage``: turns both into one row per tenant and resource type and
  inserts them with the next ``revision`` for the day, so reruns never overwrite earlier results.

How each resource type is split in Elasticsearch (``weight`` is the tenant's share and adds up to 1 per
dc/service/deployment/resource_type/date, ``tenant_id = 0`` included, except in the measured
memory case described below):

| resource_type  | cluster_total                                | tenant value                                   | unit       | rung     |
|----------------|----------------------------------------------|------------------------------------------------|------------|----------|
| cpu            | CPU used by the cluster's containers         | cluster_total * tenant's share of cpu_ms       | core_hours | activity |
| cpu_request    | CPU requested by the cluster's containers    | cluster_total * tenant's share of cpu_ms       | core_hours | activity |
| memory         | memory used by the cluster's containers      | tenant's measured memory + its share of the rest by cpu_ms | gib_avg | activity |
| memory_request | memory requested by the cluster's containers | tenant's measured memory + its share of the rest by cpu_ms | gib_avg | activity |
| storage        | sum of the tenants' storage                  | tenant's measured storage                      | gib_avg    | measured |

``value = cluster_total * weight`` holds on every row with a non-zero ``cluster_total`` (``weight`` is 0
when it's 0).

- cpu_ms: search and indexing time spent on the tenant's indices during the day.
- memory: the memory Elasticsearch reports per index (``total_mem_bytes``: segments, caches,
  fielddata), averaged over the day, goes to its tenant; the rest of the cluster's memory (heap,
  page cache, overhead) is split by the tenant's share of cpu_ms. Elasticsearch 8 reports almost
  nothing per index, so the rung is ``activity``. If the tenants' measured memory adds up to more
  than the cluster's memory (only possible with partial or inconsistent data, since index memory
  lives inside the containers), each tenant keeps its measured memory, nothing is left to split,
  a warning is logged and that resource's values add up to more than ``cluster_total`` (so its
  weights add up to more than 1).
- storage: store size of the tenant's indices, measured every hour and averaged over the day
  (like storage billing), so an index deleted or created mid-day counts for the hours it existed.

The rung describes how a resource was split, so all rows of a resource on a day share it,
``tenant_id = 0`` included. If no tenant has any cpu_ms for the day, cpu and the weighted part of
memory fall back to rung ``roster``: an equal split between the known tenants (``tenant_id = 0``
gets nothing). If there are no known tenants either, everything goes to ``tenant_id = 0`` with
rung ``unattributed``.

Kafka uses the same cluster totals and rungs, with these differences:

- cpu, cpu_request: split by the fetch requests on the tenant's topics.
- memory, memory_request: split by bytes in + bytes out; nothing is measured per tenant.
- storage: disk used by the tenant's topics, replicas included, averaged over the day. The day fails
  if there are no topic sizes, so missing sizes are never published as zero.
- A shared topic's storage is split by what each tenant produced that day, which is an approximation:
  the topic's retention can be longer or shorter than a day.
- No network yet: costopt doesn't have the cluster's total.

Params ``dc`` and ``namespaces`` describe where the clusters run; each namespace is
written as its ``deployment``. Every container in the namespace counts towards the cluster totals,
helpers like ``registrator`` or ``elasticsearch-shards-reporter`` included, since they run because
of the cluster. ``date`` defaults to the run's ``ds``.

The queries are in ``cost_obs/sql/``, the rung functions in ``cost_obs/rungs.py`` and the row
building in ``cost_obs/tenant_rows.py``.

Connections: ``clickhouse_costopt_sc4`` (ClickHouse, read-only) and
``sharedservices-clickhouse-spf-test`` (ClickHouse).
"""

import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Tuple

from airflow.decorators import dag, task
from airflow.models import Param
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

from cost_obs.kafka_tenant_usage import TOPIC_TENANTS_COLUMNS, TOPIC_USAGE_COLUMNS, split_topics
from cost_obs.queries import load_query
from cost_obs.rungs import UNATTRIBUTED_TENANT_ID
from cost_obs.tenant_rows import CLICKHOUSE_COLUMNS, build_clickhouse_rows

log = logging.getLogger(__name__)

CLICKHOUSE_COSTOPT_CONN_ID = "clickhouse_costopt_sc4"
CLICKHOUSE_SPF_CONN_ID = "sharedservices-clickhouse-spf-test"
CLICKHOUSE_TABLE = "tenant_resource_usage_daily"

CLUSTER_TOTALS_SQL = load_query("workload_cluster_totals")
CLUSTER_TOTALS_COLUMNS = ["cpu_core_hours", "cpu_request_core_hours", "memory_gib", "memory_request_gib"]
INDEX_USAGE_SQL = load_query("elasticsearch_tenant_usage")
INDEX_USAGE_COLUMNS = ["tenant_id", "cpu_ms", "memory_gib", "storage_gib", "snapshots"]
TOPIC_USAGE_SQL = load_query("kafka_topic_usage")
TOPIC_TENANTS_SQL = load_query("kafka_topic_tenants")
NEXT_REVISION_SQL = load_query("next_revision")


def _fetch(hook: ClickHouseHook, sql: str, columns: List[str], query: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [dict(zip(columns, row)) for row in hook.get_records(sql, parameters=query)]


def _warn_if_missing_snapshots(snapshots: int, query: Dict[str, Any]) -> None:
    if snapshots < 24:
        log.warning("Only %d snapshots for %s, expected 24", snapshots, query)


def fetch_elasticsearch_usage(hook: ClickHouseHook, query: Dict[str, Any]) -> List[Dict[str, Any]]:
    tenant_usage = _fetch(hook, INDEX_USAGE_SQL, INDEX_USAGE_COLUMNS, query)
    if not tenant_usage:
        raise ValueError(f"No elasticsearch_index_stats for {query}; not publishing")
    _warn_if_missing_snapshots(tenant_usage[0]["snapshots"], query)
    return tenant_usage


def fetch_kafka_usage(hook: ClickHouseHook, query: Dict[str, Any]) -> List[Dict[str, Any]]:
    topic_usage = _fetch(hook, TOPIC_USAGE_SQL, TOPIC_USAGE_COLUMNS, query)
    if not topic_usage or not topic_usage[0]["size_snapshots"]:
        raise ValueError(f"No topic metrics or no topic sizes in service_metrics_raw for {query}; not publishing")
    _warn_if_missing_snapshots(topic_usage[0]["size_snapshots"], query)
    return split_topics(topic_usage, _fetch(hook, TOPIC_TENANTS_SQL, TOPIC_TENANTS_COLUMNS, query))


def build_dag(
    service: str,
    dag_id: str,
    display_name: str,
    namespaces: List[str],
    fetch_usage: Callable[[ClickHouseHook, Dict[str, Any]], List[Dict[str, Any]]],
):
    @dag(
        dag_id=dag_id,
        dag_display_name=display_name,
        tags=["spf", service, "clickhouse", "cost-observability"],
        description=f"Split a {service} cluster's daily CPU/memory/storage between tenants into ClickHouse tenant_resource_usage_daily.",
        doc_md=__doc__,
        max_active_runs=1,
        start_date=datetime(2026, 1, 1),
        # workload_usage_daily has the previous day by then; a missing day fails and is retried.
        schedule="0 6 * * *",
        is_paused_upon_creation=True,
        catchup=False,
        default_args={"retries": 3, "retry_delay": timedelta(hours=1)},
        render_template_as_native_obj=True,
        params={
            # Where the clusters run; each namespace is published as its own deployment.
            "dc": Param("den", type="string"),
            "namespaces": Param(namespaces, type="array"),
            # Day to publish (YYYY-MM-DD); empty means the run's ds.
            "date": Param("", type="string"),
        },
    )
    def publish_tenant_resource_usage_dag():
        @task
        def query_params(ds=None, params=None) -> List[Dict[str, Any]]:
            """One query per namespace."""
            return [
                {"dc": params["dc"], "namespace": namespace, "date": params["date"] or ds}
                for namespace in params["namespaces"]
            ]

        @task
        def fetch_cluster_totals(query: Dict[str, Any]) -> Dict[str, float]:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_COSTOPT_CONN_ID)
            workload_rows, *totals = hook.get_first(CLUSTER_TOTALS_SQL, parameters=query)
            if not workload_rows:
                raise ValueError(f"No workload_usage_daily rows for {query}; not publishing")
            cluster_totals = dict(zip(CLUSTER_TOTALS_COLUMNS, totals))
            log.info("Cluster totals for %s from %d workload rows: %s", query, workload_rows, cluster_totals)
            return cluster_totals

        @task
        def fetch_tenant_usage(query: Dict[str, Any]) -> List[Dict[str, Any]]:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_SPF_CONN_ID)
            tenant_usage = fetch_usage(hook, query)
            log.info(
                "%d tenants, unattributed usage: %s",
                len(tenant_usage),
                any(tenant["tenant_id"] == UNATTRIBUTED_TENANT_ID for tenant in tenant_usage),
            )
            return tenant_usage

        @task
        def publish_tenant_resource_usage(
            query_and_usage: Tuple[Dict[str, Any], Dict[str, float], List[Dict[str, Any]]],
        ) -> int:
            query, cluster_totals, tenant_usage = query_and_usage
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_SPF_CONN_ID)
            revision = hook.get_first(NEXT_REVISION_SQL, parameters={**query, "service": service})[0]
            rows = build_clickhouse_rows(
                cluster_totals,
                tenant_usage,
                date.fromisoformat(query["date"]),
                query["dc"],
                service,
                query["namespace"],
                revision,
                datetime.now(timezone.utc),
            )
            hook.bulk_insert_rows(CLICKHOUSE_TABLE, rows, column_names=CLICKHOUSE_COLUMNS)
            log.info("Wrote %d rows for %s as revision %d", len(rows), query, revision)
            return len(rows)

        queries = query_params()
        # Mapped instances line up by index, so zip pairs each namespace's query with its totals and usage.
        publish_tenant_resource_usage.expand(
            query_and_usage=queries.zip(fetch_cluster_totals.expand(query=queries), fetch_tenant_usage.expand(query=queries))
        )

    return publish_tenant_resource_usage_dag()


build_dag(
    service="elasticsearch",
    dag_id="cost_obs_publish_tenant_resource_usage_dag",
    display_name="Cost Observability: Publish Tenant Resource Usage",
    namespaces=["sharedservices-elasticsearch", "sharedservices-elasticsearch-wordtags"],
    fetch_usage=fetch_elasticsearch_usage,
)
build_dag(
    service="kafka",
    dag_id="cost_obs_publish_kafka_tenant_resource_usage_dag",
    display_name="Cost Observability: Publish Kafka Tenant Resource Usage",
    namespaces=["sharedservices-kafka-qa"],
    fetch_usage=fetch_kafka_usage,
)
