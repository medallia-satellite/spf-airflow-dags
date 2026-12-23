"""Cost Observability: Kafka service metrics, parsed from Prometheus text into ``spf.service_metrics_raw`` rows.

Two kinds of targets are scraped directly, like the Elasticsearch collector calls ``_stats``:

- every broker (telegraf, port 9273): cumulative counters per topic since the broker started, plus the
  broker's replication traffic, which has no topic;
- the cluster's kafka-heartbeat (``TOPIC_SIZE_ENABLED``): the disk used by each topic, replicas included,
  which the brokers don't report.

Nothing here imports Airflow, so it can be unit tested on its own.
"""

import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Tuple

CLUSTERS_VARIABLE = "cost_obs_kafka_clusters"
CLUSTER_FIELDS = ("dc", "namespace", "broker_url", "brokers")
SERVICE = "kafka"
HEARTBEAT_NODE = "heartbeat"
MAX_SIZE_AGE_SECONDS = 3600

CLICKHOUSE_TABLE = "spf.service_metrics_raw"
CLICKHOUSE_COLUMNS = ["ts", "dc", "service", "deployment_id", "node", "resource", "metric", "value"]

# Broker MBean name -> metric stored. The metric prefix before "_topic_" depends on the cluster's config.
TOPIC_COUNTERS = {
    "BytesInPerSec": "bytes_in_cumulative",
    "BytesOutPerSec": "bytes_out_cumulative",
    "MessagesInPerSec": "messages_in_cumulative",
    "TotalFetchRequestsPerSec": "fetch_requests_cumulative",
    "TotalProduceRequestsPerSec": "produce_requests_cumulative",
}
BROKER_COUNTERS = {
    "ReplicationBytesInPerSec": "replication_bytes_in_cumulative",
    "ReplicationBytesOutPerSec": "replication_bytes_out_cumulative",
}

SIZE_METRIC = "medallia_kafka_topic_log_size_bytes"
SIZE_TIMESTAMP_METRIC = "medallia_kafka_topic_log_size_last_success_timestamp_seconds"

# Topic names only allow [a-zA-Z0-9._-], so label values never contain escapes.
_TOPIC_LABEL = re.compile(r'[{,]topic="([^"]*)"')
_TOPIC_SAMPLE = re.compile(r"\w+?_topic_(%s)_Count(\{.*\}) (\S+)" % "|".join(TOPIC_COUNTERS))
_BROKER_SAMPLE = re.compile(r"\w+?_topics_(%s)_Count(?:\{.*\})? (\S+)" % "|".join(BROKER_COUNTERS))
_SIZE_SAMPLE = re.compile(SIZE_METRIC + r"(\{.*\}) (\S+)")
_SIZE_TIMESTAMP_SAMPLE = re.compile(SIZE_TIMESTAMP_METRIC + r"(?:\{.*\})? (\S+)")

Sample = Tuple[str, str, float]  # resource (topic, or "" for the whole broker), metric, value


def build_targets(clusters: Any) -> List[Dict[str, str]]:
    """Check the ``CLUSTERS_VARIABLE`` value and return one ``{"url", "dc", "namespace", "node"}`` per endpoint.

    Raises ``ValueError`` unless it's a non-empty list whose entries have ``CLUSTER_FIELDS``, with
    ``{broker}`` in ``broker_url`` and a positive number of ``brokers``. ``heartbeat_url`` is optional.
    """
    if not isinstance(clusters, list) or not clusters:
        raise ValueError(f"Variable {CLUSTERS_VARIABLE} must be a non-empty JSON list of clusters")
    targets = []
    for i, cluster in enumerate(clusters):
        if not isinstance(cluster, dict):
            raise ValueError(f"Variable {CLUSTERS_VARIABLE} entry {i} must be a JSON object")
        missing = [field for field in CLUSTER_FIELDS if field not in cluster]
        if missing:
            raise ValueError(f"Variable {CLUSTERS_VARIABLE} entry {i} is missing {missing}")
        brokers = cluster["brokers"]
        if type(brokers) is not int or brokers <= 0:
            raise ValueError(f"Variable {CLUSTERS_VARIABLE} entry {i}: brokers must be a positive integer")
        if "{broker}" not in cluster["broker_url"]:
            raise ValueError(f"Variable {CLUSTERS_VARIABLE} entry {i}: broker_url must contain {{broker}}")
        common = {"dc": cluster["dc"], "namespace": cluster["namespace"]}
        for broker in range(brokers):
            url = cluster["broker_url"].replace("{broker}", str(broker))
            targets.append({"url": url, "node": str(broker), **common})
        if cluster.get("heartbeat_url"):
            targets.append({"url": cluster["heartbeat_url"], "node": HEARTBEAT_NODE, **common})
    return targets


def parse_broker_metrics(lines: Iterable[str]) -> List[Sample]:
    """Keep the per-topic and replication counters of one broker. Raises ``ValueError`` if there are none."""
    samples = []
    for line in lines:
        match = _TOPIC_SAMPLE.match(line)
        if match:
            topic = _TOPIC_LABEL.search(match[2])
            if topic:
                samples.append((topic[1], TOPIC_COUNTERS[match[1]], float(match[3])))
            continue
        match = _BROKER_SAMPLE.match(line)
        if match:
            samples.append(("", BROKER_COUNTERS[match[1]], float(match[2])))
    if not samples:
        raise ValueError("The broker returned no topic metrics")
    return samples


def parse_topic_sizes(lines: Iterable[str], now: datetime) -> List[Sample]:
    """Keep the size of every topic published by the heartbeat.

    Raises ``ValueError`` if there are none or they were last read over ``MAX_SIZE_AGE_SECONDS`` ago:
    the heartbeat keeps publishing the previous sizes when it can't read new ones.
    """
    samples, last_success = [], 0.0
    for line in lines:
        match = _SIZE_SAMPLE.match(line)
        if match:
            samples.append((_TOPIC_LABEL.search(match[1])[1], "log_size_bytes", float(match[2])))
            continue
        match = _SIZE_TIMESTAMP_SAMPLE.match(line)
        if match:
            last_success = float(match[1])
    if not samples:
        raise ValueError("The heartbeat returned no topic sizes; check TOPIC_SIZE_ENABLED and its log")
    age = now.timestamp() - last_success
    if age > MAX_SIZE_AGE_SECONDS:
        raise ValueError(f"The heartbeat's topic sizes are {age:.0f}s old")
    return samples


def build_clickhouse_rows(samples: List[Sample], ts: datetime, dc: str, namespace: str, node: str) -> List[tuple]:
    """Turn one target's samples into ``spf.service_metrics_raw`` rows, in ``CLICKHOUSE_COLUMNS`` order."""
    return [(ts, dc, SERVICE, namespace, node, resource, metric, value) for resource, metric, value in samples]
