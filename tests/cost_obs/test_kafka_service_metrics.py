from datetime import datetime, timezone

import pytest

from cost_obs.kafka_service_metrics import (
    CLICKHOUSE_COLUMNS,
    build_clickhouse_rows,
    build_targets,
    parse_broker_metrics,
    parse_topic_sizes,
)

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
CLUSTER = {"dc": "den", "namespace": "kafka-qa", "broker_url": "http://kafka-{broker}.x:9273/metrics", "brokers": 2}


def test_targets_are_every_broker_plus_the_heartbeat():
    targets = build_targets([{**CLUSTER, "heartbeat_url": "http://hb/metrics"}])
    assert [(t["node"], t["url"]) for t in targets] == [
        ("0", "http://kafka-0.x:9273/metrics"),
        ("1", "http://kafka-1.x:9273/metrics"),
        ("heartbeat", "http://hb/metrics"),
    ]


@pytest.mark.parametrize(
    "clusters",
    [None, [], ["x"], [{"dc": "den"}], [{**CLUSTER, "brokers": 0}], [{**CLUSTER, "brokers": "2"}],
     [{**CLUSTER, "broker_url": "http://kafka-0"}]],
)
def test_invalid_clusters_are_rejected(clusters):
    with pytest.raises(ValueError):
        build_targets(clusters)


def test_broker_metrics_keep_topic_and_replication_counters():
    lines = [
        "# TYPE kafka_v2_topic_BytesInPerSec_Count untyped",
        'kafka_v2_topic_BytesInPerSec_Count{dc="den",topic="mc.a-b"} 1.5e+03 1766400000000',
        'kafka_v2_topic_BytesInPerSec_OneMinuteRate{dc="den",topic="mc.a-b"} 7',
        'kafka_v2_topic_TotalFetchRequestsPerSec_Count{topic="t"} 9',
        'kafka_v2_topics_BytesInPerSec_Count{dc="den"} 99',
        'kafka_v2_topics_ReplicationBytesInPerSec_Count{dc="den"} 42',
    ]
    assert parse_broker_metrics(lines) == [
        ("mc.a-b", "bytes_in_cumulative", 1500.0),
        ("t", "fetch_requests_cumulative", 9.0),
        ("", "replication_bytes_in_cumulative", 42.0),
    ]


def test_broker_without_topic_metrics_is_an_error():
    with pytest.raises(ValueError):
        parse_broker_metrics(["up 1"])


def size_lines(age):
    return [
        'medallia_kafka_topic_log_size_bytes{deployment_id="kafka-qa",service="kafka",topic="t",} 2048.0',
        "medallia_kafka_topic_log_size_last_success_timestamp_seconds"
        f'{{deployment_id="kafka-qa",service="kafka",}} {NOW.timestamp() - age}',
    ]


def test_topic_sizes():
    assert parse_topic_sizes(size_lines(age=60), NOW) == [("t", "log_size_bytes", 2048.0)]


@pytest.mark.parametrize("lines", [[], size_lines(age=7200)])
def test_missing_or_old_topic_sizes_are_an_error(lines):
    with pytest.raises(ValueError):
        parse_topic_sizes(lines, NOW)


def test_rows_follow_the_table_columns():
    rows = build_clickhouse_rows([("t", "bytes_in_cumulative", 5.0)], NOW, "den", "kafka-qa", "0")
    assert dict(zip(CLICKHOUSE_COLUMNS, rows[0])) == {
        "ts": NOW, "dc": "den", "service": "kafka", "deployment_id": "kafka-qa", "node": "0",
        "resource": "t", "metric": "bytes_in_cumulative", "value": 5.0,
    }
