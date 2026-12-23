"""Behaviour of ``split_topics``: how each topic's usage reaches its tenants."""

import logging

import pytest

from cost_obs.kafka_tenant_usage import split_topics
from cost_obs.rungs import UNATTRIBUTED_TENANT_ID as UNKNOWN


def usage(topic, fetch=100.0, traffic=1000.0, storage=10.0):
    return {"topic": topic, "fetch_requests": fetch, "traffic_bytes": traffic, "storage_gib": storage, "size_snapshots": 24}


def published(topic, tenant_id, metric, value, operation=""):
    return {"topic": topic, "tenant_id": tenant_id, "operation": operation, "metric": metric, "value": value}


def split(topic_usage, topic_tenants, column):
    return {t["tenant_id"]: t[column] for t in split_topics(topic_usage, topic_tenants)}


def test_dedicated_topic_goes_to_its_owner():
    rows = [published("t", "7", "topic_owner", 1.0), published("t", "8", "payload_bytes", 50.0, "consume")]
    assert split_topics([usage("t")], rows) == [
        {"tenant_id": 7, "fetch_requests": 100.0, "traffic_bytes": 1000.0, "storage_gib": 10.0}
    ]


def test_shared_topic_splits_activity_by_all_bytes_and_storage_by_produced_bytes():
    rows = [
        published("t", "1", "payload_bytes", 10.0, "produce"),
        published("t", "1", "payload_bytes", 50.0, "consume"),
        published("t", "2", "payload_bytes", 30.0, "produce"),
        published("t", "unknown", "payload_bytes", 10.0, "consume"),
    ]
    assert split([usage("t")], rows, "fetch_requests") == pytest.approx({UNKNOWN: 10.0, 1: 60.0, 2: 30.0})
    assert split([usage("t")], rows, "traffic_bytes") == pytest.approx({UNKNOWN: 100.0, 1: 600.0, 2: 300.0})
    assert split([usage("t")], rows, "storage_gib") == pytest.approx({UNKNOWN: 0.0, 1: 2.5, 2: 7.5})


def test_operations_are_used_when_there_are_no_bytes():
    rows = [published("t", "1", "operations", 1.0, "produce"), published("t", "2", "operations", 3.0, "produce")]
    for column, total in [("fetch_requests", 100.0), ("storage_gib", 10.0)]:
        assert split([usage("t")], rows, column) == pytest.approx({1: total / 4, 2: total * 3 / 4})


def test_storage_follows_activity_when_nothing_was_produced():
    rows = [published("t", "1", "payload_bytes", 1.0, "consume"), published("t", "2", "payload_bytes", 1.0, "consume")]
    assert split([usage("t")], rows, "storage_gib") == pytest.approx({1: 5.0, 2: 5.0})


def test_topics_without_tenant_metrics_go_to_tenant_0():
    assert split([usage("t"), usage("__consumer_offsets")], [], "fetch_requests") == {UNKNOWN: 200.0}


def test_ids_that_are_not_numbers_go_to_tenant_0(caplog):
    with caplog.at_level(logging.WARNING):
        assert split([usage("t")], [published("t", "sim-a", "topic_owner", 1.0)], "storage_gib") == {UNKNOWN: 10.0}
    assert "sim-a" in caplog.text


def test_several_owners_split_as_a_shared_topic():
    rows = [
        published("t", "1", "topic_owner", 1.0),
        published("t", "2", "topic_owner", 1.0),
        published("t", "1", "payload_bytes", 5.0, "produce"),
    ]
    assert split([usage("t")], rows, "storage_gib") == {1: 10.0}


def test_nothing_is_lost_across_topics():
    topics = [usage("a", 3, 30, 1), usage("b", 5, 50, 2), usage("c", 7, 70, 4)]
    rows = [
        published("a", "1", "topic_owner", 1.0),
        published("b", "1", "payload_bytes", 1.0, "produce"),
        published("b", "2", "payload_bytes", 2.0, "consume"),
        published("gone", "3", "payload_bytes", 9.0, "produce"),
    ]
    for column in ["fetch_requests", "traffic_bytes", "storage_gib"]:
        result = split(topics, rows, column)
        assert sum(result.values()) == pytest.approx(sum(topic[column] for topic in topics))
        assert 3 not in result
