"""Behaviour of the tenant metrics helpers: the sources configuration, the PromQL sent for each
service, how a Prometheus response becomes rows and the ``spf.tenant_metrics`` rows written."""

from datetime import datetime, timedelta, timezone

import pytest

from cost_obs.tenant_metrics import (
    CLICKHOUSE_COLUMNS,
    SERVICE_METRICS,
    build_clickhouse_rows,
    build_queries,
    hour_end,
    parse_query_result,
    validate_sources,
)

SOURCE = {"prometheus_conn_id": "prometheus-den", "dc": "den", "service": "elasticsearch"}
TS = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
COLLECTED_AT = datetime(2026, 12, 21, 13, 10, 5, tzinfo=timezone.utc)


def vector(*series):
    """A successful instant-query response with ``(labels, value)`` series."""
    return {
        "status": "success",
        "data": {"resultType": "vector", "result": [{"metric": m, "value": [1798459200, v]} for m, v in series]},
    }


class TestValidateSources:
    def test_returns_sources_without_extra_keys(self):
        assert validate_sources([{**SOURCE, "comment": "qa"}]) == [SOURCE]

    @pytest.mark.parametrize("value", [None, {}, [], "x"])
    def test_rejects_anything_but_a_non_empty_list(self, value):
        with pytest.raises(ValueError, match="non-empty JSON list"):
            validate_sources(value)

    def test_rejects_entry_missing_a_field(self):
        with pytest.raises(ValueError, match=r"entry 0 is missing \['dc'\]"):
            validate_sources([{"prometheus_conn_id": "p", "service": "elasticsearch"}])

    def test_rejects_unknown_service(self):
        with pytest.raises(ValueError, match="unknown service 'nope'"):
            validate_sources([{**SOURCE, "service": "nope"}])


class TestBuildQueries:
    @pytest.mark.parametrize("service", SERVICE_METRICS)
    def test_one_query_per_metric(self, service):
        config = SERVICE_METRICS[service]
        assert [q["metric"] for q in build_queries(service)] == config["counters"] + config["gauges"]

    def test_counter_is_hourly_increase_by_tenant_resource_and_operation(self):
        query = next(q for q in build_queries("elasticsearch") if q["metric"] == "operations")
        assert query["promql"] == (
            "sum by (deployment_id, tenant_id, index, operation) "
            '(increase(medallia_tenant_elasticsearch_operations_total{service="elasticsearch"}[1h]))'
        )

    def test_gauge_is_hourly_average_by_tenant_and_resource(self):
        query = next(q for q in build_queries("elasticsearch") if q["metric"] == "documents")
        assert query["promql"] == (
            "max by (deployment_id, tenant_id, index) "
            '(avg_over_time(medallia_tenant_elasticsearch_documents{service="elasticsearch"}[1h]))'
        )


    def test_kafka_metrics_are_grouped_by_topic(self):
        assert [q["promql"] for q in build_queries("kafka")] == [
            "sum by (deployment_id, tenant_id, topic, operation) "
            '(increase(medallia_tenant_kafka_operations_total{service="kafka"}[1h]))',
            "sum by (deployment_id, tenant_id, topic, operation) "
            '(increase(medallia_tenant_kafka_payload_bytes_total{service="kafka"}[1h]))',
            "max by (deployment_id, tenant_id, topic) "
            '(avg_over_time(medallia_tenant_kafka_topic_owner{service="kafka"}[1h]))',
        ]


class TestParseQueryResult:
    def test_series_become_rows_with_the_resource_label(self):
        labels = {"deployment_id": "es-qa", "tenant_id": "101", "index": "idx-a", "operation": "search"}
        assert parse_query_result(vector((labels, "3.5")), "elasticsearch", "operations") == [
            {
                "deployment_id": "es-qa",
                "tenant_id": "101",
                "resource": "idx-a",
                "operation": "search",
                "metric": "operations",
                "value": 3.5,
            }
        ]

    def test_missing_labels_become_empty_strings(self):
        (row,) = parse_query_result(vector(({}, "7")), "elasticsearch", "documents")
        assert (row["deployment_id"], row["tenant_id"], row["resource"], row["operation"]) == ("", "", "", "")

    @pytest.mark.parametrize("value", ["NaN", "+Inf", "-Inf"])
    def test_skips_non_finite_values(self, value, caplog):
        assert parse_query_result(vector(({"tenant_id": "1"}, value)), "elasticsearch", "documents") == []
        assert "Skipping documents" in caplog.text

    def test_empty_result_gives_no_rows(self):
        assert parse_query_result(vector(), "elasticsearch", "operations") == []

    def test_failed_query_raises(self):
        response = {"status": "error", "errorType": "bad_data", "error": "parse error"}
        with pytest.raises(ValueError, match="bad_data: parse error"):
            parse_query_result(response, "elasticsearch", "operations")

    def test_non_vector_result_raises(self):
        response = {"status": "success", "data": {"resultType": "matrix", "result": []}}
        with pytest.raises(ValueError, match="'matrix'"):
            parse_query_result(response, "elasticsearch", "operations")


def test_clickhouse_rows_follow_the_column_order():
    series = parse_query_result(
        vector(({"deployment_id": "es-qa", "tenant_id": "101", "index": "idx-a", "operation": "bulk"}, "2")),
        "elasticsearch",
        "operations",
    )
    (row,) = build_clickhouse_rows(series, TS, "den", "elasticsearch", COLLECTED_AT)
    assert dict(zip(CLICKHOUSE_COLUMNS, row)) == {
        "ts": TS,
        "dc": "den",
        "service": "elasticsearch",
        "deployment_id": "es-qa",
        "tenant_id": "101",
        "resource": "idx-a",
        "operation": "bulk",
        "metric": "operations",
        "value": 2.0,
        "collected_at": COLLECTED_AT,
    }


@pytest.mark.parametrize(
    "data_interval_end, expected",
    [
        (datetime(2026, 12, 21, 13, 10, tzinfo=timezone.utc), datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc)),
        (datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc), datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc)),
        # a non-UTC timestamp is converted before truncating
        (
            datetime(2026, 12, 21, 10, 10, tzinfo=timezone(timedelta(hours=-3))),
            datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc),
        ),
    ],
)
def test_hour_end_is_the_last_full_hour(data_interval_end, expected):
    assert hour_end(data_interval_end) == expected
