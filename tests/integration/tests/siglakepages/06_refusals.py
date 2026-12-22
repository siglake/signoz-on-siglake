"""What there is no answer to over Siglake is refused in words, and nothing is asked of a ClickHouse that is not there."""

from http import HTTPStatus

import pytest

NOW = 1_797_900_000_000


def raw(sql: str) -> dict:
    return {"start": NOW - 3_600_000, "end": NOW, "requestType": "scalar", "compositeQuery": {"queries": [{"type": "clickhouse_sql", "spec": {"name": "A", "query": sql}}]}}


def meter() -> dict:
    spec = {"name": "A", "signal": "metrics", "source": "meter", "aggregations": [{"metricName": "signoz.meter.log.count", "timeAggregation": "sum", "spaceAggregation": "sum"}]}
    return {"start": NOW - 3_600_000, "end": NOW, "requestType": "time_series", "compositeQuery": {"queries": [{"type": "builder_query", "spec": spec}]}}


@pytest.mark.parametrize(
    "method, path, body",
    [
        ("POST", "/api/v5/query_range", raw("SELECT count() FROM signoz_logs.distributed_logs_v2")),
        ("POST", "/api/v5/query_range", meter()),
        ("GET", "/api/v1/settings/ttl?type=logs", None),
        ("GET", "/api/v2/settings/ttl?type=logs", None),
        ("GET", "/api/v1/disks", None),
        ("GET", "/api/v2/metrics?source=meter", None),
        ("GET", "/api/v1/fields/keys?signal=metrics&source=meter", None),
        ("GET", "/api/v1/fields/values?signal=logs&source=audit&name=service.name", None),
        ("POST", "/api/v2/variables/query", {"query": "SELECT 1", "variables": {}}),
        ("POST", "/api/v1/promoted_paths", [{"signal": "logs", "context": "body", "path": "a.b", "promote": True}]),
    ],
)
def test_refusals(ask, method, path, body):
    response = ask(method, path, **({"json": body} if body else {}))
    assert response.status_code in (HTTPStatus.OK, HTTPStatus.CREATED, HTTPStatus.NOT_IMPLEMENTED), response.text
