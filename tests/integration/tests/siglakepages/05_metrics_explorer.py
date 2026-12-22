from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures.metrics import Metrics

BOUNDS = ("0.1", "0.5", "1", "5", "+Inf")


@pytest.fixture(name="measured")
def measured(insert_metrics) -> dict[str, int]:
    """Forty minutes of five metrics from three hosts."""
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    points = []
    for minute in range(40):
        at = now - timedelta(minutes=40 - minute)
        for n in range(3):
            of = {"timestamp": at, "resource_attributes": {"service.name": "web" if n else "cart", "host.name": f"h{n}"}}
            points.append(Metrics("room.temperature", {"room": f"r{n}", "floor": str(n % 2)}, value=20 + n + minute / 10, type_="Gauge", unit="Cel", description="how warm it is", is_monotonic=False, **of))
            points.append(Metrics("requests_total", {"code": "200" if n else "500"}, value=100 * minute + n, temporality="Cumulative", unit="1", description="requests answered", **of))
            points.append(Metrics("orders", {"kind": f"k{n}"}, value=n + 1, temporality="Delta", **of))
            points.append(Metrics("queue.length", {}, value=(minute * 7 + n) % 11, temporality="Cumulative", is_monotonic=False, **of))
            for i, le in enumerate(BOUNDS):
                points.append(Metrics("signoz.wait.bucket" if n == 2 else "wait.bucket", {"le": le, "route": f"/{n}"}, value=(minute + 1) * (i + 1), temporality="Cumulative", type_="Histogram", unit="s", **of))
    insert_metrics(points)
    return {"start": int((now - timedelta(minutes=30)).timestamp() * 1000), "end": int(now.timestamp() * 1000)}


FILTERS = [None, "service.name = 'web'", "host.name IN ['h0', 'h1'] AND floor EXISTS", "temperature", "metric_name CONTAINS 'req'", "NOT room = 'r1'", "code != '200'", "nothing = 'x'"]


def filtered(text: str | None) -> dict:
    return {} if text is None else {"filter": {"expression": text}}


def test_list(ask, measured):
    for asked in ({}, measured, measured | {"searchText": "WAIT"}, measured | {"limit": 2}, {"searchText": "s_t"}):
        response = ask("GET", "/api/v2/metrics", params=asked)
        assert response.status_code == HTTPStatus.OK and response.json()["data"]["metrics"], response.text
    assert ask("GET", "/api/v2/metrics/onboarding").json()["data"]["hasMetrics"]


@pytest.mark.parametrize("filter_", FILTERS)
def test_stats_and_treemap(ask, measured, filter_):
    orders = [None, {"key": {"name": "timeseries"}, "direction": "desc"}, {"key": {"name": "samples"}, "direction": "asc"}]
    for order in orders:
        response = ask("POST", "/api/v2/metrics/stats", json=measured | {"limit": 10, "offset": 0} | filtered(filter_) | ({"orderBy": order} if order else {}))
        assert response.status_code == HTTPStatus.OK, response.text
    for mode in ("samples", "timeseries"):
        response = ask("POST", "/api/v2/metrics/treemap", json=measured | {"limit": 10, "mode": mode} | filtered(filter_))
        assert response.status_code == HTTPStatus.OK, response.text


@pytest.mark.parametrize("name", ["room.temperature", "requests_total", "orders", "queue.length", "wait.bucket", "nobody"])
def test_one_metric(ask, measured, name):
    for what in ("metadata", "highlights", "alerts"):
        response = ask("GET", f"/api/v2/metrics/{what}", params={"metricName": name})
        assert response.status_code in (HTTPStatus.OK, HTTPStatus.NOT_FOUND), response.text
    for between in ({}, measured):
        ask("GET", "/api/v2/metrics/attributes", params={"metricName": name} | between)
    for filter_ in (None, "host.name = 'h1'", "le = '1' OR host.name = 'h0'"):
        ask("POST", "/api/v2/metrics/inspect", json={"metricName": name} | measured | filtered(filter_))


def test_what_is_said_of_a_metric(ask, measured):  # pylint: disable=unused-argument
    said = {"metricName": "orders", "type": "sum", "description": "what was ordered", "unit": "{order}", "temporality": "delta", "isMonotonic": True}
    refused = [said | {"type": "histogram"}, said | {"type": "summary"}, said | {"temporality": ""}, said | {"type": "nothing"}]
    for asked in refused:
        assert ask("POST", "/api/v2/metrics/metadata", json=asked).status_code == HTTPStatus.BAD_REQUEST
    for asked in (said, said | {"description": "ordered since", "temporality": "cumulative", "isMonotonic": False}):
        response = ask("POST", "/api/v2/metrics/metadata", json=asked)
        assert response.status_code == HTTPStatus.OK, response.text
        assert ask("GET", "/api/v2/metrics/metadata", params={"metricName": "orders"}).json()["data"]["description"] == asked["description"]
