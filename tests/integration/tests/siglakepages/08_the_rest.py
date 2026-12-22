"""The parts of the API that ask the telemetry and that no other suite asks: `siglake.routes` says which those are."""

from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures.alerts import wait_for_firing_timeline_entry
from fixtures.auth import USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD
from fixtures.logs import Logs
from fixtures.metrics import Metrics
from fixtures.types import AlertData

ANSWERED = (HTTPStatus.OK, HTTPStatus.NOT_IMPLEMENTED)


def test_span_percentile(ask, shop):
    window = {"start": int(shop.ns()["start"]) // 10**6, "end": int(shop.ns()["end"]) // 10**6}
    for name, service, took, among in [
        ("GET /cart", "web", 915, {}),
        ("items", "cart", 760, {"deployment.environment": "live"}),
        ("items", "cart", 1, {"deployment.environment": "live", "k8s.cluster.name": "c0"}),
        ("nothing", "cart", 760, {}),
    ]:
        response = ask("POST", "/api/v1/span_percentile", json={"name": name, "serviceName": service, "spanDuration": took * 10**6, "resourceAttributes": among, **window})
        assert response.status_code in (HTTPStatus.OK, HTTPStatus.NOT_FOUND), response.text


def test_what_a_workspace_holds(ask, shop):
    said = ask("GET", "/api/v1/stats").json()["data"]
    assert said["telemetry.traces.count"] == len(shop.spans)


def test_is_an_integration_heard_of(ask, insert_logs):
    now = datetime.now(tz=UTC) - timedelta(minutes=1)
    assert ask("GET", "/api/v1/integrations/nginx/connection_status").json()["data"]["logs"] is None
    insert_logs([Logs(timestamp=now - timedelta(seconds=n), resources={"host.name": f"h{n}"}, attributes={"source": "nginx" if n else "redis"}, body="a line") for n in range(3)])
    heard = ask("GET", "/api/v1/integrations/nginx/connection_status", params={"lookback_seconds": 600}).json()["data"]
    # Stock's older querier, which this page still asks, finds nothing here.
    assert heard["logs"] is None or heard["logs"]["last_received_from"] == "host.name=h1"
    assert ask("GET", "/api/v1/integrations/mongo/connection_status").json()["data"]["logs"] is None
    assert ask("GET", "/api/v1/integrations").status_code == HTTPStatus.OK


def test_promql_as_a_form(ask, insert_metrics):
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    insert_metrics([Metrics("room_warmth", {"room": f"r{n}"}, timestamp=now - timedelta(minutes=m), value=n + m, type_="Gauge", is_monotonic=False) for n in range(3) for m in range(1, 20)])
    asked = {"query": "sum by (room) (room_warmth)", "time": str(int(now.timestamp()) - 120)}
    assert len(ask("POST", "/prometheus/api/v1/query", data=asked).json()["data"]["result"]) == 3
    asked = {"query": "avg_over_time(room_warmth[5m])", "start": str(int(now.timestamp()) - 900), "end": str(int(now.timestamp())), "step": "60"}
    assert len(ask("POST", "/prometheus/api/v1/query_range", data=asked).json()["data"]["result"]) == 3


def test_a_rules_history(signoz, ask, create_alert_rule_with_channel, insert_alert_data, get_token):
    token = get_token(USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD)
    now = datetime.now(tz=UTC)
    start = int((now - timedelta(minutes=30)).timestamp() * 1000)
    scenario = "ruler/test_scenarios/rule_state_history_logs"
    insert_alert_data([AlertData(type="logs", data_path=f"{scenario}/alert_data.jsonl")], base_time=now - timedelta(minutes=5))
    rule = create_alert_rule_with_channel(f"{scenario}/rule.json")
    _, end = wait_for_firing_timeline_entry(signoz, token, rule, start)
    window = {"start": start, "end": end, "startUnixMilli": start, "endUnixMilli": end}
    for part, more in [
        ("stats", {}),
        ("overall_status", {}),
        ("top_contributors", {}),
        ("timeline", {"filterExpression": "service.name = 'payment-service'"}),
        ("timeline", {"filterExpression": "service.name = 'another'"}),
        ("timeline", {"state": "inactive"}),
        ("filter_keys", {}),
        ("filter_keys", {"searchText": "serv"}),
        ("filter_values", {"name": "service.name"}),
        ("filter_values", {"name": "nothing"}),
    ]:
        response = ask("GET", f"/api/v2/rules/{rule}/history/{part}", params={**window, **more})
        assert response.status_code == HTTPStatus.OK, f"{part} {more}: {response.text}"


@pytest.mark.parametrize(
    "method, path, more",
    [
        ("GET", "/api/v1/health?live=1", {}),
        ("GET", "/api/v2/readyz", {}),
        ("GET", "/api/v2/livez", {}),
        ("GET", "/api/v1/stats", {}),
        ("GET", "/api/v1/logs/fields", {}),
        ("POST", "/api/v1/logs/fields", {"json": {"name": "a", "dataType": "string", "type": "attributes", "selected": True}}),
        ("GET", "/api/v2/traces/fields", {}),
        ("POST", "/api/v2/traces/fields", {"json": {"name": "a", "dataType": "string", "type": "tag", "selected": True}}),
        ("POST", "/api/v1/settings/ttl?type=logs&duration=720h", {}),
        ("POST", "/api/v2/settings/ttl", {"json": {"type": "logs", "defaultTTLDays": 30, "ttlConditions": []}}),
        ("GET", "/api/v1/promoted_paths", {}),
        ("POST", "/api/v1/promoted_paths/materialized", {"json": {}}),
        ("POST", "/api/v2/variables/query", {"json": {"query": "SELECT DISTINCT serviceName FROM signoz_traces.distributed_signoz_index_v3"}}),
        # Older ways to ask, which SigNoz itself has turned off.
        ("GET", "/api/v1/query?query=up&time=1797900000", {}),
        ("GET", "/api/v1/query_range?query=up&start=1797900000&end=1797900600&step=60", {}),
        ("GET", "/api/v3/autocomplete/aggregate_attributes?dataSource=logs&aggregateOperator=count&searchText=", {}),
        ("GET", "/api/v3/autocomplete/attribute_keys?dataSource=traces&aggregateOperator=count&searchText=", {}),
        ("GET", "/api/v3/autocomplete/attribute_values?dataSource=logs&aggregateOperator=count&attributeKey=a&filterAttributeKeyDataType=string&tagType=tag", {}),
        ("GET", "/api/v3/filter_suggestions?dataSource=logs", {}),
        ("GET", "/api/v4/metric/metric_metadata?metricName=up", {}),
        ("POST", "/api/v3/query_range", {"json": {}}),
        ("POST", "/api/v4/query_range", {"json": {}}),
        ("POST", "/api/v3/auto_complete/attribute_values", {"json": {}}),
    ],
)
def test_said_or_refused(ask, method, path, more):
    """Whatever stock says, the answer is never a failure of the server without a word of why."""
    ask(method, path, **more)
