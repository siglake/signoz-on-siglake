"""One rule of each kind that asks the telemetry fires when it should and clears again, on both servers."""

import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures.logs import Logs
from fixtures.metrics import Metrics
from fixtures.traces import TraceIdGenerator, Traces, TracesKind, TracesStatusCode

SERVICE = [{"name": "service.name", "fieldContext": "resource", "fieldDataType": "string"}]


def builder(signal: str, given: str, kind: str = "builder_query", name: str = "A", by: list | None = None, **aggregation: str) -> dict:
    return {"type": kind, "spec": {"name": name, "signal": signal, "filter": {"expression": given}, "groupBy": SERVICE if by is None else by, "aggregations": [aggregation]}}


# The kind, SigNoz's name for it, the target that must be passed, and the questions, of which the last is looked at.
RULES = {
    "logs": ("LOGS_BASED_ALERT", 3, [builder("logs", "body CONTAINS 'card refused'", expression="count()")]),
    "traces": ("TRACES_BASED_ALERT", 300_000_000, [builder("traces", "kind_string = 'Server'", expression="p95(duration_nano)")]),
    "ai_traces": ("AI_TRACES_BASED_ALERT", 100, [builder("traces", "trace.input_tokens > 100", kind="builder_ai_query", expression="max(trace.total_tokens)")]),
    "metrics": ("METRIC_BASED_ALERT", 40, [builder("metrics", "", metricName="queue.depth", timeAggregation="max", spaceAggregation="max")]),
    "formula": (
        "LOGS_BASED_ALERT",
        0.5,
        [builder("logs", "severity_text = 'ERROR'", expression="count()"), builder("logs", "", name="B", expression="count()"), {"type": "builder_formula", "spec": {"name": "F1", "expression": "A / B"}}],
    ),
    "promql": ("METRIC_BASED_ALERT", 40, [{"type": "promql", "spec": {"name": "A", "query": 'max by ("service.name") (max_over_time({"queue.depth"}[1m]))'}}]),
}


def rule(kind: str, channel: str, absent: bool = False) -> dict:
    alert, target, queries = RULES[kind]
    for query in queries[:-1]:
        query["spec"]["disabled"] = True
    return {
        "alert": f"{kind}{' absent' if absent else ''} {channel[:8]}", "alertType": alert, "ruleType": "promql_rule" if kind == "promql" else "threshold_rule", "schemaVersion": "v2alpha1",
        "condition": {
            "thresholds": {"kind": "basic", "spec": [{"name": "critical", "target": 10**12 if absent else target, "matchType": "at_least_once", "op": "above", "channels": [channel]}]},
            "compositeQuery": {"queryType": "promql" if kind == "promql" else "builder", "panelType": "graph", "queries": queries},
            "selectedQueryName": queries[-1]["spec"]["name"], **({"alertOnAbsent": True, "absentFor": 1} if absent else {}),
        },
        "evaluation": {"kind": "rolling", "spec": {"evalWindow": "2m0s", "frequency": "15s"}}, "labels": {}, "annotations": {"description": "at {{$value}}", "summary": "over {{$threshold}}"},
        "notificationSettings": {"groupBy": [], "usePolicy": False, "renotify": {"enabled": False, "interval": "30m", "alertStates": []}},
    }  # fmt: skip


@pytest.fixture(name="channel")
def channel(notification_channel, create_webhook_notification_channel) -> str:
    name = str(uuid.uuid4())
    create_webhook_notification_channel(channel_name=name, webhook_url=notification_channel.container_configs["8080"].get(f"/alert/{name}"), send_resolved=True)
    return name


def test_each_kind_fires_and_clears(ask: Callable, channel: str, insert_logs, insert_traces, insert_metrics, create_alert_rule) -> None:
    # A rule's window is the two minutes up to the last full one (the suites' servers look without a delay): the records
    # are in it for one minute or two, and then no more. All are of one step of five seconds: of several steps over the
    # target an alert has the value of the first, and stock's come in the order of a hash table.
    at = datetime.now(tz=UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)
    since = int((at - timedelta(minutes=10)).timestamp() * 1000)
    shop = {"service.name": "till"}
    second = lambda n: at + timedelta(seconds=5, milliseconds=200 * n)
    insert_logs([Logs(timestamp=second(n), resources=shop, severity_text="ERROR" if n % 4 else "INFO", body=f"card refused {n}" if n % 2 else "paid") for n in range(20)])
    span = lambda n, **more: Traces(timestamp=second(n), duration=timedelta(milliseconds=100 * n), trace_id=TraceIdGenerator.trace_id(), span_id=TraceIdGenerator.span_id(), parent_span_id="", status_code=TracesStatusCode.STATUS_CODE_OK, resources=shop, **more)
    talks = {"gen_ai.request.model": "m", "gen_ai.operation.name": "chat", "gen_ai.usage.input_tokens": 700, "gen_ai.usage.output_tokens": 90}
    insert_traces([span(n, name="POST /pay", kind=TracesKind.SPAN_KIND_SERVER) for n in range(12)] + [span(n, name="chat m", kind=TracesKind.SPAN_KIND_CLIENT, attributes=talks) for n in range(3)])
    insert_metrics([Metrics("queue.depth", {"service.name": "till", "lane": f"l{n % 2}"}, resource_attributes=shop, timestamp=second(n), value=30 + n, type_="Gauge", is_monotonic=False, temporality="Unspecified") for n in range(20)])

    rules = {kind: create_alert_rule(rule(kind, channel)) for kind in RULES} | {"absent": create_alert_rule(rule("logs", channel, absent=True))}

    lines: dict[str, list[dict]] = {}

    def history(of: str) -> list[str]:
        response = ask("GET", f"/api/v2/rules/{rules[of]}/history/timeline", params={"start": since, "end": int(time.time() * 1000) + 60_000, "limit": 50, "order": "asc"})
        assert response.status_code == HTTPStatus.OK, response.text
        lines[of] = response.json()["data"]["items"] or []
        return [item["state"] for item in lines[of]]

    told: dict[str, list] = {}
    deadline = time.monotonic() + 420
    while time.monotonic() < deadline:
        time.sleep(20)
        told = {kind: history(kind) for kind in rules}
        if all("firing" in states and states[-1] == "inactive" for kind, states in told.items() if kind != "absent") and "nodata" in told["absent"]:
            break
    assert all("firing" in states and states[-1] == "inactive" for kind, states in told.items() if kind != "absent"), told
    assert "nodata" in told["absent"], told
    for kind, of in rules.items():
        for part in ("stats", "overall_status", "top_contributors"):
            response = ask("GET", f"/api/v2/rules/{of}/history/{part}", params={"start": since, "end": int(time.time() * 1000)})
            assert response.status_code == HTTPStatus.OK, f"{kind} {part}: {response.text}"
            if part == "stats" and kind != "absent":
                # A server looks at a rule every 15 seconds at times of its own, so two servers may tell of times that are one
                # look apart: what holds for each is that its average goes with its own timeline.
                changes = [(item["overallState"], item["unixMilli"]) for item in lines[kind] if item["overallStateChanged"]]
                took = [min(rest for state, rest in changes if state == "inactive" and rest > at) - at for state, at in changes if state == "firing"]
                stats = response.json()["data"]
                assert took and stats["totalCurrentTriggers"] == len(took), f"{kind}: {changes} {stats}"
                assert abs(stats["currentAvgResolutionTime"] - sum(took) / len(took) / 1000) < 0.001, f"{kind}: {changes} {stats}"


def test_a_rule_in_clickhouse_sql(ask: Callable, channel: str) -> None:
    asked = rule("logs", channel)
    asked["condition"]["compositeQuery"] |= {"queryType": "clickhouse_sql", "queries": [{"type": "clickhouse_sql", "spec": {"name": "A", "query": "SELECT count() AS value, now() AS ts FROM signoz_logs.distributed_logs_v2"}}]}
    for path in ("/api/v2/rules", "/api/v2/rules/test"):
        response = ask("POST", path, json=asked)
        assert response.status_code in (HTTPStatus.OK, HTTPStatus.CREATED, HTTPStatus.NOT_IMPLEMENTED), response.text
