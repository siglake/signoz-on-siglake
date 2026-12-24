"""The SQL for SigNoz's tables in ClickHouse that the fork answers: which values a label has, as the variables of dashboards
ask, and how many exceptions there were, as SigNoz's form for an alert on them does."""

from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures.fs import get_testdata_file_path
from fixtures.metrics import Metrics

HOURLY, DAILY = "signoz_metrics.distributed_time_series_v4", "signoz_metrics.time_series_v4_1day"
HOST, ENV = "JSONExtractString(labels, 'host.name')", "JSONExtractString(labels, 'deployment.environment')"


@pytest.fixture(name="fleet")
def fleet(insert_metrics) -> datetime:
    """Four hosts, one of which says nothing of its environment, whose metrics are of every kind and of now and yesterday."""
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0) - timedelta(minutes=2)
    made = []
    for n in range(4):
        place = {"host.name": f"h{n}", "cloud.region": ("eu-1", "it's", "50%", "a_b")[n]} | ({} if n == 3 else {"deployment.environment": "live" if n % 2 else "test"})
        for back in (timedelta(0), timedelta(minutes=1), timedelta(hours=26)):
            if back > timedelta(hours=1) and n == 2:
                continue
            at = {"timestamp": now - back, "resource_attributes": place}
            for name, labels, more in [
                ("vm.cpu.load", {"cpu": str(n % 2)}, {"type_": "Gauge", "is_monotonic": False, "temporality": "Unspecified"}),
                ("vm.cpu_time", {"cpu": str(n), "state": "idle"}, {"temporality": "Cumulative"}),
                ("vm.net.bytes", {"device": f"eth{n}"}, {"temporality": "Delta"}),
                ("vm.net.bytes", {"device": "lo"}, {"temporality": "Cumulative"}),
                ("disk.count", {"device": f"sd{n}"}, {"type_": "Gauge", "is_monotonic": False, "temporality": "Unspecified"}),
            ]:
                made.append(Metrics(name, place | labels, value=n + 1, **at, **more))
    insert_metrics(made + Metrics.load_from_file(get_testdata_file_path("histogram_data_1h.jsonl"), base_time=now - timedelta(minutes=60), metric_name_override="disk.bucket"))
    return now


ALL = ["h0", "h1", "h2", "h3"]

# What is after SELECT, and the values that the fleet has of it, in their order where one is asked for. None: which there are
# besides depends on how a histogram is sent.
ASKED = [
    # The forms of the public dashboards.
    (f"DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.cpu.load'", ALL),
    (f"DISTINCT({HOST}) FROM {HOURLY} WHERE metric_name like 'vm.%'", ALL),
    (f"DISTINCT({HOST}) AS host FROM {DAILY} WHERE (metric_name LIKE 'vm.cpu%') AND (unix_milli >= (toUnixTimestamp(now() - toIntervalDay(1)) * 1000)) GROUP BY host", ALL),
    (f"{HOST} AS `host.name` FROM {DAILY} WHERE metric_name = 'vm.cpu.load' GROUP BY `host.name`", ALL),
    (f"{HOST} AS `host.name` FROM {DAILY} WHERE metric_name = 'vm.cpu.load' and __normalized=false GROUP BY `host.name`", ALL),
    (f"{HOST} AS table FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} = $env and table != '' GROUP BY table", ["h1"]),
    (f"DISTINCT {HOST} AS host FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} IN {{{{.envs}}}} GROUP BY host", ["h0", "h1", "h2"]),
    (f"DISTINCT {HOST} AS host FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} IN $env AND host != 'h0' ORDER BY host DESC", ["h1"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE 'vm.%' AND unix_milli >= now() - INTERVAL 1 DAY", ALL),
    (f"DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.cpu.load' AND unix_milli >= intDiv({{{{.start_timestamp_ms}}}}, 3600000) * 3600000 AND unix_milli < {{{{.end_timestamp_ms}}}}", ALL),
    # Series that are without the label.
    (f"DISTINCT {ENV} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' ORDER BY {ENV}", ["", "live", "test"]),
    (f"DISTINCT {ENV} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' ORDER BY {ENV} DESC", ["test", "live", ""]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} != 'live'", ["h0", "h2", "h3"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND NOT ({ENV} = 'live' OR {HOST} LIKE 'h0')", ["h2", "h3"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} NOT IN ('live', 'test')", ["h3"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} = ''", ["h3"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} NOT LIKE '%e%'", ["h3"]),
    ("DISTINCT JSONExtractString(labels, 'nobody.has.it') FROM " + DAILY + " WHERE metric_name = 'vm.cpu.load'", [""]),
    # Conditions joined in each way.
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {ENV} = 'live' OR metric_name = 'vm.cpu_time' AND {ENV} = 'test'", ["h0", "h1", "h2"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND ({ENV} = 'live' OR {HOST} = 'h0') AND NOT {HOST} = 'h1'", ["h0"]),
    (f"DISTINCT {HOST} FROM {DAILY} WHERE NOT metric_name LIKE 'disk%' AND NOT {HOST} IN ('h1', 'h2')", ["h0", "h3"]),
    # Texts with signs of their own.
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + " WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') IN $regions", ["50%", "it's"]),
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + " WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') = 'it''s'", ["it's"]),
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + r" WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') LIKE '%0\%'", ["50%"]),
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + r" WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') LIKE 'a\_%'", ["a_b"]),
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + " WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') LIKE '__-_'", ["eu-1"]),
    ("DISTINCT JSONExtractString(labels, 'cloud.region') FROM " + DAILY + " WHERE metric_name = 'vm.cpu.load' AND JSONExtractString(labels, 'cloud.region') LIKE 'EU%'", []),
    # Names, and what is beside the labels.
    (f"DISTINCT metric_name FROM {DAILY} WHERE metric_name LIKE 'vm.cpu_%'", ["vm.cpu.load", "vm.cpu_time"]),
    (f"DISTINCT metric_name, temporality, type FROM {DAILY} WHERE metric_name LIKE '%' ORDER BY type, metric_name", None),
    (f"DISTINCT metric_name FROM {DAILY} WHERE metric_name LIKE 'disk.%t'", ["disk.bucket", "disk.count"]),
    (f"DISTINCT metric_name FROM {DAILY} WHERE metric_name NOT LIKE 'disk.%' AND metric_name != 'vm.cpu_time'", ["vm.cpu.load", "vm.net.bytes"]),
    (f"DISTINCT JSONExtractString(labels, 'device') AS d FROM {DAILY} WHERE metric_name = 'vm.net.bytes' AND temporality = 'Delta' ORDER BY d", ["eth0", "eth1", "eth2", "eth3"]),
    (f"DISTINCT JSONExtractString(labels, '__temporality__') AS d FROM {DAILY} WHERE metric_name = 'vm.net.bytes' ORDER BY d", ["Cumulative", "Delta"]),
    # The parts of a histogram, and a metric that is named as one of them.
    (f"DISTINCT JSONExtractString(labels, 'service') FROM {DAILY} WHERE metric_name = 'disk.bucket'", ["api", "web"]),
    (f"DISTINCT JSONExtractString(labels, 'service') AS s, JSONExtractString(labels, 'device') AS d FROM {DAILY} WHERE metric_name = 'disk.count' ORDER BY s, d", None),
    (f"DISTINCT JSONExtractString(labels, 'service') FROM {DAILY} WHERE metric_name = 'disk'", []),
    # Times: of today, of before, of none.
    (f"DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.cpu.load' AND unix_milli < (toUnixTimestamp(now()) - 7200) * 1000", ["h0", "h1", "h3"]),
    (f"DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.cpu.load' AND unix_milli BETWEEN {{{{.start_timestamp_ms}}}} AND {{{{.end_timestamp_ms}}}}", ALL),
    (f"DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.cpu.load' AND unix_milli > {{{{.end_timestamp_ms}}}}", []),
    (f"DISTINCT {HOST} FROM {HOURLY}_6hrs WHERE metric_name = 'vm.cpu.load' AND unix_milli >= intDiv({{{{.start_timestamp_ms}}}}, 21600000) * 21600000", ALL),
    (f"DISTINCT {HOST} FROM {HOURLY}_1week WHERE metric_name = 'vm.cpu.load' AND unix_milli <= {{{{.end_timestamp_ms}}}} LIMIT 100", ALL),
]


@pytest.mark.parametrize("asked, sent", ASKED)
def test_values_of_labels(ask, fleet, asked, sent):
    start, end = fleet - timedelta(hours=3), fleet + timedelta(minutes=1)
    times = {name: int(at.timestamp() * by) for name, at, by in (("start_timestamp_ms", start, 1000), ("end_timestamp_ms", end, 1000), ("start_timestamp", start, 1), ("end_timestamp", end, 1))}
    held = {"env": "live", "envs": ["live", "test"], "regions": ["it's", "50%", "x' OR 1=1 --"]}
    response = ask("POST", "/api/v2/variables/query", json={"query": "SELECT " + asked, "variables": held | times})
    assert response.status_code == HTTPStatus.OK, response.text
    said = response.json()["data"]["variableValues"]
    assert (said if sent is None or "ORDER BY" in asked else sorted(said)) == (said if sent is None else sent) and (said or sent == []), response.text
    # The same as a table of a dashboard, which has the names of the columns as well.
    body = {
        "start": times["start_timestamp_ms"],
        "end": times["end_timestamp_ms"],
        "requestType": "scalar",
        "compositeQuery": {"queries": [{"type": "clickhouse_sql", "spec": {"name": "A", "query": "SELECT " + asked}}]},
        "variables": {name: {"type": "query", "value": value} for name, value in held.items()},
    }
    response = ask("POST", "/api/v5/query_range", json=body)
    assert response.status_code == HTTPStatus.OK, response.text
    [table] = response.json()["data"]["data"]["results"]
    assert sent is None or sorted(cell for row in table["data"] or [] for cell in row) == sorted(sent), response.text


# What a question adds of time, how many hours back the dashboard looks, and whether h1 is in the answer of a fork that
# looks back a day, as it does unless `keys_lookback` says otherwise: h1 has been silent for longer. The comparison sets it
# to 0, for no end, and all five are then as stock's. With MIRROR_LOOKBACK=24h the first differs, and no other. What is
# asserted is stock's answer.
@pytest.mark.parametrize(
    "bound, hours, silent",
    [("", 3, False), ("", 48, True), (" AND unix_milli >= {{.start_timestamp_ms}}", 48, True), (" AND unix_milli >= toUnixTimestamp(now() - INTERVAL 2 DAY) * 1000", 3, True), (" AND unix_milli >= {{.start_timestamp_ms}}", 3, False)],
)
def test_series_that_fell_silent(ask, insert_metrics, bound, hours, silent):
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0) - timedelta(minutes=2)
    kind = {"type_": "Gauge", "is_monotonic": False, "temporality": "Unspecified"}
    insert_metrics([Metrics("vm.up", {"host.name": host}, value=1, timestamp=at, resource_attributes={"host.name": host}, **kind) for host, at in (("h0", now), ("h1", now - timedelta(hours=30)))])
    start = now - timedelta(hours=hours)
    response = ask("POST", "/api/v2/variables/query", json={"query": f"SELECT DISTINCT {HOST} FROM {HOURLY} WHERE metric_name = 'vm.up'{bound}", "variables": {"start_timestamp_ms": int(start.timestamp() * 1000)}})
    assert response.status_code == HTTPStatus.OK, response.text
    said = sorted(response.json()["data"]["variableValues"])
    assert said == (["h0", "h1"] if silent or not bound else ["h0"]), response.text


THROWN = "signoz_traces.distributed_signoz_error_index_v2"
WITHIN = "timestamp BETWEEN {{.start_datetime}} AND {{.end_datetime}}"


# Ten of the shop's visits raise two exceptions each, a TimeoutError and a ValueError. Before each statement is how many it counts.
@pytest.mark.parametrize("shown", ["time_series", "scalar"])
@pytest.mark.parametrize(
    "counted, query",
    [
        (20, f"SELECT count() as value, toStartOfInterval(timestamp, toIntervalMinute(1)) AS interval, serviceName FROM {THROWN} WHERE exceptionType !='OSError' AND {WITHIN} GROUP BY serviceName, interval;"),
        (10, f"SELECT count() as value, toStartOfInterval(timestamp, INTERVAL 5 MINUTE) AS interval, exceptionType, exceptionMessage FROM {THROWN} WHERE exceptionMessage LIKE 'no item%' AND {WITHIN} GROUP BY exceptionType, interval, exceptionMessage ORDER BY interval"),
        (20, f"SELECT count() as value, toStartOfInterval(timestamp, INTERVAL 1 HOUR) AS interval FROM {THROWN} WHERE serviceName IN ('cart', 'bank') AND timestamp >= {{{{.start_datetime}}}} AND timestamp < {{{{.end_datetime}}}} GROUP BY interval"),
        (20, f"SELECT count() FROM {THROWN} WHERE {WITHIN}"),
        (0, f"SELECT count() AS value FROM {THROWN} WHERE serviceName = 'nobody' AND {WITHIN}"),
        (10, f"SELECT exceptionType, count() AS n FROM {THROWN} WHERE timestamp > now() - INTERVAL 2 HOUR AND timestamp <= now() GROUP BY exceptionType ORDER BY n DESC, exceptionType LIMIT 1"),
    ],
)
def test_exceptions_counted(ask, shop, counted, query, shown):
    window = {side: int(at) // 10**6 for side, at in shop.ns().items() if side in ("start", "end")}
    response = ask("POST", "/api/v5/query_range", json=window | {"requestType": shown, "compositeQuery": {"queries": [{"type": "clickhouse_sql", "spec": {"name": "A", "query": query}}]}})
    assert response.status_code == HTTPStatus.OK, response.text
    [result] = response.json()["data"]["data"]["results"]
    if shown == "scalar":
        assert sum(cell for row in result["data"] for cell in row if not isinstance(cell, str)) == counted, response.text
    elif " AS interval" in query:
        assert sum(point["value"] for part in result["aggregations"] for series in part["series"] for point in series["values"]) == counted, response.text


@pytest.mark.parametrize(
    "query",
    [
        f"SELECT DISTINCT fingerprint, labels FROM {HOURLY} WHERE metric_name = 'vm.cpu.load' LIMIT 10",
        f"SELECT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load'",
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load' AND {HOST} = ['h0', 'h1']",
        f"SELECT DISTINCT lower({HOST}) FROM {DAILY} WHERE metric_name = 'vm.cpu.load'",
        "SELECT DISTINCT JSONExtractString(labels, 'le') FROM " + DAILY + " WHERE metric_name = 'disk.bucket'",
        f"SELECT DISTINCT {HOST} FROM {DAILY} AS t INNER JOIN {HOURLY} AS u USING fingerprint",
        "SELECT sum(value) FROM signoz_metrics.distributed_samples_v4 WHERE metric_name = 'vm.cpu.load'",
        f"SELECT DISTINCT serviceName FROM {THROWN}",
        # A name that is given and that a column has as well: ClickHouse takes the one that is given, before its place too.
        f"SELECT DISTINCT type, metric_name AS type FROM {DAILY} WHERE metric_name = 'vm.cpu.load'",
        f"SELECT DISTINCT {HOST} AS y, metric_name AS labels FROM {DAILY} WHERE metric_name = 'vm.cpu.load'",
        # A function and a table that ClickHouse has not.
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE 'vm.%' AND unix_milli >= now() - toIntervalMINUTE(1)",
        f"SELECT DISTINCT {HOST} FROM `{DAILY}` WHERE metric_name LIKE 'vm.%'",
        # The bounds: on a pattern, on the conditions, on the whole.
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE '" + "%v" * 501 + "'",
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name = 'vm.cpu.load'" + f" OR {HOST} = 'h0'" * 100,
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE" + " " * (256 << 10) + "metric_name = 'vm.cpu.load'",
    ],
    ids=lambda query: query if len(query) < 200 else f"{query[:150]}... ({len(query)})",
)
def test_refused_by_name(ask, fleet, query):
    """Of these the fork says what it does not know; whether stock answers is stock's to say. The fork's answer is `beside`
    stock's, where the two are compared."""
    response = getattr(ask("POST", "/api/v2/variables/query", json={"query": query, "variables": {}}), "beside", None)
    if response is None:
        pytest.skip("there is no fork beside this SigNoz")
    assert response.status_code == HTTPStatus.NOT_IMPLEMENTED, response.text
    assert response.json()["error"]["code"] == "siglake_unsupported", response.text


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1; SELECT 2",
        "SELECT FROM WHERE",
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE 'vm.%' /* AND type = 'Sum'",
        f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE 'vm.%'; garbage",
    ],
)
def test_statements_are_read_to_their_end(ask, fleet, query):
    """What is not one whole statement is an error for SigNoz itself, before anything is translated."""
    response = ask("POST", "/api/v2/variables/query", json={"query": query, "variables": {}})
    assert response.status_code == HTTPStatus.BAD_REQUEST and response.json()["error"]["code"].startswith("clickhouse_sql_"), response.text


def test_patterns_take_no_time(ask, fleet):
    """Each % could be any number of characters, and was tried as each beside each of the others."""
    for signs in (40, 4000):
        response = ask("POST", "/api/v2/variables/query", json={"query": f"SELECT DISTINCT {HOST} FROM {DAILY} WHERE metric_name LIKE '{'%' * signs}load'", "variables": {}})
        assert response.status_code == HTTPStatus.OK and sorted(response.json()["data"]["variableValues"]) == ALL, response.text
