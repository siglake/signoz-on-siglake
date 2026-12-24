import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import Any

import requests

from fixtures.logs import Logs
from fixtures.metrics import Metrics
from fixtures.traces import TraceIdGenerator, Traces, TracesKind, TracesStatusCode

KEPT_FOR = 1  # seconds, as conftest.py has it


def milli(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


class Asks:
    """The questions of SigNoz's pages about a time."""

    def __init__(self, ask: Callable[..., requests.Response], start: datetime, end: datetime) -> None:
        self.ask, self.start, self.end = ask, milli(start), milli(end)

    def data(self, method: str, path: str, **more: Any) -> Any:
        response = self.ask(method, path, **more)
        assert response.status_code == HTTPStatus.OK, f"{path} {more}: {response.text}"
        return response.json()["data"]

    def rows(self, signal: str, expression: str = "", kind: str = "raw", of: str = "builder_query", **more: Any) -> list:
        spec = {"name": "A", "signal": signal, "filter": {"expression": expression}, "limit": 100, "disabled": False, **more}
        # As the pages ask, without `noCache`: an answer that is kept must not be one that lacks what is found a moment later.
        asked = {"schemaVersion": "v1", "start": self.start, "end": self.end, "requestType": kind, "compositeQuery": {"queries": [{"type": of, "spec": spec}]}}
        [result] = self.data("POST", "/api/v5/query_range", json=asked)["data"]["results"]
        if kind in ("raw", "trace"):
            return result.get("rows") or []
        return result.get("data") or [] if kind == "scalar" else [series for part in result.get("aggregations") or [] for series in part.get("series") or []]

    def counted(self, signal: str, by: str) -> dict:
        found = self.rows(signal, kind="scalar", aggregations=[{"expression": "count()"}], groupBy=[{"name": by}])
        return {row[0]: row[1] for row in found}

    def names(self, signal: str, text: str) -> set[str]:
        return set(self.data("GET", "/api/v1/fields/keys", params={"signal": signal, "searchText": text, "startUnixMilli": self.start, "endUnixMilli": self.end})["keys"])

    def values(self, signal: str, name: str) -> set[str]:
        said = self.data("GET", "/api/v1/fields/values", params={"signal": signal, "name": name, "startUnixMilli": self.start, "endUnixMilli": self.end})
        return set(said["values"].get("stringValues") or [])

    def metrics(self, text: str) -> set[str]:
        return {one["metricName"] for one in self.data("GET", "/api/v2/metrics", params={"start": self.start, "end": self.end, "searchText": text})["metrics"]}

    def services(self) -> set[str]:
        return {one["serviceName"] for one in self.data("POST", "/api/v2/services", json=self.ns() | {"tags": []})}

    def operations(self, service: str) -> set[str]:
        return {one["name"] for one in self.data("POST", "/api/v2/service/top_operations", json=self.ns() | {"service": service, "limit": 10, "tags": []})}

    def ns(self) -> dict[str, str]:
        return {"start": str(self.start * 10**6), "end": str(self.end * 10**6)}


def span(service: str, name: str, at: datetime, lasted: timedelta, resources: dict | None = None, attributes: dict | None = None) -> Traces:
    return Traces(
        timestamp=at, duration=lasted, trace_id=TraceIdGenerator.trace_id(), span_id=TraceIdGenerator.span_id(), parent_span_id="", name=name, kind=TracesKind.SPAN_KIND_SERVER,
        status_code=TracesStatusCode.STATUS_CODE_OK, resources={"service.name": service} | (resources or {}), attributes=attributes or {},
    )  # fmt: skip


def test_names_that_only_older_records_have(ask, insert_logs, insert_traces, insert_metrics) -> None:
    """Of two days ago, before what the server reads when it starts. All of it is asked in one test, since the server reads
    that time once."""
    now = datetime.now(tz=UTC).replace(microsecond=0)
    old, lately = now - timedelta(hours=50), now - timedelta(minutes=2)
    there = {"old.place": "attic", "old.moved": "a"}
    insert_logs(
        [Logs(timestamp=old + timedelta(seconds=n), resources={"service.name": "before"} | there, attributes={"old.way": "in" if n % 2 else "out", "old.count": n, "old.done": n > 3}, body=f"old {n}") for n in range(6)]
        + [Logs(timestamp=lately, resources={"service.name": "now"}, attributes={"old.moved": "a"}, body="new")]
    )
    insert_traces([span("before", f"old {n % 2}", old + timedelta(seconds=n), timedelta(seconds=1), there, {"old.way": "in" if n % 2 else "out"}) for n in range(6)] + [span("now", "new", lately, timedelta(seconds=1), None, {"old.moved": "a"})])
    insert_metrics([Metrics("old.level", {"old.way": "in" if n % 2 else "out"}, value=n, type_="Gauge", is_monotonic=False, temporality="Unspecified", timestamp=old + timedelta(minutes=n), resource_attributes={"service.name": "before"} | there) for n in range(6)])
    recent, then = Asks(ask, now - timedelta(minutes=30), now + timedelta(minutes=1)), Asks(ask, old - timedelta(minutes=5), old + timedelta(minutes=30))

    # What came last is known, and that is all.
    assert len(recent.rows("logs", "attribute.old.moved = 'a'")) == 1
    assert recent.services() == {"now"}

    for signal in ("logs", "traces"):
        assert len(then.rows(signal, "old.place = 'attic'")) == 6
        assert len(then.rows(signal, "old.way = 'in'")) == 3
        assert not then.rows(signal, "old.way NOT EXISTS")
        assert len(then.rows(signal, "old.moved = 'a'")) == 6, "the record's own since, and the resource's then"
        assert then.counted(signal, "old.way") == {"in": 3, "out": 3}
        assert then.names(signal, "old.") >= {"old.place", "old.way", "old.moved"}
        assert then.values(signal, "old.place") == {"attic"}
    assert len(then.rows("logs", "old.count >= 2 AND old.done = true")) == 2
    assert then.services() == {"before"}
    assert then.operations("before") == {"old 0", "old 1"}
    assert then.metrics("old.") == {"old.level"}
    level = {"aggregations": [{"metricName": "old.level", "timeAggregation": "avg", "spaceAggregation": "sum"}], "stepInterval": 60}
    assert len(then.rows("metrics", "old.place = 'attic'", "time_series", groupBy=[{"name": "old.way"}], **level)) == 2


def test_a_job_that_took_long(ask, insert_traces) -> None:
    """A span has the time at which it began and is sent when it has ended. This one began before what the server had read when it
    came, and before what a server reads that starts then."""
    now = datetime.now(tz=UTC).replace(microsecond=0)
    asks = Asks(ask, now - timedelta(minutes=100), now + timedelta(minutes=1))
    insert_traces([span("web", "GET /", now - timedelta(minutes=1), timedelta(seconds=1))])
    assert asks.services() == {"web"}

    began = now - timedelta(minutes=90)
    insert_traces([span("nightly", "run", began, timedelta(minutes=90), {"job.place": "cellar"}, {"job.kind": "import"})])
    time.sleep(KEPT_FOR + 1)
    assert asks.services() == {"web", "nightly"}
    assert asks.operations("nightly") == {"run"}
    assert asks.names("traces", "job.") == {"job.place", "job.kind"}
    for expression in ("job.kind = 'import'", "job.place = 'cellar'"):
        assert len(asks.rows("traces", expression)) == 1


def test_what_a_sender_held_back(ask, insert_metrics) -> None:
    """Points that come half an hour after their own time, since their sender could not send. The last day is read again behind
    who asks, after sixty times as long as names are kept, and after ten times when a name is asked for that is not there."""
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    asks = Asks(ask, now - timedelta(minutes=45), now + timedelta(minutes=2))
    point = {"value": 1.0, "type_": "Gauge", "is_monotonic": False, "temporality": "Unspecified", "resource_attributes": {"service.name": "web"}}
    insert_metrics([Metrics("held.first", {}, timestamp=now - timedelta(minutes=1), **point)])
    assert asks.metrics("held.") == {"held.first"}
    level = {"aggregations": [{"metricName": "held.first", "timeAggregation": "avg", "spaceAggregation": "sum"}], "stepInterval": 60}
    assert not asks.rows("metrics", "held.none = 'x'", "time_series", **level)
    insert_metrics([Metrics("held.back", {}, timestamp=now - timedelta(minutes=30), **point), Metrics("held.first", {"held.place": "cellar"}, timestamp=now - timedelta(minutes=30), **point)])
    time.sleep(10 * KEPT_FOR + 1)
    assert not asks.metrics("nothing has this name")
    assert not asks.rows("metrics", "held.none = 'x'", "time_series", **level)
    time.sleep(3)
    assert asks.metrics("held.") == {"held.first", "held.back"}
    assert len(asks.rows("metrics", "held.place = 'cellar'", "time_series", groupBy=[{"name": "held.place"}], **level)) == 1


def test_the_search_box_of_an_explorer(ask, insert_logs, insert_traces) -> None:
    """It asks which names there are and gives no time. The page around it has asked for the newest records of the time that it
    shows, without a filter, which has the names of that time read behind it: from then on they are among those that are kept."""
    now = datetime.now(tz=UTC).replace(microsecond=0)
    # Longer ago than in the tests before: one server serves them all, and does not read a time again that it has read.
    old = now - timedelta(hours=80)
    insert_logs([Logs(timestamp=at, resources={"service.name": "web"}, attributes={name: "a"}, body="said") for at, name in ((old, "box.before"), (now, "box.now"))])
    insert_traces([span("web", "GET /", at, timedelta(seconds=1), None, {name: "a"}) for at, name in ((old, "box.before"), (now, "box.now"))])
    then = Asks(ask, old - timedelta(minutes=5), old + timedelta(minutes=5))
    for signal, order in (("logs", ("timestamp", "id")), ("traces", ("timestamp",))):
        assert len(then.rows(signal, order=[{"key": {"name": name}, "direction": "desc"} for name in order])) == 1
        time.sleep(3)
        said = then.data("GET", "/api/v1/fields/keys", params={"signal": signal, "searchText": "box."})
        assert set(said["keys"]) == {"box.before", "box.now"}


def test_the_explorer_of_ai_traces(ask, insert_traces) -> None:
    """It has a builder of its own, which tells the traces of a model's calls by the attributes that their spans have."""
    now = datetime.now(tz=UTC).replace(microsecond=0)
    old = now - timedelta(hours=110)  # longer ago than before, as above
    called = {"gen_ai.request.model": "small", "gen_ai.operation.name": "chat", "gen_ai.usage.output_tokens": 20}
    insert_traces([span("agent", "chat", old, timedelta(seconds=1), None, called), span("web", "GET /", now, timedelta(seconds=1))])
    then = Asks(ask, old - timedelta(minutes=5), old + timedelta(minutes=5))
    assert len(then.rows("traces", "gen_ai.request.model = 'small'", "trace", "builder_ai_query")) == 1
    counted = then.rows("traces", "", "scalar", "builder_ai_query", aggregations=[{"expression": "count()"}], groupBy=[{"name": "gen_ai.request.model"}])
    assert [row[0] for row in counted] == ["small"]
