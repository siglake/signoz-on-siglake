"""A pytest plugin: every test of SigNoz's own suites asks a second SigNoz what it asks the first, and the two
answers are held against each other.

    pytest -p siglake.mirror integration/tests/querierlogs

MIRROR_ARM      which second SigNoz: see `arms`. Without it the plugin does nothing.
MIRROR_FEED     `fixtures` (the default): the first ClickHouse is filled by the fixtures' own inserts. `otlp`: by SigNoz's
                collector, from the same OTLP the second is sent, so that both hold what a sender said and nothing else
MIRROR_REPORT   where the comparisons are written, a JSON line each
MIRROR_LOOKBACK how far back the fork looks for names (`keys_lookback`): 0, for no end, where it is not given, since the
                tests write old records
MIRROR_TTL      how long the fork keeps what names it found (`keys_ttl`): not at all where it is not given, since each test
                has records of its own and asks for them at once
MIRROR_ANSWER   `other` gives the test the second SigNoz's answer, so that the test's own assertions judge it

The first SigNoz is a released image (`arms.STOCK_IMAGE`): the fixture's building of one is passed
over. What the fixtures put into its ClickHouse goes to the second as OTLP (`otlp`), and is taken from both at once.
"""

import json
import os
import re
import threading
import time
import types as pytypes
from typing import Any

import pytest
import requests

import fixtures.logs
import fixtures.metadata
import fixtures.metrics
import fixtures.signoz
import fixtures.traces
from siglake import arms, otlp
from siglake.compare import compare, made_up

# What asks telemetry; everything else is SigNoz's own business (users, dashboards) and is counted apart.
TELEMETRY = re.compile(
    r"/api/v\d+/(?:ai_observability/)?(query_range|query|fields/|metrics|metric/|traces|trace/|infra_monitoring|export_raw_data|third-party-apis|services|service/|dependency_graph|usage|trace-funnels/analytics|"
    r"rules/[^/]+/history|listErrors|countErrors|errorFromErrorID|errorFromGroupID|nextPrevErrorIDs|logs(?!/pipelines)|labels?|series|auto_?complete|filter_suggestions|hosts|processes|settings/ttl|disks|variables|substitute_vars|"
    r"span_percentile|stats$|promoted_paths|integrations/[^/]+/connection_status)"
    r"|/prometheus/|/api/v5/"
)
# What a server says only after a while: its rules are looked at every minute at the most, and stock's collector writes
# the values that go together (`signoz_metadata`) behind its answer. Asked again for so many seconds while the two differ.
LATER = ((re.compile(r"/rules/[^/]+/history"), 75), (re.compile(r"/fields/values"), 6))
TAIL = "/api/v3/logs/livetail"
RULES = re.compile(r"/rules(/|$)")
PASSED_OVER = ("/api/v2/healthz", "/api/v1/health")


class Mirror:
    def __init__(self) -> None:
        self.arm_name = os.environ["MIRROR_ARM"]
        self.answer = os.environ.get("MIRROR_ANSWER", "stock")
        self.report = open(os.environ.get("MIRROR_REPORT", "mirror.jsonl"), "a", encoding="utf-8")
        self.arms: dict[str, arms.Arm] = {}
        self.feed = os.environ.get("MIRROR_FEED", "fixtures")
        otlp.PADDED = self.feed == "otlp"
        self.collectors: dict[str, arms.Collector] = {}
        self.collector: arms.Collector | None = None
        self.arm: arms.Arm | None = None
        self.twins: dict[str, str] = {}  # address of a stock server: address of the other
        self.known: dict[str, str] = {}  # what stock calls a thing: what the other does
        self.renamed: dict[str, str] = {}  # metrics whose names OTLP cannot carry: a histogram's buckets
        self.sketches: set[str] = set()  # exponential histograms, of which stock's collector writes all but the sketch
        self.labelled: set[str] = set()  # kinds of telemetry sent for their attributes alone
        self.test = ""
        self.taint: list[str] = []

    # Servers

    def create(self, stock_create: Any) -> Any:
        def create_signoz(*args: Any, **kwargs: Any) -> Any:
            stock = stock_create(*args, **kwargs)
            names = ("network", "zeus", "gateway", "sqlstore", "clickhouse", "request", "pytestconfig", "cache_key", "env_overrides", "tls")
            given = dict(zip(names, args)) | kwargs
            network, request = given["network"], given["request"]
            if network.id not in self.arms:
                arm = self.arms[network.id] = arms.ARMS[self.arm_name](network, request, given["pytestconfig"])
                request.addfinalizer(arm.close)
                if self.feed == "otlp":
                    first = self.collectors[network.id] = arms.Collector(f"mirror-first-{arm.run}-collector", network, given["clickhouse"])
                    request.addfinalizer(first.close)
                    for kind in arms.TABLES:  # what a run that was stopped has left
                        first.reset(kind)
            self.collector = self.collectors.get(network.id)
            self.arm = self.arms[network.id]
            overrides = {"SIGNOZ_GATEWAY_URL": given["gateway"].container_configs["8080"].base()} | (given.get("env_overrides") or {})
            self.twins[stock.self.host_configs["8080"].base()] = self.arm.server(given.get("cache_key") or "signoz", overrides)
            return stock

        return create_signoz

    # Telemetry

    def sending(self, kind: str, insert: Any, translate: Any) -> Any:
        def both(conn: Any, records: Any, *args: Any, **kwargs: Any) -> Any:
            direct = self.collector is None
            if direct:
                insert(conn, records, *args, **kwargs)
            if self.arm is not None and records:
                try:
                    message, rows = translate(list(records))
                except otlp.Unsendable as e:
                    self.taint.append(f"unsendable: {e}")
                    if not direct:
                        insert(conn, records, *args, **kwargs)
                    return
                if not direct:
                    self.collector.post(kind, message)
                self.arm.send(kind, message, rows)

        return both

    def metrics(self, records: list) -> tuple[Any, int]:
        message, renamed = otlp.metrics_request(records)
        self.renamed |= renamed
        if self.collector is None:
            self.known |= renamed
        return message, otlp.points(message)

    def exponential(self, records: list) -> tuple[Any, int]:
        if self.collector is not None:
            self.sketches |= {record.metric_name for record in records}
        return otlp.exponential_request(records), len(records)

    def unsketched(self, said: Any) -> list[str]:
        """Stock has nothing to a percentile of an exponential histogram that its own collector wrote."""
        told = json.dumps(said) if self.sketches else ""
        return [f"no sketch in stock: {name}" for name in sorted(self.sketches) if f"metric {name} has never been received" in told]

    def forgetting(self, kind: str, truncate: Any) -> Any:
        def both(*args: Any, **kwargs: Any) -> Any:
            done = truncate(*args, **kwargs)
            if self.arm is not None:
                self.arm.reset(kind)
            if self.collector is not None:
                self.collector.reset(kind)
            return done

        return both

    def labelling(self, insert: Any) -> Any:
        """The attributes that go together, which a fixture writes into a table that the collector fills."""

        def both(conn: Any, rows: list) -> None:
            if self.collector is None:
                insert(conn, rows)
            for kind, message, n in otlp.labelled(rows):
                self.labelled.add(kind)
                if self.collector is not None:
                    self.collector.post(kind, message)
                self.arm.send(kind, message, n)

        return both

    def unlabelling(self, truncate: Any) -> Any:
        def both(*args: Any) -> None:
            truncate(*args)
            for kind in sorted(self.labelled):
                self.arm.reset(kind)
                if self.collector is not None:
                    self.collector.reset(kind)
            self.labelled.clear()

        return both

    # Questions

    def requesting(self, request: Any) -> Any:
        mirror = self

        def both(session: Any, method: str, url: str, **kwargs: Any) -> Any:
            if mirror.collector is not None and mirror.renamed:
                kwargs = {k: mirror.translated(v, mirror.renamed) for k, v in kwargs.items()}
            began = time.monotonic()
            stock = request(session, method, url, **kwargs)
            took = time.monotonic() - began
            base = next((b for b in mirror.twins if url.startswith(b)), None)
            if base is None or any(url.startswith(base + p) for p in PASSED_OVER):
                return stock
            if kwargs.get("stream"):
                return mirror.streamed(request, method, base, url[len(base) :], kwargs, stock) if url.startswith(base + TAIL) else stock
            path = url[len(base) :]
            asks = bool(TELEMETRY.search(path))
            if asks or RULES.search(path) and method.upper() in ("POST", "PUT", "PATCH"):  # a rule may look at once
                mirror.arm.settle()
            given = {k: mirror.translated(v) for k, v in kwargs.items()}
            if asks and isinstance(given.get("timeout"), (int, float)):
                # What the test gives stock is no judgement of the other: how long each took is in the report.
                given["timeout"] = max(given["timeout"], 60)

            def ask_other() -> Any:
                try:
                    return request(requests.Session(), method, mirror.twins[base] + mirror.translated(path), **given)
                except requests.RequestException as e:
                    return pytypes.SimpleNamespace(status_code=0, text=str(e), content=b"", headers={})

            began = time.monotonic()
            other = ask_other()
            other_took = time.monotonic() - began
            until = began + next((seconds for later, seconds in LATER if asks and later.search(path)), 0)
            again = 0
            while time.monotonic() < until and mirror.held(asks, path, kwargs, stock, other)[0].differences:
                time.sleep(2)
                again += 1
                stock, other = request(session, method, url, **kwargs), ask_other()
            mirror.note(asks, method, path, kwargs, stock, other, took, other_took, again)
            stock.beside = other.beside = other if mirror.arm_name == "siglake" else None  # for a test of the fork's own words
            return other if mirror.answer == "other" and asks and other.status_code else stock

        return both

    def streamed(self, request: Any, method: str, base: str, path: str, kwargs: dict, stock: Any) -> Any:
        """An answer without an end. What the test has heard of it when it closes it is held against what the other has
        said by then or says in the seconds after."""
        given = {k: self.translated(v) for k, v in kwargs.items()}
        other = request(requests.Session(), method, self.twins[base] + self.translated(path), **given)
        heard: list[str] = []
        other_heard: list[str] = []

        def listen(lines: Any, into: list[str]) -> Any:
            for line in lines:
                if line:
                    into.append(line.decode().removeprefix("data: "))
                yield line

        def listen_on() -> None:
            try:
                for _ in listen(other.iter_lines(), other_heard):
                    pass
            except Exception:  # pylint: disable=broad-exception-caught  # it was closed
                pass

        threading.Thread(target=listen_on, daemon=True).start()
        lines, close, began = stock.iter_lines, stock.close, time.monotonic()

        def closed() -> None:
            took, until = time.monotonic() - began, time.monotonic() + 20
            close()
            while len(other_heard) < len(heard) and time.monotonic() < until:
                time.sleep(0.1)
            time.sleep(1)  # for what the other says too much

            def said(response, all_heard):
                return pytypes.SimpleNamespace(status_code=response.status_code, text="\n".join(all_heard))

            self.note(True, method, path, kwargs, said(stock, heard), said(other, list(other_heard)), took, time.monotonic() - began, 0)

        stock.iter_lines = lambda *args, **more: listen(lines(*args, **more), heard)
        stock.close = closed
        return stock

    def translated(self, held: Any, known: dict[str, str] | None = None) -> Any:
        known = self.known if known is None else known
        if isinstance(held, str):
            if held in known:
                return known[held]
            for word in set(re.findall(r"[\w.+/=-]{20,}|[\w.-]+", held)):
                if word in known:
                    held = held.replace(word, known[word])
                else:
                    for part in word.split("/"):
                        if part in known:
                            held = held.replace(part, known[part])
            return held
        if isinstance(held, dict):
            return {k: self.translated(v, known) for k, v in held.items()}
        if isinstance(held, (list, tuple)):
            return type(held)(self.translated(v, known) for v in held)
        return held

    def learn(self, a: Any, b: Any) -> None:
        """Remember what the two call the same made-up thing: a token, an id."""
        if isinstance(a, dict) and isinstance(b, dict):
            for key in a.keys() & b.keys():
                self.learn(a[key], b[key])
        elif isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
            for x, y in zip(a, b):
                self.learn(x, y)
        elif isinstance(a, str) and isinstance(b, str) and a != b and made_up(a, b):
            self.known[a] = b

    def held(self, asks: bool, path: str, kwargs: dict, stock: Any, other: Any) -> tuple[Any, Any, Any, dict]:
        def read(r):
            return _json(r.text)

        said, other_said = read(stock), read(other)
        asked = {k: kwargs[k] for k in ("params", "json", "data") if kwargs.get(k) is not None}
        # The names of metrics that OTLP cannot carry are put back before the two are held together.
        back = {v: k for k, v in self.known.items() if v.endswith(".bucket")}
        if back:
            other_said = _json(re.sub(r"[\w.-]+", lambda m: back.get(m.group(), m.group()), json.dumps(other_said)))
        if not asks:
            self.learn(said, other_said)
        return compare(path, {**asked, "path": path}, (stock.status_code, said), (other.status_code, other_said), asks, self.known), said, other_said, asked

    def note(self, asks: bool, method: str, path: str, kwargs: dict, stock: Any, other: Any, took: float, other_took: float, again: int) -> None:
        held, said, other_said, asked = self.held(asks, path, kwargs, stock, other)
        if again:
            held.allowed["asked again"] = again
        if asks:
            self.known |= held.ids
        line = {
            "test": self.test, "asks": asks, "method": method, "path": path, "status": stock.status_code, "equal": not held.differences,
            "empty": asks and nothing(said) and nothing(other_said), "allowed": dict(held.allowed), "taint": self.taint + self.unsketched(said), "ms": round(took * 1000, 1), "other_ms": round(other_took * 1000, 1),
        }  # fmt: skip
        if held.apart:
            line["evaluated_apart_ms"] = held.apart
        if held.differences:
            line |= {"differences": held.differences[:20], "asked": asked, "stock": said, "other": other_said}
        self.report.write(json.dumps(line, default=str) + "\n")
        self.report.flush()

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_setup(self, item: Any) -> None:
        self.test = item.nodeid
        self.taint = []
        self.renamed.clear()
        for arm in self.arms.values():
            if hasattr(arm, "door"):
                arm.door.test = item.nodeid


def nothing(said: Any) -> bool:
    """An answer without a value in it: an equal one that shows less than its being equal says."""
    if isinstance(said, dict) and "data" in said:
        said = said["data"]
    if isinstance(said, dict) and isinstance(said.get("data"), dict) and "results" in said["data"]:
        parts = ("rows", "data", "aggregations", "series")
        return not any(result.get(part) for result in said["data"]["results"] or [] if isinstance(result, dict) for part in parts)
    if isinstance(said, dict):
        return all(nothing(v) if isinstance(v, (dict, list)) else not v or isinstance(v, bool) or k in ("resultType", "type") for k, v in said.items())
    return not said


def _json(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        pass
    lines = text.splitlines()
    try:
        return [json.loads(line) for line in lines]
    except ValueError:
        return lines


# Where a fixture writes to ClickHouse what no sender can say to a collector, or what the harness does not carry over:
# a test that uses one is told apart in the report.
NOT_CARRIED = (
    "insert_logs_with_unknown_keys", "insert_audit_logs", "export_json_types", "materialize_log_field", "insert_meter_samples",
    "insert_reduced_metrics", "insert_buffer_metrics",
)  # fmt: skip


def install() -> Mirror:
    """Before any conftest takes a name out of a fixtures module: when the plugin is imported."""
    mirror = Mirror()

    class NoBuild:
        def __getattr__(self, name: str) -> Any:
            return getattr(__import__("subprocess"), name)

        @staticmethod
        def run(*_: Any, **__: Any) -> None:
            return None

    fixtures.signoz.subprocess = NoBuild()
    container = fixtures.signoz.DockerContainer
    fixtures.signoz.DockerContainer = lambda image, *a, **k: container(arms.STOCK_IMAGE if image == "signoz:integration" else image, *a, **k)
    fixtures.signoz.create_signoz = mirror.create(fixtures.signoz.create_signoz)
    logs, traces, metrics = fixtures.logs, fixtures.traces, fixtures.metrics
    logs.insert_logs_to_clickhouse = mirror.sending("logs", logs.insert_logs_to_clickhouse, lambda r: (otlp.logs_request(r), len(r)))
    traces.insert_traces_to_clickhouse = mirror.sending("traces", traces.insert_traces_to_clickhouse, lambda r: (otlp.traces_request(r), len(r)))
    if mirror.feed == "otlp":  # the collector's exporter finds them among the spans
        traces.insert_top_level_operations_to_clickhouse = lambda conn, operations: None
    metrics.insert_metrics_to_clickhouse = mirror.sending("metrics", metrics.insert_metrics_to_clickhouse, mirror.metrics)
    metrics.insert_exp_histogram_metrics_to_clickhouse = mirror.sending("metrics", metrics.insert_exp_histogram_metrics_to_clickhouse, mirror.exponential)
    metadata = fixtures.metadata
    metadata.insert_attributes_metadata_to_clickhouse = mirror.labelling(metadata.insert_attributes_metadata_to_clickhouse)
    metadata.truncate_attributes_metadata_table = mirror.unlabelling(metadata.truncate_attributes_metadata_table)
    logs.truncate_logs_tables = mirror.forgetting("logs", logs.truncate_logs_tables)
    traces.truncate_traces_tables = mirror.forgetting("traces", traces.truncate_traces_tables)
    metrics.truncate_metrics_tables = mirror.forgetting("metrics", metrics.truncate_metrics_tables)
    requests.sessions.Session.request = mirror.requesting(requests.sessions.Session.request)
    return mirror


MIRROR = install() if os.environ.get("MIRROR_ARM") else None


def pytest_configure(config: Any) -> None:
    if MIRROR:
        config.pluginmanager.register(MIRROR, "siglake-mirror")


@pytest.hookimpl(tryfirst=True)
def pytest_fixture_setup(fixturedef: Any, request: Any) -> None:
    mirror = request.config.pluginmanager.get_plugin("siglake-mirror")
    if mirror and fixturedef.argname in NOT_CARRIED:
        mirror.taint.append(f"not carried: {fixturedef.argname}")
