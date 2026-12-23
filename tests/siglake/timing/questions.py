#!/usr/bin/env python3
"""Times 33 questions that SigNoz's pages ask, through its HTTP API, over the telemetry that load.sh sends.
  questions.py <base url> <out.jsonl> [--rounds N] [--at 1,8] [--only word] [--cold command]
  questions.py --compare <a.jsonl> <b.jsonl>
Each asking of a question is of another service, user, trace or stretch of time, the same ones whatever the server, with
SigNoz's cache of results left out. SHARE is as it was for load.sh. The file gets a line for each question and number at
once: p50 and p95 in ms, the statuses, and how much each answer held, by which --compare holds two servers' together.
--cold: the command is run before each question's one asking, and only that one is timed."""

import argparse
import concurrent.futures
import itertools
import json
import os
import pathlib
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

WHO = {"email": "admin@example.test", "password": "password123Z$"}
DAY0 = 1797854400  # 2026-12-21T12:00:00Z
DAY1 = DAY0 + 86400
METRICS0 = DAY0 + 79200  # 2026-12-22T10:00:00Z
METRICS1 = METRICS0 + 7200
MASK = (1 << 64) - 1


def svc(n):
    return f"svc-{n % 60:02d}"


def trace(n):
    """The id that loadgen gives its n-th trace, or one in the same place of a smaller load."""
    n //= int(os.environ.get("SHARE", "1"))
    return f"{(n * 0x9E3779B97F4A7C15 ^ 1) & MASK:016x}{n + 1:016x}"


def builder(signal, kind, given="", end=DAY1, hours=24.0, step=None, **more):
    spec = {"name": "A", "signal": signal, "filter": {"expression": given}, "disabled": False, **more}
    if step:
        spec["stepInterval"] = step
    return "POST", "/api/v5/query_range", {
        "schemaVersion": "v1", "start": int((end - hours * 3600) * 1000), "end": int(end * 1000), "requestType": kind, "noCache": True,
        "compositeQuery": {"queries": [{"type": "builder_query", "spec": spec}]}, "formatOptions": {"formatTableResultForUI": False, "fillGaps": False},
    }  # fmt: skip


def promql(query, end, hours, step=60):
    method, path, body = builder("metrics", "time_series", end=end, hours=hours)
    body["compositeQuery"]["queries"] = [{"type": "promql", "spec": {"name": "A", "query": query, "step": step, "disabled": False}}]
    return method, path, body


def ns(start, end):
    return {"start": str(int(start) * 10**9), "end": str(int(end) * 10**9)}


NEWEST = {"order": [{"key": {"name": "timestamp"}, "direction": "desc"}, {"key": {"name": "id"}, "direction": "desc"}], "limit": 100}
BY_TIME = {"order": [{"key": {"name": "timestamp"}, "direction": "desc"}], "limit": 100}


def by(*names):
    return [{"name": n} for n in names]


def counted(*what):
    return [{"expression": w} for w in (what or ("count()",))]


topmost = {"order": [{"key": {"name": "count()"}, "direction": "desc"}], "limit": 10}


def metric(name, over, across):
    return {"aggregations": [{"metricName": name, "timeAggregation": over, "spaceAggregation": across}]}


def later(i):
    return DAY1 - 137 * i  # another end each time


QUESTIONS = {
    # the Logs explorer
    "logs: newest 100, a day": lambda i: builder("logs", "raw", end=later(i), **NEWEST),
    "logs: newest 100 of one service, a day": lambda i: builder("logs", "raw", f"service.name = '{svc(i * 3)}'", **NEWEST),
    "logs: newest 100 errors of one service, 1 h": lambda i: builder("logs", "raw", f"service.name = '{svc(i * 3)}' AND severity_text = 'ERROR'", end=DAY1 - 3600 * i, hours=1, **NEWEST),
    "logs: newest 100 with a frequent text, a day": lambda i: builder("logs", "raw", f"body CONTAINS 'user {100 + i}'", **NEWEST),
    "logs: a text that few have, a day": lambda i: builder("logs", "raw", f"body CONTAINS 'user {10000 + 977 * i} signed in'", **NEWEST),
    "logs: a text that none has, a day": lambda i: builder("logs", "raw", f"body CONTAINS 'zeppelin{i}'", **NEWEST),
    "logs: one user's (own attribute), a day": lambda i: builder("logs", "raw", f"user.id = 'u-{(i * 4973) % 100000:05d}'", **NEWEST),
    "logs: of one trace, a day": lambda i: builder("logs", "raw", f"trace_id = '{trace(100000 * (i + 1))}'", **NEWEST),
    "logs: counted by severity, 5 min steps, a day": lambda i: builder("logs", "time_series", end=later(i), step=300, aggregations=counted(), groupBy=by("severity_text")),
    "logs: counted by severity, 1 min steps, 1 h": lambda i: builder("logs", "time_series", end=DAY1 - 3600 * i, hours=1, step=60, aggregations=counted(), groupBy=by("severity_text")),
    "logs: ten services with most errors, a day": lambda i: builder("logs", "scalar", "severity_text = 'ERROR'", end=later(i), aggregations=counted(), groupBy=by("service.name"), **topmost),
    "logs: p95 of an attribute by route, 6 h": lambda i: builder("logs", "scalar", end=DAY1 - 3600 * i, hours=6, aggregations=counted("p95(duration_ms)"), groupBy=by("http.route"), order=[{"key": {"name": "p95(duration_ms)"}, "direction": "desc"}], limit=10),
    # the filter menus
    "menu: log attributes' names": lambda i: ("GET", f"/api/v1/fields/keys?signal=logs&searchText=http&limit=50&startUnixMilli={(DAY1 - 3600) * 1000 - i}&endUnixMilli={DAY1 * 1000}", None),
    "menu: services' names": lambda i: ("GET", f"/api/v1/fields/values?signal=logs&name=service.name&searchText={i}&startUnixMilli={DAY0 * 1000}&endUnixMilli={DAY1 * 1000}", None),
    "menu: routes, among one service's logs": lambda i: ("GET", f"/api/v1/fields/values?signal=logs&name=http.route&existingQuery=service.name%20%3D%20%27{svc(i)}%27&startUnixMilli={(DAY1 - 3600) * 1000}&endUnixMilli={DAY1 * 1000}", None),
    # the Traces explorer and a trace
    "traces: newest 100 spans, a day": lambda i: builder("traces", "raw", end=later(i), **BY_TIME),
    "traces: newest 100 slow spans of one service, a day": lambda i: builder("traces", "raw", f"service.name = '{svc(i * 3)}' AND duration_nano > 200000000", **BY_TIME),
    "traces: one user's spans (own attribute), a day": lambda i: builder("traces", "raw", f"user.id = 'u-{(i * 4973) % 100000:05d}'", **BY_TIME),
    "traces: 20 traces of one service, 1 h": lambda i: builder("traces", "trace", f"service.name = '{svc(i * 3)}'", end=DAY1 - 3600 * i, hours=1, limit=20),
    "traces: p99 by service, 5 min steps, 6 h": lambda i: builder("traces", "time_series", end=DAY1 - 3600 * i, hours=6, step=300, aggregations=counted("p99(duration_nano)"), groupBy=by("service.name"), limit=10),
    "traces: errors by service and operation, a day": lambda i: builder("traces", "scalar", "has_error = true", end=later(i), aggregations=counted(), groupBy=by("service.name", "name"), **topmost),
    "trace: the waterfall": lambda i: ("POST", f"/api/v4/traces/{trace(150000 * (i + 1) + 7)}/waterfall", {"selectedSpanId": "", "uncollapsedSpans": []}),
    "trace: the flame graph": lambda i: ("POST", f"/api/v3/traces/{trace(150000 * (i + 1) + 11)}/flamegraph", {"selectedSpanId": ""}),
    # the service pages
    "services: the list, 1 h": lambda i: ("POST", "/api/v2/services", ns(DAY1 - 3600 * (i + 1), DAY1 - 3600 * i) | {"tags": []}),
    "services: the list, a day": lambda i: ("POST", "/api/v2/services", ns(DAY0, later(i)) | {"tags": []}),
    "services: one's top operations, 1 h": lambda i: ("POST", "/api/v2/service/top_operations", ns(DAY1 - 3600 * (i + 1), DAY1 - 3600 * i) | {"service": svc(i), "limit": 10, "tags": []}),
    "services: the map, 1 h": lambda i: ("POST", "/api/v1/dependency_graph", ns(DAY1 - 3600 * (i + 1), DAY1 - 3600 * i) | {"tags": []}),
    "exceptions: the list, 6 h": lambda i: ("POST", "/api/v1/listErrors", ns(DAY1 - 3600 * (i + 6), DAY1 - 3600 * i) | {"limit": 10, "offset": 0, "orderParam": "exceptionCount", "order": "descending"}),
    # metric panels
    "metrics: a counter's rate by service, 1 h": lambda i: builder("metrics", "time_series", end=METRICS1 - 60 * i, hours=1, step=60, groupBy=by("service.name"), **metric(f"app.requests{(i * 5 + 1) % 200:03d}", "rate", "sum")),
    "metrics: a gauge's mean by pod of one service, 1 h": lambda i: builder("metrics", "time_series", f"service.name = '{svc(i)}'", end=METRICS1 - 60 * i, hours=1, step=60, groupBy=by("k8s.pod.name"), **metric(f"app.gauge{(i * 5 + 3) % 200:03d}", "avg", "avg")),
    "metrics: p99 of a histogram by service, 1 h": lambda i: builder("metrics", "time_series", end=METRICS1 - 60 * i, hours=1, step=60, groupBy=by("service.name"), **metric(f"app.latency{(i * 5) % 200:03d}.bucket", "", "p99")),
    "metrics: a counter's rate in PromQL, 1 h": lambda i: promql(f'sum by ("service.name") (rate({{"app.requests{(i * 5 + 2) % 200:03d}"}}[5m]))', METRICS1 - 60 * i, 1),
    "metrics: the list with its series counted, 1 h": lambda i: ("POST", "/api/v2/metrics/stats", {"start": (METRICS1 - 3600) * 1000 - i, "end": METRICS1 * 1000 - i, "limit": 10, "offset": 0}),
}


def call(base, method, path, body=None, token=None):
    head = {"content-type": "application/json"} | ({"authorization": f"Bearer {token}"} if token else {})
    asked = urllib.request.Request(base + path, None if body is None else json.dumps(body).encode(), head, method=method)
    try:
        with urllib.request.urlopen(asked, timeout=330) as a:
            return a.status, a.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def token(base):
    def say(*a):
        return json.loads(call(base, *a)[1] or b"null")

    say("POST", "/api/v1/register", {"name": "admin", "orgName": "", **WHO})
    context = say("GET", "/api/v2/sessions/context?email=" + WHO["email"] + "&ref=" + base)
    return say("POST", "/api/v2/sessions/email_password", {**WHO, "orgId": context["data"]["orgs"][0]["id"]})["data"]["accessToken"]


def size(said):
    """How many things an answer has: rows, points, spans, names."""
    if isinstance(said, dict):
        for key in ("rows", "values", "spans", "metrics"):
            if isinstance(said.get(key), list):
                return len(said[key]) if key != "spans" or not said[key] or not isinstance(said[key][0], list) else sum(map(len, said[key]))
        return sum(size(v) for v in said.values() if isinstance(v, (dict, list)))
    if isinstance(said, list):
        return sum(size(v) or 1 for v in said) if said else 0
    return 0


def p(level, took):
    took = sorted(took)
    return took[min(len(took) - 1, int(level * len(took)))]


def compare(a, b):
    def read(f):
        return {(l["question"], l["at_once"]): l for l in map(json.loads, open(f))}

    a, b = read(a), read(b)
    print(f"{'question':58} at once  {'p50':>8} {'p95':>8}   {'p50':>8} {'p95':>8}   {'times':>6}  answers")
    for key in a:
        if key in b:
            x, y = a[key], b[key]
            same = "same size" if x["sizes"] == y["sizes"] else f"{x['sizes'][:4]} and {y['sizes'][:4]}"
            print(f"{key[0]:58} {key[1]:7}  {x['p50_ms']:8.1f} {x['p95_ms']:8.1f}   {y['p50_ms']:8.1f} {y['p95_ms']:8.1f}   {y['p50_ms'] / x['p50_ms']:6.2f}  {same} {set(x['statuses']) | set(y['statuses'])}")


def main():
    if sys.argv[1] == "--compare":
        return compare(*sys.argv[2:4])
    given = argparse.ArgumentParser()
    given.add_argument("base"), given.add_argument("out")
    given.add_argument("--rounds", type=int, default=20), given.add_argument("--at", default="1,8"), given.add_argument("--only", default=""), given.add_argument("--cold", default="")
    given = given.parse_args()
    t = token(given.base)
    out = pathlib.Path(given.out).open("a")

    def ask(question, i):
        method, path, body = question(i)
        began = time.monotonic()
        status, said = call(given.base, method, path, body, t)
        return (time.monotonic() - began) * 1000, status, said

    for name, question in QUESTIONS.items():
        if given.only not in name:
            continue
        slow = False
        for at_once in [1] if given.cold else map(int, given.at.split(",")):
            if given.cold:
                subprocess.run(given.cold, shell=True, check=True)
                t = token(given.base)
                answers = [ask(question, 0)]
            else:
                ask(question, 21)  # the first of its kind is left out
                with concurrent.futures.ThreadPoolExecutor(at_once) as pool:
                    askings = given.rounds * 4 if at_once > 1 and not slow else 2 * at_once if at_once > 1 else given.rounds
                    answers = list(pool.map(ask, itertools.repeat(question), (i % 20 for i in range(askings))))
            took = [a[0] for a in answers]
            slow = statistics.median(took) > 5000  # then two askings each at once are enough
            sizes = [size(json.loads(a[2] or b"null")) for a in answers[:20]]
            line = {"question": name, "at_once": at_once, "askings": len(took), "p50_ms": round(statistics.median(took), 1), "p95_ms": round(p(0.95, took), 1), "most_ms": round(max(took), 1), "statuses": sorted({a[1] for a in answers}), "sizes": sizes, "cold": bool(given.cold)}
            if line["statuses"] != [200]:
                line["said"] = next(a[2] for a in answers if a[1] != 200).decode(errors="replace")[:300]
            print(json.dumps(line), file=out, flush=True)
            print(f"{name:58} {at_once:2} {line['p50_ms']:9.1f} {line['p95_ms']:9.1f} {line['statuses']} {sizes[:3]}", flush=True)


if __name__ == "__main__":
    main()
