#!/usr/bin/env python3
"""How long after it is sent a record shows in SigNoz's API. One record at a time goes as OTLP to the collector, and
the API is asked for it every 50 ms until it is there.   visible.py <base url> <collector's url> [each]
What is asked: a log by its words in the Logs explorer, a trace by its id in the waterfall and in the Traces explorer, a
metric's point in a panel."""

import json
import statistics
import sys
import time
import urllib.request
import uuid

from questions import builder, by, call, metric, token

base, collector, each = sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 20
t = token(base)
RESOURCE = {"attributes": [{"key": "service.name", "value": {"stringValue": "just-now"}}]}


def text(k, v):
    return {"key": k, "value": {"stringValue": v}}


def send(kind, body):
    urllib.request.urlopen(urllib.request.Request(f"{collector}/v1/{kind}", json.dumps(body).encode(), {"content-type": "application/json"}), timeout=30).read()


def log(mark, now):
    send("logs", {"resourceLogs": [{"resource": RESOURCE, "scopeLogs": [{"logRecords": [{"timeUnixNano": str(now), "severityText": "INFO", "severityNumber": 9, "body": {"stringValue": f"just now {mark}"}}]}]}]})


def span(mark, now):
    send("traces", {"resourceSpans": [{"resource": RESOURCE, "scopeSpans": [{"spans": [{"traceId": mark, "spanId": mark[:16], "name": "just now", "kind": 2, "startTimeUnixNano": str(now), "endTimeUnixNano": str(now + 1000000)}]}]}]})


def point(mark, now):
    send("metrics", {"resourceMetrics": [{"resource": RESOURCE, "scopeMetrics": [{"metrics": [{"name": "just.now", "gauge": {"dataPoints": [{"timeUnixNano": str(now), "asDouble": 1, "attributes": [text("mark", mark)]}]}}]}]}]})


def late(now):
    return now / 1e9 + 60


newest = {"order": [{"key": {"name": "timestamp"}, "direction": "desc"}], "limit": 10}
KINDS = {
    "a log, in the Logs explorer": (log, lambda m, now: builder("logs", "raw", f"body CONTAINS '{m}'", end=late(now), hours=0.25, **newest), "just now"),
    "a trace, its waterfall": (span, lambda m, now: ("POST", f"/api/v4/traces/{m}/waterfall", {"selectedSpanId": "", "uncollapsedSpans": []}), '"just now"'),
    "a span, in the Traces explorer": (span, lambda m, now: builder("traces", "raw", f"trace_id = '{m}'", end=late(now), hours=0.25, **newest), '"just now"'),
    "a point, in a panel": (point, lambda m, now: builder("metrics", "time_series", f"mark = '{m}'", end=late(now), hours=0.25, step=60, groupBy=by("mark"), **metric("just.now", "latest", "sum")), '"values":[{'),
}
for name, (make, question, shown) in KINDS.items():
    took, refused = [], set()
    for _ in range(each):
        mark, now = uuid.uuid4().hex, time.time_ns()
        make(mark, now)
        sent = time.monotonic()
        while time.monotonic() - sent < 120:
            status, said = call(base, *question(mark, now), t)
            if status == 200 and shown in said.decode().replace('": ', '":'):
                took.append((time.monotonic() - sent) * 1000)
                break
            if status != 200:
                refused.add(status)
            time.sleep(0.05)
    print(json.dumps({"what": name, "sent": each, "shown": len(took), "ms_median": round(statistics.median(took)) if took else None, "ms_most": round(max(took)) if took else None, "statuses_before": sorted(refused)}), flush=True)
