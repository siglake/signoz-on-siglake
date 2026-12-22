"""The records SigNoz's own tests make, as OTLP.

SigNoz's fixtures write their records straight into ClickHouse's tables. These
functions say the same records as OTLP requests, so that a store which takes
OTLP is given the telemetry that the tables were given. What a record holds
that OTLP cannot carry is raised as Unsendable and not passed over.
"""

import datetime
import hashlib
from collections import defaultdict
from typing import Any

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, InstrumentationScope, KeyValue
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord, ResourceLogs, ScopeLogs
from opentelemetry.proto.metrics.v1.metrics_pb2 import (
    ExponentialHistogramDataPoint,
    HistogramDataPoint,
    Metric,
    NumberDataPoint,
    ResourceMetrics,
    ScopeMetrics,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status

EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
TEMPORALITY = {"Unspecified": 0, "Delta": 1, "Cumulative": 2}


class Unsendable(Exception):
    """The record holds something that OTLP does not carry."""


def nanos(moment: datetime.datetime) -> int:
    """Whole nanoseconds, by whole microseconds: a float of seconds loses the last digits."""
    if moment.tzinfo is None:
        moment = moment.astimezone()
    return (moment - EPOCH) // datetime.timedelta(microseconds=1) * 1000


def value(given: Any) -> AnyValue:
    if isinstance(given, bool):
        return AnyValue(bool_value=given)
    if isinstance(given, int):
        return AnyValue(int_value=given)
    if isinstance(given, float):
        return AnyValue(double_value=float(given))
    # The fixtures keep whatever else they are given as its text.
    return AnyValue(string_value=str(given))


def pairs(given: dict[str, Any]) -> list[KeyValue]:
    return [KeyValue(key=key, value=value(held)) for key, held in given.items()]


def texts(given: dict[str, Any]) -> list[KeyValue]:
    return [KeyValue(key=key, value=AnyValue(string_value=str(held))) for key, held in given.items()]


PADDED = False  # an id that OTLP cannot carry is made one that it can: right where both stores are fed by OTLP


def identifier(given: str, size: int, what: str) -> bytes:
    if given == "":
        return b""
    if PADDED:
        try:
            return bytes.fromhex(given.rjust(size * 2, "0")[-size * 2 :])
        except ValueError:
            return hashlib.sha256(given.encode()).digest()[:size]
    try:
        held = bytes.fromhex(given)
    except ValueError as error:
        raise Unsendable(f"{what} {given!r} is not hexadecimal") from error
    if len(held) != size:
        raise Unsendable(f"{what} {given!r} is not {size} bytes")
    return held


def _attributes_of(record: Any, string_maps: str) -> dict[str, Any]:
    """A record's attributes as they were given: the fixtures keep a whole number as a float."""
    given: dict[str, Any] = dict(getattr(record, string_maps))
    for key, held in record.attributes_number.items():
        number = float(held)
        given[key] = int(number) if number.is_integer() and abs(number) < 2**63 else number
    given.update({key: bool(held) for key, held in record.attributes_bool.items()})
    return given


def logs_request(logs: list[Any]) -> ExportLogsServiceRequest:
    groups: dict[tuple, list[Any]] = defaultdict(list)
    for log in logs:
        groups[(tuple(log.resources_string.items()), log.scope_name, log.scope_version, tuple(log.scope_string.items()))].append(log)
    request = ExportLogsServiceRequest()
    for (resource, scope_name, scope_version, scope), held in groups.items():
        records = [
            LogRecord(
                time_unix_nano=int(log.timestamp),
                observed_time_unix_nano=int(log.observed_timestamp),
                severity_number=int(log.severity_number),
                severity_text=log.severity_text,
                body=AnyValue(string_value=log.body),
                attributes=pairs(_attributes_of(log, "attributes_string")),
                flags=int(log.trace_flags),
                trace_id=identifier(log.trace_id, 16, "trace id"),
                span_id=identifier(log.span_id, 8, "span id"),
            )
            for log in held
        ]
        request.resource_logs.append(
            ResourceLogs(
                resource=Resource(attributes=texts(dict(resource))),
                scope_logs=[ScopeLogs(scope=InstrumentationScope(name=scope_name, version=scope_version, attributes=texts(dict(scope))), log_records=records)],
            )
        )
    return request


def traces_request(traces: list[Any]) -> ExportTraceServiceRequest:
    groups: dict[tuple, list[Any]] = defaultdict(list)
    for span in traces:
        scope = span.scope_json
        groups[(tuple(span.resources_string.items()), scope["name"], scope["version"], tuple(scope["attributes"].items()))].append(span)
    request = ExportTraceServiceRequest()
    for (resource, scope_name, scope_version, scope), held in groups.items():
        spans = []
        for span in held:
            start = nanos(span.timestamp)
            attributes = dict(span.attributes_json) or _attributes_of(span, "attribute_string")
            # The first link of a span with a parent is the fixture's own: the exporter makes it of the parent.
            links = span.links[1:] if span.parent_span_id != "" else span.links
            spans.append(
                Span(
                    trace_id=identifier(span.trace_id, 16, "trace id"),
                    span_id=identifier(span.span_id, 8, "span id"),
                    parent_span_id=identifier(span.parent_span_id, 8, "parent span id"),
                    trace_state=span.trace_state,
                    flags=int(span.flags),
                    name=span.name,
                    kind=int(span.kind),
                    start_time_unix_nano=start,
                    end_time_unix_nano=start + int(span.duration_nano),
                    attributes=pairs(attributes),
                    events=[Span.Event(name=event["name"], time_unix_nano=event["timeUnixNano"], attributes=texts(event["attributes"])) for event in span.events],
                    links=[Span.Link(trace_id=identifier(link["traceId"], 16, "linked trace id"), span_id=identifier(link["spanId"], 8, "linked span id")) for link in links],
                    status=Status(code=int(span.status_code), message=span.status_message),
                )
            )
        request.resource_spans.append(
            ResourceSpans(
                resource=Resource(attributes=texts(dict(resource))),
                scope_spans=[ScopeSpans(scope=InstrumentationScope(name=scope_name, version=scope_version, attributes=texts(dict(scope))), spans=spans)],
            )
        )
    return request


def _own(labels: dict[str, Any], *without: str) -> dict[str, Any]:
    """A point's own labels: those whose names begin with two underscores are the exporter's to add."""
    return {key: held for key, held in labels.items() if not key.startswith("__") and key not in without}


def histogram_name(name: str) -> str:
    """The histogram a series of buckets belongs to: `a.bucket` and `a_bucket` are of `a`."""
    for ending in (".bucket", "_bucket"):
        if name.endswith(ending):
            return name[: -len(ending)]
    raise Unsendable(f"a histogram's series {name!r} that is not of its buckets")


def _bound(le: str) -> float:
    return float("inf") if le.strip("+").lower() == "inf" else float(le)


def metrics_request(metrics: list[Any]) -> tuple[ExportMetricsServiceRequest, dict[str, str]]:
    """The request, and the names by which the series sent are asked for where they are not the fixture's own.

    The fixtures write a histogram's series of buckets by any name; the exporter calls them
    `<histogram>.bucket`, and so does a store that is given the histogram.
    """
    renamed: dict[str, str] = {}
    groups: dict[tuple, dict[tuple, list[Any]]] = defaultdict(lambda: defaultdict(list))
    for metric in metrics:
        series = metric.time_series
        about = (series.metric_name, series.type, series.temporality, bool(series.is_monotonic), series.description, series.unit)
        groups[(tuple(series.resource_attrs.items()), tuple(series.scope_attrs.items()))][about].append(metric)
    request = ExportMetricsServiceRequest()
    for (resource, scope), held in groups.items():
        made = []
        for (name, kind, temporality, monotonic, description, unit), points in held.items():
            metric = Metric(name=name, description=description, unit=unit)
            if kind == "Histogram":
                metric.name = histogram_name(name)
                if name != f"{metric.name}.bucket":
                    renamed[name] = f"{metric.name}.bucket"
                metric.histogram.aggregation_temporality = TEMPORALITY[temporality]
                metric.histogram.data_points.extend(_histogram_points(name, points))
            else:
                numbers = [
                    NumberDataPoint(attributes=texts(_own(point.labels)), time_unix_nano=int(point.sample.unix_milli) * 1_000_000, as_double=float(point.value), flags=int(point.flags)) for point in points
                ]
                if kind == "Gauge":
                    metric.gauge.data_points.extend(numbers)
                elif kind == "Sum":
                    metric.sum.aggregation_temporality = TEMPORALITY[temporality]
                    metric.sum.is_monotonic = monotonic
                    metric.sum.data_points.extend(numbers)
                else:
                    raise Unsendable(f"a metric of type {kind!r}")
            made.append(metric)
        request.resource_metrics.append(
            ResourceMetrics(resource=Resource(attributes=texts(dict(resource))), scope_metrics=[ScopeMetrics(scope=InstrumentationScope(attributes=texts(dict(scope))), metrics=made)])
        )
    return request, renamed


def _histogram_points(name: str, points: list[Any]) -> list[HistogramDataPoint]:
    counts: dict[tuple, dict[float, float]] = defaultdict(dict)
    for point in points:
        if "le" not in point.labels:
            raise Unsendable(f"a series of {name!r} without a bound")
        counts[(tuple(sorted(_own(point.labels, "le").items())), int(point.sample.unix_milli), int(point.flags))][_bound(str(point.labels["le"]))] = float(point.value)
    made = []
    for (labels, milli, flags), by_bound in counts.items():
        bounds = sorted(by_bound)
        if bounds[-1] != float("inf"):
            raise Unsendable(f"a histogram {name!r} without a bucket for the rest (+Inf)")
        held, before = [], 0.0
        for bound in bounds:
            here = by_bound[bound] - before
            if here < 0 or not here.is_integer():
                raise Unsendable(f"a histogram {name!r} whose bucket to {bound} holds {here}")
            held.append(int(here))
            before = by_bound[bound]
        made.append(HistogramDataPoint(attributes=texts(dict(labels)), time_unix_nano=milli * 1_000_000, count=int(before), bucket_counts=held, explicit_bounds=bounds[:-1], flags=flags))
    return made


EXPONENTIAL_SCALE = 7  # a base of 2^(1/128): narrower than the 1% of the sketch it is compared with


def exponential_request(metrics: list[Any]) -> ExportMetricsServiceRequest:
    import math

    request = ExportMetricsServiceRequest()
    for given in metrics:
        series = given.time_series
        indexes: dict[int, int] = defaultdict(int)
        zeros = 0
        for observed in given.observations:
            if observed < 0:
                raise Unsendable("an exponential histogram of negative numbers")
            if observed == 0:
                zeros += 1
            else:
                indexes[math.ceil(math.log2(observed) * 2**EXPONENTIAL_SCALE) - 1] += 1
        low = min(indexes, default=0)
        counts = [indexes.get(low + place, 0) for place in range(max(indexes, default=low) - low + 1)] if indexes else []
        point = ExponentialHistogramDataPoint(
            attributes=texts(_own(given.labels)),
            time_unix_nano=int(given.exp_hist.unix_milli) * 1_000_000,
            count=len(given.observations),
            sum=float(sum(given.observations)),
            min=float(min(given.observations)),
            max=float(max(given.observations)),
            scale=EXPONENTIAL_SCALE,
            zero_count=zeros,
            flags=int(given.exp_hist.flags),
        )
        point.positive.offset = low
        point.positive.bucket_counts.extend(counts)
        metric = Metric(name=series.metric_name, description=series.description, unit=series.unit)
        metric.exponential_histogram.aggregation_temporality = TEMPORALITY[series.temporality]
        metric.exponential_histogram.data_points.append(point)
        request.resource_metrics.append(
            ResourceMetrics(
                resource=Resource(attributes=texts(series.resource_attrs)), scope_metrics=[ScopeMetrics(scope=InstrumentationScope(attributes=texts(series.scope_attrs)), metrics=[metric])]
            )
        )
    return request


def points(request: ExportMetricsServiceRequest) -> int:
    return sum(len(getattr(m, m.WhichOneof("data")).data_points) for r in request.resource_metrics for s in r.scope_metrics for m in s.metrics)


def labelled(rows: list[Any]) -> list[tuple[str, Any, int]]:
    """Attributes that go together (`signoz_metadata.attributes_metadata`, which SigNoz's collector fills from the
    telemetry): a record of each signal's own with just those."""
    made = []
    for kind in ("logs", "traces", "metrics"):
        held = [row for row in rows if row.data_source == kind]
        if not held:
            continue
        request = {"logs": ExportLogsServiceRequest, "traces": ExportTraceServiceRequest, "metrics": ExportMetricsServiceRequest}[kind]()
        for n, row in enumerate(held):
            at, own, resource = int(row.unix_milli) * 1_000_000, texts(row.attributes), Resource(attributes=texts(row.resource_attributes))
            if kind == "logs":
                request.resource_logs.append(ResourceLogs(resource=resource, scope_logs=[ScopeLogs(log_records=[LogRecord(time_unix_nano=at, attributes=own)])]))
            elif kind == "traces":
                digest = hashlib.sha256(f"{at} {n}".encode()).digest()
                span = Span(trace_id=digest[:16], span_id=digest[16:24], name="labels", start_time_unix_nano=at, end_time_unix_nano=at, attributes=own)
                request.resource_spans.append(ResourceSpans(resource=resource, scope_spans=[ScopeSpans(spans=[span])]))
            else:
                metric = Metric(name="labels")
                metric.gauge.data_points.append(NumberDataPoint(attributes=own, time_unix_nano=at, as_double=1.0))
                request.resource_metrics.append(ResourceMetrics(resource=resource, scope_metrics=[ScopeMetrics(metrics=[metric])]))
        made.append((kind, request, len(held)))
    return made
