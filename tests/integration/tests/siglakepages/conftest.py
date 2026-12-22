"""What the pages that SigNoz's own suites do not ask show: services, the service map, exceptions, funnels, a trace by
its id. The tests ask that the answers are there; whether a second SigNoz gives the same is `siglake.mirror`'s to say."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
import requests
from testcontainers.core.container import Network

from fixtures import types
from fixtures.auth import USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD
from fixtures.signoz import create_signoz
from fixtures.traces import TraceIdGenerator, Traces, TracesEvent, TracesKind, TracesLink, TracesRefType, TracesStatusCode

SERVER, CLIENT, INTERNAL, PRODUCER = TracesKind.SPAN_KIND_SERVER, TracesKind.SPAN_KIND_CLIENT, TracesKind.SPAN_KIND_INTERNAL, TracesKind.SPAN_KIND_PRODUCER


@pytest.fixture(name="signoz", scope="package")
def signoz(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    network: Network,
    zeus: types.TestContainerDocker,
    gateway: types.TestContainerDocker,
    sqlstore: types.TestContainerSQL,
    clickhouse: types.TestContainerClickhouse,
    tls: types.TLS,
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
    notification_channel: types.TestContainerDocker,
) -> types.SigNoz:
    """A SigNoz that may send an alert to the tests' own receiver, as the rules' suite has it."""
    allowed = {"SIGNOZ_ALERTMANAGER_SIGNOZ_EGRESS_ALLOW__LIST": notification_channel.container_configs["8080"].address}
    return create_signoz(network=network, zeus=zeus, gateway=gateway, sqlstore=sqlstore, clickhouse=clickhouse, tls=tls, request=request, pytestconfig=pytestconfig, cache_key="signoz_siglakepages", env_overrides=allowed)


@pytest.fixture(name="ask")
def ask(signoz: types.SigNoz, create_user_admin: None, get_token: Callable[[str, str], str]) -> Callable[..., requests.Response]:  # pylint: disable=unused-argument
    token = get_token(USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD)

    def asked(method: str, path: str, **more: object) -> requests.Response:
        return requests.request(method, signoz.self.host_configs["8080"].get(path), headers={"Authorization": f"Bearer {token}"}, timeout=30, **more)

    return asked


class Shop:
    """Thirty visits to a shop of four services, minutes ago: each a trace of six or seven spans."""

    def __init__(self) -> None:
        self.now = datetime.now(tz=UTC).replace(second=0, microsecond=0) - timedelta(minutes=2)
        self.start, self.end = self.now - timedelta(minutes=40), self.now
        self.spans: list[Traces] = []
        self.traces: list[str] = []
        for n in range(30):
            self.visit(n)

    def visit(self, n: int) -> None:
        trace, at = TraceIdGenerator.trace_id(), self.start + timedelta(seconds=61 * n + 7)
        self.traces.append(trace)
        place = {"deployment.environment": "live" if n % 3 else "test", "k8s.cluster.name": f"c{n % 2}", "k8s.namespace.name": "shop"}
        ids = [TraceIdGenerator.span_id() for _ in range(7)]
        wrong = n % 5 == 0

        def span(i: int, parent: int | None, service: str, name: str, kind: TracesKind, after: int, took: int, failed: bool = False, **more: object) -> None:
            self.spans.append(
                Traces(
                    timestamp=at + timedelta(milliseconds=after), duration=timedelta(milliseconds=took), trace_id=trace, span_id=ids[i], parent_span_id="" if parent is None else ids[parent],
                    name=name, kind=kind, status_code=TracesStatusCode.STATUS_CODE_ERROR if failed else TracesStatusCode.STATUS_CODE_OK, status_message="it broke" if failed else "",
                    resources={"service.name": service, "host.name": f"h{n % 4}", **place}, **more,
                )
            )  # fmt: skip

        span(0, None, "web", "GET /cart", SERVER, 0, 900 + n, attributes={"http.request.method": "GET", "http.response.status_code": "200", "user.tier": "gold" if n % 2 else "free", "items": n, "cached": n % 4 == 0})
        span(1, 0, "web", "call cart", CLIENT, 10 + n, 800, attributes={"http.url": "http://cart:8080/items"})
        raised = [
            TracesEvent(name="exception", timestamp=at + timedelta(milliseconds=30 + i), attribute_map={"exception.type": kind, "exception.message": said, "exception.stacktrace": f"at line {n}", "exception.escaped": str(i == 0)})
            for i, (kind, said) in enumerate([("TimeoutError", "the bank is slow"), ("ValueError", f"no item {n % 3}")])
        ]
        span(2, 1, "cart", "items", SERVER, 20 + n, 700 + 3 * n, failed=wrong, events=[*(raised if wrong or n % 7 == 0 else []), TracesEvent(name="looked up", timestamp=at + timedelta(milliseconds=25), attribute_map={"rows": "3"})])
        span(3, 2, "cart", "SELECT items", CLIENT, 40 + n, 50 + n, attributes={"db.system": "postgresql", "db.name": "shop", "db.operation": "SELECT"})
        span(4, 2, "cart", "send order", PRODUCER, 100 + n, 5, attributes={"messaging.system": "kafka"})
        if n % 6:
            span(5, 2, "bank", "pay", SERVER, 200 - 9 * n, 300 + 7 * n, failed=n % 4 == 0, links=[TracesLink(self.traces[0], ids[0], TracesRefType.REF_TYPE_FOLLOWS_FROM)] if n else [])
        span(6, 0, "web", "render", INTERNAL, 850, 40)

    def ns(self) -> dict[str, str]:
        return {"start": str(int((self.start - timedelta(minutes=5)).timestamp()) * 10**9), "end": str(int(self.end.timestamp()) * 10**9)}


@pytest.fixture(name="shop")
def shop(insert_traces: Callable[[list[Traces]], None]) -> Shop:
    made = Shop()
    insert_traces(made.spans)
    return made
