"""The live tail of the logs, which goes on till it is closed, and the records around one of a list."""

import itertools
import json
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures.logs import Logs


def said(n: int, at: datetime) -> Logs:
    return Logs(timestamp=at, resources={"service.name": "web" if n % 2 else "cart", "host.name": f"h{n % 3}"}, attributes={"n": n, "way": "in" if n % 3 else "out"}, body=f"visit {n}", severity_text="ERROR" if n % 4 == 0 else "INFO")


@pytest.mark.parametrize("text, among", [("", lambda n: True), ("service.name = 'web' AND n >= 2", lambda n: n % 2 and n >= 2), ("body CONTAINS 'visit' AND NOT way = 'out'", lambda n: n % 3)])
def test_live_tail(ask, insert_logs, text, among):
    now = datetime.now(tz=UTC)
    tail = ask("GET", "/api/v3/logs/livetail", params={"start": int((now - timedelta(minutes=1)).timestamp() * 1000), "filter": text}, stream=True)
    assert tail.status_code == HTTPStatus.OK
    told = (json.loads(line.removeprefix(b"data: ")) for line in tail.iter_lines() if line)
    try:
        for first in (0, 6, 12):  # each lot comes while the tail is open
            insert_logs([said(n, now + timedelta(milliseconds=200 * n)) for n in range(first, first + 6)])
            wanted = [f"visit {n}" for n in range(first, first + 6) if among(n)]
            assert [row["data"]["body"] for row in itertools.islice(told, len(wanted))] == wanted
    finally:
        tail.close()


def test_what_is_around_a_record(ask, insert_logs):
    now = datetime.now(tz=UTC).replace(microsecond=0) - timedelta(minutes=2)
    insert_logs([said(n, now - timedelta(seconds=n)) for n in range(40)])
    window = {"start": int((now - timedelta(minutes=10)).timestamp() * 1000), "end": int((now + timedelta(minutes=1)).timestamp() * 1000)}

    def rows(text: str, way: str) -> list[dict]:
        order = [{"key": {"name": name}, "direction": way} for name in ("timestamp", "id")]
        spec = {"name": "A", "signal": "logs", "filter": {"expression": text}, "limit": 10, "order": order}
        response = ask("POST", "/api/v5/query_range", json={**window, "requestType": "raw", "compositeQuery": {"queries": [{"type": "builder_query", "spec": spec}]}})
        assert response.status_code == HTTPStatus.OK, response.text
        return response.json()["data"]["data"]["results"][0]["rows"]

    middle = next(row["data"] for row in rows("body = 'visit 20'", "desc"))
    around = "service.name = 'cart' AND host.name EXISTS AND id %s '" + middle["id"] + "'"
    assert [row["data"]["body"] for row in rows(around % "<", "desc")] == [f"visit {n}" for n in range(22, 40, 2)]
    assert [row["data"]["body"] for row in rows(around % ">", "asc")] == [f"visit {n}" for n in range(18, -1, -2)]
