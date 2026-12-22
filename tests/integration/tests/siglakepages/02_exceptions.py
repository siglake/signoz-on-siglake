from datetime import datetime
from http import HTTPStatus

import pytest

HOST = [{"key": "host.name", "tagType": "ResourceAttribute", "stringValues": ["h0", "h3"], "operator": "In"}]


@pytest.mark.parametrize("order", [None, ("exceptionType", "ascending"), ("exceptionCount", "descending"), ("lastSeen", "descending"), ("firstSeen", "ascending"), ("serviceName", "descending")])
@pytest.mark.parametrize("more", [{}, {"serviceName": "CAR"}, {"exceptionType": "timeout"}, {"tags": HOST}, {"tags": [HOST[0] | {"operator": "NotIn"}]}, {"tags": [HOST[0] | {"operator": "Contains", "stringValues": ["H1"]}]}])
def test_exceptions(ask, shop, order, more):
    asked = shop.ns() | {"limit": 10, "offset": 0} | more
    if order:
        asked |= {"orderParam": order[0], "order": order[1]}
    response = ask("POST", "/api/v1/listErrors", json=asked)
    assert response.status_code == HTTPStatus.OK and response.json(), response.text
    counted = ask("POST", "/api/v1/countErrors", json=asked)
    assert counted.status_code == HTTPStatus.OK and counted.json() == len(response.json()), counted.text


def test_no_exceptions(ask, shop):
    asked = shop.ns() | {"limit": 10, "serviceName": "nobody"}
    assert ask("POST", "/api/v1/listErrors", json=asked).status_code == HTTPStatus.OK
    assert ask("POST", "/api/v1/countErrors", json=asked).json() == 0


def ns(text: str) -> str:
    whole, _, part = text.rstrip("Z").partition(".")
    return str(int(datetime.fromisoformat(whole + "+00:00").timestamp()) * 10**9 + int(part.ljust(9, "0") or 0))


def test_one_exception(ask, shop):
    groups = ask("POST", "/api/v1/listErrors", json=shop.ns() | {"limit": 10, "orderParam": "exceptionCount", "order": "descending"}).json()
    for group in groups[:3]:
        for seen in ("lastSeen", "firstSeen"):
            at = {"groupID": group["groupID"], "timestamp": ns(group[seen])}
            first = ask("GET", "/api/v1/errorFromGroupID", params=at)
            assert first.status_code == HTTPStatus.OK, first.text
            one = at | {"errorID": first.json()["errorId"]}
            again = ask("GET", "/api/v1/errorFromErrorID", params=one)
            assert again.status_code == HTTPStatus.OK and again.json() == first.json(), again.text
            beside = ask("GET", "/api/v1/nextPrevErrorIDs", params=one)
            assert beside.status_code == HTTPStatus.OK, beside.text
    missing = {"groupID": groups[0]["groupID"], "timestamp": "1000000000000000000"}
    assert ask("GET", "/api/v1/errorFromGroupID", params=missing).status_code == HTTPStatus.NOT_FOUND
