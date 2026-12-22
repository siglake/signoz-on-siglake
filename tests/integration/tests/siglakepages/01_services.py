from http import HTTPStatus

import pytest

LIVE = [{"key": "deployment.environment", "tagType": "ResourceAttribute", "stringValues": ["live"], "operator": "In"}]
NOT_LIVE = [LIVE[0] | {"operator": "NotIn"}]


@pytest.mark.parametrize("version", ["v1", "v2"])
@pytest.mark.parametrize("tags", [[], LIVE, NOT_LIVE])
def test_services(ask, shop, version, tags):
    response = ask("POST", f"/api/{version}/services", json=shop.ns() | {"tags": tags})
    assert response.status_code == HTTPStatus.OK, response.text
    found = response.json()
    assert {s["serviceName"] for s in (found["data"] if version == "v2" else found)} == {"web", "cart", "bank"}


@pytest.mark.parametrize("path", ["/api/v1/service/top_operations", "/api/v2/service/top_operations", "/api/v2/service/entry_point_operations"])
@pytest.mark.parametrize("service", ["web", "cart"])
def test_operations(ask, shop, path, service):
    response = ask("POST", path, json=shop.ns() | {"service": service, "limit": 10, "tags": LIVE})
    assert response.status_code == HTTPStatus.OK, response.text
    assert response.json()


def test_service_names(ask, shop):
    response = ask("GET", "/api/v1/services/list")
    assert response.status_code == HTTPStatus.OK and set(response.json()) >= {"web", "cart", "bank"}, response.text
    for service in ("", "cart"):
        response = ask("POST", "/api/v1/service/top_level_operations", json=shop.ns() | {"service": service})
        assert response.status_code == HTTPStatus.OK and "cart" in response.json(), response.text


@pytest.mark.parametrize("tags", [[], LIVE, NOT_LIVE, [LIVE[0] | {"key": "k8s.cluster.name", "stringValues": ["c1", "c2"]}], [LIVE[0] | {"key": "host.name"}]])
def test_service_map(ask, shop, tags):
    response = ask("POST", "/api/v1/dependency_graph", json=shop.ns() | {"tags": tags})
    assert response.status_code == HTTPStatus.OK, response.text
    assert {(e["parent"], e["child"]) for e in response.json()} == {("web", "cart"), ("cart", "bank"), ("cart", "postgresql"), ("cart", "kafka")}


@pytest.mark.parametrize("service", ["", "cart"])
def test_usage(ask, shop, service):
    response = ask("GET", "/api/v1/usage", params=shop.ns() | {"step": 3600, "service": service})
    assert response.status_code == HTTPStatus.OK, response.text
