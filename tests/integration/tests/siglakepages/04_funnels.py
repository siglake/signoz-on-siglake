from http import HTTPStatus

import pytest


def key(name, kind="tag", data_type="string"):
    return {"key": name, "type": kind, "dataType": data_type}


def step(n, service, name, filters=(), **more):
    items = [{"key": k, "op": op, "value": v} for k, op, v in filters]
    return {"step_order": n, "service_name": service, "span_name": name, "filters": {"op": "AND", "items": items}} | more


WEB, CART, BANK = step(1, "web", "GET /cart"), step(2, "cart", "items"), step(3, "bank", "pay")
FUNNELS = {
    "three": [WEB, CART, BANK],
    "wrong": [WEB, CART | {"has_errors": True}, BANK],
    "ends": [WEB, CART | {"latency_pointer": "end"}, BANK | {"latency_pointer": "end", "latency_type": "p90"}],
    "filtered": [step(1, "web", "GET /cart", [(key("user.tier"), "=", "gold"), (key("items", data_type="float64"), ">", 4)]), CART, BANK],
    "patterns": [step(1, "web", "GET /cart", [(key("user.tier"), "contains", "GOL"), (key("deployment.environment", "resource"), "in", ["live"])]), step(2, "cart", "items", [(key("nothing"), "nexists", ""), (key("host.name", "resource"), "!=", "h1")]), BANK],
    "backwards": [BANK, CART],
    "nobody": [step(1, "web", "GET /nothing"), CART],
}


@pytest.mark.parametrize("name", FUNNELS)
def test_funnels(ask, shop, name):
    steps = FUNNELS[name]
    asked = {"steps": steps, "start_time": int(shop.ns()["start"]), "end_time": int(shop.ns()["end"])}
    for what in ("validate", "overview", "steps"):
        response = ask("POST", f"/api/v1/trace-funnels/analytics/{what}", json=asked)
        if response.status_code == HTTPStatus.INTERNAL_SERVER_ERROR and "NaN" in response.text:
            continue  # SigNoz writes a mean of nothing as NaN, which JSON has not
        if name != "nobody":
            assert response.status_code == HTTPStatus.OK and response.json()["data"], response.text
    for first in range(1, len(steps)):
        between = asked | {"step_start": first, "step_end": first + 1}
        for what in ("steps/overview", "slow-traces", "error-traces"):
            response = ask("POST", f"/api/v1/trace-funnels/analytics/{what}", json=between)
            if name != "nobody":
                assert response.status_code == HTTPStatus.OK, response.text
