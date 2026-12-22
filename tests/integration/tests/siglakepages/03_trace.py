from http import HTTPStatus


def test_a_trace_by_its_id(ask, shop):
    for trace in (shop.traces[0], shop.traces[7]):
        response = ask("GET", f"/api/v1/traces/{trace}")
        assert response.status_code == HTTPStatus.OK, response.text
        assert len(response.json()[0]["events"]) in (6, 7)
    response = ask("GET", "/api/v1/traces/00000000000000000000000000000001")
    assert response.status_code == HTTPStatus.OK and response.json()[0]["events"] == []


def test_a_trace_cut(ask, shop):
    root = next(s for s in shop.spans if s.trace_id == shop.traces[7] and not s.parent_span_id)
    response = ask("GET", f"/api/v1/traces/{shop.traces[7]}", params={"spanId": root.span_id, "levelUp": 1, "levelDown": 2, "spanRenderLimit": 3})
    assert response.status_code == HTTPStatus.OK, response.text
