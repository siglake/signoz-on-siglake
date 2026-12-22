"""Every route of the API, as the source has them, asked with nothing much: no route gives an error of the server's own
on Siglake where stock gives none, and none an empty answer where stock has something to say. What the routes say to a
whole question is the other tests' matter. The mirror holds each pair of answers together."""

import re

from siglake.routes import routes

# Asked elsewhere, or they end what the other calls stand on.
APART = {
    ("GET", "/api/v3/logs/livetail"),  # 07_live_tail.py
    ("DELETE", "/api/v2/sessions"),
}
NONE = "01980000-0000-7000-8000-000000000001"


def filled(template: str, shop) -> str:
    known = {"traceid": shop.traces[1], "spanid": next(s.span_id for s in shop.spans if s.trace_id == shop.traces[1]), "cloud_provider": "aws", "integrationid": "nginx", "version": "latest", "source": "traces", "key": "0", "name": "no_such_name"}
    return re.sub(r"\{(\w+)[^}]*\}", lambda m: known.get(m[1].lower(), NONE), template)


def test_every_route(ask, shop):
    window = {"start": int(shop.ns()["start"]) // 10**6, "end": int(shop.ns()["end"]) // 10**6}
    broken, count = [], 0
    for method, template in sorted(routes(), key=lambda r: (r[0] == "DELETE", r[1], r[0])):
        if (method, template) in APART:
            continue
        path = filled(template, shop)
        count += 1
        asked = [{}, {"params": {**window, "signal": "traces", "limit": 10}}] if method in ("GET", "DELETE") else [{"json": {}}, {"json": {**window, "limit": 10}}]
        for more in asked:
            status = ask(method, path, **more).status_code
            if status == 401:
                broken.append(f"{method} {template} let nobody in: what comes after it proves nothing")
    assert not broken, broken
    print(f"{count} routes asked")
