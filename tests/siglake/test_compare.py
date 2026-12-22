"""The comparer's own tests: `python -m pytest siglake/test_compare.py -o python_files=test_*.py`."""

from siglake.compare import compare


def raw(*rows, limit=100, order="timestamp"):
    asked = {"json": {"compositeQuery": {"queries": [{"spec": {"limit": limit, "order": [{"key": {"name": order}}]}}]}}}
    return asked, {"data": {"data": {"results": [{"rows": [{"timestamp": t, "data": {"body": b, "id": i}} for t, b, i in rows]}]}}}


def held(asked, a, b, path="/api/v5/query_range"):
    return compare(path, asked, (200, a), (200, b))


def test_the_same_but_for_ids():
    asked, a = raw(("2", "x", "a1"), ("1", "y", "a2"))
    _, b = raw(("2", "x", "b1"), ("1", "y", "b2"))
    found = held(asked, a, b)
    assert found.differences == [] and found.allowed == {"id": 2} and found.ids == {"a1": "b1", "a2": "b2"}


def test_ties_may_change_places_and_times_may_not():
    asked, a = raw(("1", "x", "a1"), ("1", "y", "a2"))
    _, b = raw(("1", "y", "b1"), ("1", "x", "b2"))
    assert held(asked, a, b).differences == [] and held(asked, a, b).allowed["ties"] == 1
    asked, a = raw(("2", "x", "a1"), ("1", "y", "a2"))
    _, b = raw(("1", "y", "b1"), ("2", "x", "b2"))
    assert held(asked, a, b).differences


def test_another_row():
    asked, a = raw(("2", "x", "a1"), ("1", "y", "a2"))
    _, b = raw(("2", "x", "b1"), ("1", "z", "b2"))
    assert held(asked, a, b).differences
    # At the limit the last place is anybody's of its time, and only of its time.
    asked, a = raw(("2", "x", "a1"), ("1", "y", "a2"), limit=2)
    assert held(asked, a, b).allowed["tie-at-limit"] == 1
    _, b = raw(("2", "w", "b1"), ("1", "y", "b2"))
    assert held(asked, a, b).differences


def test_an_id_twice():
    asked, a = raw(("2", "x", "a1"), ("1", "y", "a2"))
    _, b = raw(("2", "x", "b1"), ("1", "y", "b1"))
    assert held(asked, a, b).differences


def test_numbers():
    asked = {"json": {"expression": "sum(x)"}}
    assert held(asked, {"v": 1.0}, {"v": 1.0 + 1e-12}).allowed == {"float": 1}
    assert held(asked, {"v": 100.0}, {"v": 100.5}).differences
    assert held(asked, {"v": 5}, {"v": 6}).differences
    assert held({"json": {"expression": "p99(x)"}}, {"v": 100.0}, {"v": 100.5}).allowed == {"percentile": 1}
    assert held({"json": {"expression": "p99(x)"}}, {"v": 100.0}, {"v": 102.0}).differences


def test_ids_in_an_answer_about_telemetry_are_no_allowance():
    a, b = {"trace_id": "0" * 31 + "1"}, {"trace_id": "0" * 31 + "2"}
    assert held({}, a, b).differences
    assert compare("/api/v1/user", {}, (200, a), (200, b), asks=False).differences == []


def test_missing():
    assert held({}, {"a": 1, "b": 2}, {"a": 1}).differences
    assert held({}, {"a": None}, {"a": 0}).differences
    assert compare("/", {}, (200, {}), (501, {})).differences


def test_series_by_their_labels():
    series = lambda v, x: {"labels": [{"key": {"name": "s"}, "value": v}], "values": [{"timestamp": 1, "value": x}]}
    a, b = {"series": [series("a", 1), series("b", 2)]}, {"series": [series("b", 2), series("a", 1)]}
    assert held({}, a, b).differences == []
    assert held({}, a, {"series": [series("b", 2), series("a", 2)]}).differences
    assert held({}, a, {"series": [series("b", 2)]}).differences


def test_when_a_rule_was_looked_at():
    at = lambda ms: {"items": [{"unixMilli": ms, "relatedLogsLink": f"q=x&startTime={ms}000000&endTime={ms}"}]}
    history = "/api/v2/rules/a/history/timeline"
    assert compare(history, {}, (200, at(1797965689191)), (200, at(1797965690000))).allowed == {"evaluated": 2}
    assert compare(history, {}, (200, at(1797965689191)), (200, at(1797965989191))).differences
    assert compare("/api/v5/query_range", {}, (200, at(1797965689191)), (200, at(1797965690000))).differences


def test_records_that_measure_the_same():
    records = lambda *rows: {"records": [{"hostName": name, "cpu": cpu} for name, cpu in rows]}
    assert held({}, records(("a", 1), ("b", 1)), records(("b", 1), ("a", 1))).allowed == {"ties": 1}
    assert held({}, records(("a", 2), ("b", 1)), records(("b", 1), ("a", 2))).differences


def test_an_export():
    export = "/api/v1/export_raw_data?format=csv"
    lines = lambda i, body: ["timestamp,id,body", f'2,{i}1,"{body}, or so"', f"1,{i}2,y"]
    assert compare(export, {}, (200, lines("a", "x")), (200, lines("b", "x"))).allowed == {"id": 2}
    assert compare(export, {}, (200, lines("a", "x")), (200, lines("b", "z"))).differences
    one = lambda i, body: {"timestamp": "1", "id": i, "body": body}
    assert compare(export, {}, (200, one("a", "x")), (200, one("b", "x"))).allowed == {"id": 1}
    assert compare(export, {}, (200, one("a", "x")), (200, [])).differences


def test_what_stock_says_in_any_order():
    table = lambda query, kind: {"columns": [{"name": "service", "queryName": query, "columnType": kind}]}
    assert held({}, table("a", "group"), table("b", "group")).allowed == {"merged": 1}
    assert held({}, table("a", "aggregation"), table("b", "aggregation")).differences
    said = lambda text: {"error": {"message": text}}
    assert held({}, said("10 for web and 12 for api"), said("12 for api and 10 for web")).differences == []
    assert held({}, said("10 for web"), said("11 for web")).differences
