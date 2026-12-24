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
    def series(v, x):
        return {"labels": [{"key": {"name": "s"}, "value": v}], "values": [{"timestamp": 1, "value": x}]}

    a, b = {"series": [series("a", 1), series("b", 2)]}, {"series": [series("b", 2), series("a", 1)]}
    assert held({}, a, b).differences == []
    assert held({}, a, {"series": [series("b", 2), series("a", 2)]}).differences
    assert held({}, a, {"series": [series("b", 2)]}).differences


def test_when_a_rule_was_looked_at():
    def at(ms):
        return {"items": [{"unixMilli": ms, "relatedLogsLink": f"q=x&startTime={ms}000000&endTime={ms}"}]}

    history = "/api/v2/rules/a/history/timeline"
    assert compare(history, {}, (200, at(1797965689191)), (200, at(1797965690000))).allowed == {"evaluated": 2}
    assert compare(history, {}, (200, at(1797965689191)), (200, at(1797965989191))).differences
    assert compare("/api/v5/query_range", {}, (200, at(1797965689191)), (200, at(1797965690000))).differences


def test_what_a_rule_found():
    def of(value):
        return {"items": [{"value": value}]}

    history = "/api/v2/rules/a/history/timeline"
    assert compare(history, {}, (200, of(1045000000)), (200, of(1044999900))).allowed == {"percentile": 1}
    assert compare(history, {}, (200, of(1045000000)), (200, of(1044990000))).differences


def test_an_alert_of_no_data():
    def at(seen, mark, name="till"):
        return {"items": [{"fingerprint": mark, "labels": [{"key": {"name": "lastSeen"}, "value": seen}, {"key": {"name": "alertname"}, "value": name}]}]}

    history = "/api/v2/rules/a/history/timeline"
    assert compare(history, {}, (200, at("2026-12-22 22:07:55", 1)), (200, at("2026-12-22 22:07:47", 2))).allowed == {"evaluated": 1}
    assert compare(history, {}, (200, at("2026-12-22 22:07:55", 1)), (200, at("2026-12-22 22:17:47", 2))).differences
    assert compare(history, {}, (200, at("2026-12-22 22:07:55", 1)), (200, at("2026-12-22 22:07:47", 2, "shop"))).differences


def test_records_that_measure_the_same():
    def records(*rows):
        return {"records": [{"hostName": name, "cpu": cpu} for name, cpu in rows]}

    assert held({}, records(("a", 1), ("b", 1)), records(("b", 1), ("a", 1))).allowed == {"ties": 1}
    assert held({}, records(("a", 2), ("b", 1)), records(("b", 1), ("a", 2))).differences


def test_an_export():
    export = "/api/v1/export_raw_data?format=csv"

    def lines(i, body):
        return ["timestamp,id,body", f'2,{i}1,"{body}, or so"', f"1,{i}2,y"]

    assert compare(export, {}, (200, lines("a", "x")), (200, lines("b", "x"))).allowed == {"id": 2}
    assert compare(export, {}, (200, lines("a", "x")), (200, lines("b", "z"))).differences

    def one(i, body):
        return {"timestamp": "1", "id": i, "body": body}

    assert compare(export, {}, (200, one("a", "x")), (200, one("b", "x"))).allowed == {"id": 1}
    assert compare(export, {}, (200, one("a", "x")), (200, [])).differences


def test_what_stock_says_in_any_order():
    def table(query, kind):
        return {"columns": [{"name": "service", "queryName": query, "columnType": kind}]}

    assert held({}, table("a", "group"), table("b", "group")).allowed == {"merged": 1}
    assert held({}, table("a", "aggregation"), table("b", "aggregation")).differences

    def said(text):
        return {"error": {"message": text}}

    assert held({}, said("10 for web and 12 for api"), said("12 for api and 10 for web")).differences == []
    assert held({}, said("10 for web"), said("11 for web")).differences

    def warned(*keys):
        return {"warnings": [{"message": f"Key `name` is ambiguous: [{' '.join(keys)}]. Say which"}]}

    assert held({}, warned("name=a", "name=b"), warned("name=b", "name=a")).allowed == {"words": 1}
    assert held({}, warned("name=a", "name=b"), warned("name=a")).differences


def test_a_level_and_a_member_of_a_group():
    def graph(*spans):
        return {"data": {"spans": [[{"spanId": "root"}], [{"spanId": s} for s in spans]]}}

    assert held({}, graph("a", "b"), graph("b", "a"), "/api/v3/traces/x/flamegraph").allowed == {"level": 1}
    assert held({}, graph("a", "b"), graph("b", "c"), "/api/v3/traces/x/flamegraph").differences

    def pods(space, node):
        return {"data": {"records": [{"cpu": 1, "meta": {"space": space, "node": node}}]}}

    asked = {"json": {"groupBy": [{"name": "space"}]}}
    path = "/api/v2/infra_monitoring/pods"
    assert held(asked, pods("s", "n1"), pods("s", "n2"), path).allowed == {"one of a group": 1}
    assert held(asked, pods("s", "n1"), pods("t", "n1"), path).differences
    assert held(asked, pods("s", "n1"), pods("s", ""), path).differences
    assert held({"json": {}}, pods("s", "n1"), pods("s", "n2"), path).differences


def test_live_tail_and_the_word_on_bodies():
    def said(*rows):
        return [{"timestamp": t, "data": {"body": b, "id": i}} for t, b, i in rows]

    path = "/api/v3/logs/livetail"
    assert held({}, said(("1", "x", "a1"), ("2", "y", "a2")), said(("1", "x", "b1"), ("2", "y", "b2")), path).allowed == {"id": 2}
    assert held({}, said(("1", "x", "a1"), ("2", "y", "a2")), said(("2", "y", "b2"), ("1", "x", "b1")), path).differences
    assert held({}, said(("1", "x", "a1")), ["event: error", "refused"], path).differences

    def warned(*texts):
        return {"data": {"warning": {"warnings": [{"message": text} for text in texts]}}}

    unread = "a name that nobody knows is not looked for inside the JSON of a log's body on Siglake"
    assert held({}, warned("no key"), warned("no key", unread)).allowed == {"body not looked in": 1}
    assert held({}, warned("no key"), warned("no", unread)).differences


def test_a_statement_is_each_stores_own():
    def shown(sql):
        return {"data": {"compositeQuery": {"A": {"statements": [{"db.statement.query": sql, "db.statement.args": [], "estimate": []}], "warnings": []}}}}

    path = "/api/v5/query_range/preview"
    assert held({}, shown("SELECT 1"), shown("select 2"), path).allowed == {"statement": 3}
    assert held({}, shown("SELECT 1"), shown(""), path).differences


def test_two_sketches():
    def asked(name):
        return {"json": {"metricName": name, "spaceAggregation": "p99"}}

    assert held(asked("exp_histogram"), {"v": 907.031}, {"v": 896.766}).allowed == {"sketch": 1}
    assert held(asked("exp_histogram"), {"v": 907.031}, {"v": 880.0}).differences
    assert held(asked("another"), {"v": 907.031}, {"v": 896.766}).differences


def test_a_span_without_a_trace():
    assert held({}, {"trace_id": "\0" * 32}, {"trace_id": ""}).allowed == {"no trace": 1}
    assert held({}, {"trace_id": "0" * 32}, {"trace_id": ""}).differences
    assert not held({}, {"trace_id": ""}, {"trace_id": ""}).allowed


def test_bodies_not_looked_in_are_told_of_in_a_preview():
    def said(*warnings):
        return {"data": {"compositeQuery": {"A": {"warnings": list(warnings)}}}}

    path = "/api/v5/query_range/preview"
    told = "a name that no record was found to have is not looked for inside the JSON of a log's body on Siglake"
    assert held({}, said("key `a` not found"), said("key `a` not found", told), path).allowed == {"body not looked in": 1}
    assert held({}, said("key `a` not found"), said("key `b` not found", told), path).differences


def test_a_parent_that_was_not_sent_has_a_childs_time():
    def trace(at, long, first=1):
        children = [{"span_id": "b", "parent_span_id": "a", "name": "x", "time_unix": first, "duration_nano": 5}, {"span_id": "c", "parent_span_id": "a", "name": "y", "time_unix": 2, "duration_nano": 3}]
        return {"data": {"spans": [{"span_id": "a", "parent_span_id": "", "name": "Missing Span", "time_unix": at, "duration_nano": long}, *children]}}

    path = "/api/v4/traces/1/waterfall"
    assert held({}, trace(1, 5), trace(2, 3), path).allowed == {"missing parent": 1}
    assert not held({}, trace(1, 5), trace(2, 3), path).differences
    assert not held({}, trace(1, 5), trace(1, 5), path).allowed
    assert held({}, trace(1, 5), trace(1, 3), path).differences
    assert held({}, trace(1, 5), trace(7, 3), path).differences
    assert held({}, trace(1, 5), trace(2, 3, first=7), path).differences


def test_a_list_cut_at_its_limit():
    def keys(complete, *names):
        return {"data": {"complete": complete, "keys": {n: [{"name": n}] for n in names}}}

    assert held({}, keys(False, "a", "b"), keys(False, "a", "c"), "/api/v1/fields/keys").allowed == {"cut": 1}
    assert held({}, keys(True, "a", "b"), keys(True, "a", "c"), "/api/v1/fields/keys").differences
    assert held({}, keys(False, "a", "b"), keys(False, "a"), "/api/v1/fields/keys").differences

    def values(complete, *found):
        return {"data": {"complete": complete, "values": {"stringValues": list(found)}}}

    assert held({}, values(False, "a"), values(False, "b"), "/api/v1/fields/values").allowed == {"cut": 1}
    assert held({}, values(True, "a"), values(True, "b"), "/api/v1/fields/values").differences


def test_what_a_server_makes_of_its_own() -> None:
    def made(name, ends):
        return (200, {"data": {"name": name, "expiresAt": ends}})

    here, there = made("alpha-copy-08gwnn52", "2026-12-24T21:03:36.991Z"), made("alpha-copy-mbsnxfm9", "2026-12-24T21:03:37.002Z")
    held = compare("/api/v2/dashboards/1/clone", {}, here, there, asks=False)
    assert not held.differences and held.allowed == {"generated": 1, "expires": 1}
    assert len(compare("/api/v2/dashboards/1/clone", {}, here, made("beta-copy-mbsnxfm9", "2026-12-24T21:23:37.002Z"), asks=False).differences) == 2
    assert len(compare("/api/v2/dashboards/1/clone", {}, here, there).differences) == 2
    assert compare("/api/v1/version", {}, (200, {"version": ""}), (200, {"version": "v1"}), asks=False).allowed == {"version": 1}
