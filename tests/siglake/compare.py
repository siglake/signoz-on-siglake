"""Are two answers of SigNoz's API the same answer?

`compare(request, stock, other)` gives the differences and the allowances used. An allowance is a way in which two
right answers may differ; each is named, and counted by whoever keeps the report:

  id          a log record's id, and an exception's, is made at random by whichever store took it
  generated   an id or a name of a thing made through the API (a rule, a dashboard), different in each server
  version     what each server says its own version is
  ties        rows equal in what they are ordered by stand in another order
  tie-at-limit  a list cut at its limit holds other rows of the last place, equal in what they are ordered by
  results     the answers of several queries in another order (stock gives them in any, by the run)
  points      the points of a series in another order (stock gives those of a formula in any, by the run)
  alias       `__result_0` where the other says nothing: a formula's, in stock by the run
  float       two floats within 1e-9 of each other, relatively, and not equal
  percentile  a percentile within its bound (PERCENTILE), where ClickHouse's is of a sample or of a sketch; in what a rule has
              found, which does not say what it asked, within a millionth, to which Siglake's reader places one between two values
  expires     when a link made just now ends, within EXPIRES of each other
  took        times taken, rows and bytes read, and the like
  merged      in a table made of several queries' answers the columns grouped by name one of the queries, in stock any by the run
  words       a rejection that names two offenders, or a warning that names the keys of one name, has them in another
              order, in stock any by the run
  regexp      what an expression engine says of an expression that it cannot read, after SigNoz's own words for it
  cut         a list of names or values shorter than there are, where the question set a limit and no order
  no trace    the id of a span that has none: ClickHouse gives a text of zero bytes, Siglake an empty one
  statement   what a preview shows of a store's own SQL and of its estimates
  no order asked  the rows of a list, or the values of a dashboard's variable, for which the question asked no order stand in
              another
  level       the spans of one level of a flame graph in another order, in stock any by the run
  one of a group  what a group of pods, nodes or hosts is said to be beside its group's own names is one member's: of those
              whose newest point is of one time each store takes another
  missing parent  a span that was named as a parent and not sent is shown with the time and length of one of its children, in
              stock any by the run
  evaluated   when a rule was looked at: each server looks at its rules at times of its own, writes the last such time into
              the labels of an alert of no data, and makes the alert's fingerprint of its labels
"""

import csv
import json
import math
import re
from collections import Counter
from datetime import datetime, timedelta
from typing import Any

FLOAT = 1e-9
PLACED = 1e-6
PERCENTILE = 0.011  # a DDSketch's 1% and the rounding on top of it
SKETCH = 0.021  # an exponential histogram's percentile: stock reads it from a sketch that is off by 1% at most, the fork from the buckets, off by as much
TOOK = {"auth_token.last_observed_at.max.time", "auth_token.last_observed_at.max.time_unix", "rowsScanned", "bytesScanned", "durationMs", "createdAt", "updatedAt", "lastObservedAt"}
REGEXP = "regular expression does not compile: "
STATEMENT = {"db.statement.query", "db.statement.args", "estimate", "granules"}
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
WITHIN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
EXPIRES = timedelta(seconds=30)
EVALUATED = 120_000  # milliseconds: the tests' rules are looked at every minute at the most
GENERATED = re.compile(r"^([0-9a-z]{32}|eyJ[\w-]+\.[\w-]+\.[\w-]+|[0-9A-Za-z]{27}|[A-Za-z0-9+/_-]{40,}=*)$")  # a session's token, a KSUID, a key
SETS = (
    "/api/v1/fields/keys", "/api/v1/fields/values", "/api/v1/ai_observability/fields/", "/api/v2/metrics/", "/api/v1/services", "/api/v2/services", "/api/v1/service/top_level_operations", "/api/v1/dependency_graph", "/api/v1/traces/",
    "/api/v1/user/preferences", "/api/v1/org/preferences", "/api/v2/features",  # which stock gives in any order
)  # fmt: skip
SUFFIXED = re.compile(r"^(.+-)[0-9a-z]{8}$")  # a name that the server made of another
PERCENTILES = re.compile(r"/api/v\d/(services|service/.*|dependency_graph|trace-funnels/.*)$")  # answers with percentiles in them that nobody named
EXCEPTION_IDS = {"errorId", "nextErrorID", "prevErrorID"}


def is_number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _percentiles(request: Any) -> bool:
    text = json.dumps(request) if not isinstance(request, str) else request
    return bool(re.search(r"\bp(05|10|20|25|50|75|90|95|99|999)\b|quantile|percentile", text))


def made_up(a: str, b: str) -> bool:
    return bool((UUID.match(a) and UUID.match(b)) or (GENERATED.match(a) and GENERATED.match(b)))


def named_after_one(a: str, b: str) -> bool:
    of_a, of_b = SUFFIXED.match(a), SUFFIXED.match(b)
    return bool(of_a and of_b and of_a[1] == of_b[1])


def looked_at_last(a: dict, b: dict) -> bool:
    """Two alerts of no data, each with the time of its server's last look among its labels."""
    seen = [datetime.fromisoformat(label["value"]) for item in (a, b) for label in item.get("labels") or [] if isinstance(label, dict) and label.get("key", {}).get("name") == "lastSeen"]
    return len(seen) == 2 and abs(seen[0] - seen[1]) <= timedelta(milliseconds=EVALUATED)


def ends_together(a: Any, b: Any) -> bool:
    try:
        return a != b and abs(datetime.fromisoformat(a) - datetime.fromisoformat(b)) <= EXPIRES
    except (TypeError, ValueError):
        return False


def timeless(link: str) -> str:
    """A link into the logs or the traces of a rule's window, without the window."""
    return re.sub(r"\b\d{13,19}\b", "T", link)


def words(text: str) -> list[str]:
    return sorted(re.findall(r"[^\s\[\]]+", text))


class Comparison:
    def __init__(self, request: Any, path: str, asks: bool = True, known: dict[str, str] | None = None) -> None:
        self.asks, self.known = asks, known or {}
        self.differences: list[str] = []
        self.allowed: Counter = Counter()
        self.ids: dict[str, str] = {}
        self.apart = 0  # milliseconds between the two servers' looking at a rule, the most
        self.percentiles = _percentiles(request) or bool(PERCENTILES.match(path))
        self.sketches = "exp_hist" in json.dumps(request)  # the tests' exponential histograms, by their names
        self.path = path
        self.limits = _limits(request)
        self.orders = _orders(request)
        body = request.get("json") if isinstance(request, dict) else None
        body = body if isinstance(body, dict) else {}
        self.grouped = {by["name"] for by in body.get("groupBy") or []} if path.startswith("/api/v2/infra_monitoring/") else set()
        # What the page of exceptions is ordered by, by name.
        self.ordered = body.get("orderParam")
        self.unordered = path == "/api/v2/variables/query" and "order by" not in str(body.get("query")).lower()

    def differ(self, where: str, what: str) -> None:
        self.differences.append(f"{where}: {what}")

    def number(self, a: float, b: float) -> str | None:
        """The allowance under which two numbers are the same, '' for none needed, None where they are not."""
        if a == b or (isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b)):
            return ""
        most = max(abs(a), abs(b))
        if (isinstance(a, float) or isinstance(b, float)) and abs(a - b) <= FLOAT * most:
            return "float"
        if self.percentiles and abs(a - b) <= PERCENTILE * most:
            return "percentile"
        if self.percentiles and self.sketches and abs(a - b) <= SKETCH * most:
            return "sketch"
        return None

    def made(self, a: str, b: str) -> bool:
        """Two names made at random for one new thing; an answer about telemetry only repeats what is known."""
        return not self.asks and (made_up(a, b) or named_after_one(a, b) or (bool(WITHIN.search(a)) and WITHIN.sub("", a) == WITHIN.sub("", b)))

    def evaluated(self, key: str, a: Any, b: Any) -> bool:
        if (key == "unixMilli" or key in ("start", "end") and "/overall_status" in self.path) and is_number(a) and is_number(b):
            self.apart = max(self.apart, abs(a - b)) if abs(a - b) <= EVALUATED else self.apart
            return a != b and abs(a - b) <= EVALUATED
        return key.startswith("related") and key.endswith("Link") and isinstance(a, str) and isinstance(b, str) and a != b and timeless(a) == timeless(b)

    def same(self, a: Any, b: Any) -> bool:
        """Equal under the allowances, noting nothing: for rows put side by side."""
        trial = Comparison({}, self.path, self.asks, self.known)
        trial.percentiles, trial.sketches, trial.grouped = self.percentiles, self.sketches, self.grouped
        trial.values("", a, b)
        return not trial.differences

    def values(self, where: str, a: Any, b: Any) -> None:
        if is_number(a) and is_number(b):
            allowance = self.number(a, b)
            if allowance is None and "/history/" in self.path and where.endswith(".value") and abs(a - b) <= PLACED * max(abs(a), abs(b)):
                allowance = "percentile"
            if allowance is None:
                self.differ(where, f"{a!r} and {b!r}")
            elif allowance:
                self.allowed[allowance] += 1
        elif isinstance(a, dict) and isinstance(b, dict):
            if "/history" in self.path and looked_at_last(a, b):
                self.allowed["evaluated"] += 1

                def without(item):
                    return {k: v for k, v in item.items() if k not in ("fingerprint", "labels")} | {"labels": [label for label in item["labels"] if label["key"]["name"] != "lastSeen"]}

                a, b = without(a), without(b)
            for key in sorted(set(a) | set(b)):
                if key in STATEMENT and self.path.startswith("/api/v5/query_range/preview"):
                    # A preview of what a store is asked, in its own language, and what it says of reading for it.
                    if key == "db.statement.query" and not (a.get(key) and b.get(key)):
                        self.differ(f"{where}.{key}", "only one has a statement")
                    self.allowed["statement"] += 1
                elif key == "keys" and a.get("complete") is b.get("complete") is False and self.path.startswith(SETS) and set(a[key]) != set(b[key]) and sum(map(len, a[key].values())) == sum(map(len, b[key].values())):
                    # More names than were asked for: each store cuts its list where it likes.
                    self.allowed["cut"] += 1
                    for name in set(a[key]) & set(b[key]):
                        self.values(f"{where}.keys.{name}", a[key][name], b[key][name])
                elif key == "values" and a.get("complete") is b.get("complete") is False and self.path.startswith(SETS) and a[key] != b[key] and {k: len(v) for k, v in a[key].items()} == {k: len(v) for k, v in b[key].items()}:
                    self.allowed["cut"] += 1
                elif key == "alias" and {a.get(key), b.get(key)} == {"", "__result_0"}:
                    self.allowed["alias"] += 1
                elif key in TOOK:
                    if a.get(key) != b.get(key):
                        self.allowed["took"] += 1
                elif key == "expiresAt" and not self.asks and ends_together(a.get(key), b.get(key)):
                    self.allowed["expires"] += 1
                elif key == "version" and self.path == "/api/v1/version" and {type(a.get(key)), type(b.get(key))} == {str} and a[key] != b[key]:
                    self.allowed["version"] += 1
                elif key in EXCEPTION_IDS and a.get(key) and b.get(key) and a[key] != b[key] and made_up(a[key], b[key]) and self.known.get(a[key], b[key]) == b[key]:
                    self.ids[a[key]] = b[key]
                    self.allowed["id"] += 1
                elif "/history" in self.path and self.evaluated(key, a.get(key), b.get(key)):
                    self.allowed["evaluated"] += 1
                elif key == "queryName" and a.get("columnType") == b.get("columnType") == "group" and a.get(key) and b.get(key) and a[key] != b[key]:
                    self.allowed["merged"] += 1
                elif self.grouped and where.endswith(".meta") and key not in self.grouped and a.get(key) and b.get(key) and a[key] != b[key]:
                    self.allowed["one of a group"] += 1
                elif key not in a or key not in b:
                    self.differ(f"{where}.{key}", f"only {'stock' if key in a else 'the other'} has it: {json.dumps((a if key in a else b)[key])[:200]}")
                else:
                    self.values(f"{where}.{key}", a[key], b[key])
        elif isinstance(a, list) and isinstance(b, list):
            self.lists(where, a, b)
        elif isinstance(a, str) and isinstance(b, str) and a != b and self.known.get(a, b if self.made(a, b) else None) == b:
            self.allowed["generated"] += 1
        elif where.endswith((".error.message", "].message")) and a != b and isinstance(a, str) and isinstance(b, str) and words(a) == words(b):
            self.allowed["words"] += 1
        elif isinstance(a, str) and a and not a.strip("\0") and b == "":
            # A span without a trace: ClickHouse's column of a fixed width fills the empty text with zero bytes.
            self.allowed["no trace"] += 1
        elif where.endswith(".error.message") and isinstance(a, str) and isinstance(b, str) and a.startswith(REGEXP) and b.startswith(REGEXP):
            self.allowed["regexp"] += 1
        elif a != b or type(a) is not type(b):
            self.differ(where, f"{json.dumps(a)[:200]} and {json.dumps(b)[:200]}")

    def lists(self, where: str, a: list, b: list) -> None:
        if len(a) == len(b) and all(self.same(x, y) for x, y in zip(a, b)):
            for n, (x, y) in enumerate(zip(a, b)):
                self.values(f"{where}[{n}]", x, y)
            return
        if where.endswith(".results") and all(isinstance(x, dict) and "queryName" in x for x in a + b) and {x["queryName"] for x in a} == {x["queryName"] for x in b}:
            place = {x["queryName"]: x for x in b}
            for x in a:
                self.values(f"{where}[{x['queryName']}]", x, place[x["queryName"]])
            self.allowed["results"] += 1
        elif where.endswith(".rows"):
            self.rows(where, a, b)
        elif where.endswith((".series", ".predictedSeries", ".anomalyScores", ".distributions")):
            self.series(where, a, b)
        elif where.endswith(".values") and len(a) == len(b) and all(isinstance(x, dict) and "timestamp" in x for x in a + b):

            def at(point):
                return point["timestamp"]

            for n, (x, y) in enumerate(zip(sorted(a, key=at), sorted(b, key=at))):
                self.values(f"{where}[{n}]", x, y)
            self.allowed["points"] += 1
        elif where.endswith(".records") and self.matched(a, b)[1:] == ([], []) and self.same(_numbers(a), _numbers(b)):
            self.allowed["ties"] += 1
        elif where.endswith(".data") and all(isinstance(x, list) for x in a + b):
            self.table(where, a, b)
        elif (self.path.startswith(SETS) or (self.path.startswith("/api/v1/listErrors") and self.same(*([x.get(self.ordered) for x in side] for side in (a, b))))) and self.matched(a, b)[1:] == ([], []):
            self.allowed["ties"] += 1
        elif self.unordered and where.endswith(".variableValues") and self.matched(a, b)[1:] == ([], []):
            self.allowed["no order asked"] += 1
        elif self.path.endswith("/flamegraph") and self.matched(a, b)[1:] == ([], []):
            self.allowed["level"] += 1
        elif len(a) != len(b):
            self.differ(where, f"{len(a)} items and {len(b)}: {json.dumps(a)[:300]} and {json.dumps(b)[:300]}")
        else:
            for n, (x, y) in enumerate(zip(a, b)):
                self.values(f"{where}[{n}]", x, y)

    def matched(self, a: list, b: list) -> tuple[list, list, list]:
        """The pairs of equal items whatever their places, and what is left of each side."""
        exact: dict[str, list] = {}
        for y in b:
            exact.setdefault(json.dumps(y, sort_keys=True), []).append(y)
        pairs, near = [], []
        for x in a:
            held = exact.get(json.dumps(x, sort_keys=True))
            if held:
                pairs.append((x, held.pop()))
            else:
                near.append(x)
        left, only = [y for held in exact.values() for y in held], []
        for x in near:
            for n, y in enumerate(left):
                if self.same(x, y):
                    pairs.append((x, left.pop(n)))
                    break
            else:
                only.append(x)
        return pairs, only, left

    def series(self, where: str, a: list, b: list) -> None:
        def name(s):
            return json.dumps(sorted((label["key"]["name"], str(label["value"])) for label in s.get("labels") or []))

        by_a, by_b = {name(s): s for s in a}, {name(s): s for s in b}
        for labels in sorted(set(by_a) ^ set(by_b)):
            self.differ(where, f"only {'stock' if labels in by_a else 'the other'} has the series {labels}: {json.dumps(by_a.get(labels) or by_b.get(labels))[:300]}")
        for labels in by_a:
            if labels in by_b:
                self.values(f"{where}{labels}", by_a[labels], by_b[labels])
        if set(by_a) == set(by_b) and [name(s) for s in a] != [name(s) for s in b]:
            self.allowed["ties"] += 1

    def rows(self, where: str, a: list, b: list) -> None:
        """Rows of a list: a log's id is each store's own, and rows of one time come in any order."""
        spans = any("span_id" in (row.get("data") or {}) and "body" not in row["data"] for row in a + b)

        def bare(row):
            return row if spans else {**row, "data": {k: v for k, v in (row.get("data") or {}).items() if k != "id"}}

        for side in (a, b):
            ids = [row["data"]["id"] for row in side if isinstance((row.get("data") or {}).get("id"), str)]
            if ids and len(set(ids)) != len(ids):
                self.differ(where, "an id stands twice")
        bare_a, bare_b = [bare(r) for r in a], [bare(r) for r in b]
        for x, y in zip(a, b):
            if not spans and (x.get("data") or {}).get("id") and (y.get("data") or {}).get("id") and self.same(bare(x), bare(y)):
                self.ids[x["data"]["id"]] = y["data"]["id"]
                self.allowed["id"] += 1
        if len(a) == len(b) and all(self.same(x, y) for x, y in zip(bare_a, bare_b)):
            for n, (x, y) in enumerate(zip(bare_a, bare_b)):
                self.values(f"{where}[{n}]", x, y)
            return
        _, only_a, only_b = self.matched(bare_a, bare_b)
        self.leftovers(where, a, b, only_a, only_b, lambda r: r.get("timestamp"))
        if not only_a and not only_b:
            if not self.orders:
                self.allowed["no order asked"] += 1
            elif self.orders <= {"timestamp", "id"} and [r.get("timestamp") for r in a] != [r.get("timestamp") for r in b]:
                self.differ(where, f"the same rows in another order of time: {[r.get('timestamp') for r in a][:20]} and {[r.get('timestamp') for r in b][:20]}")
            else:
                self.allowed["ties"] += 1

    def table(self, where: str, a: list, b: list) -> None:
        _, only_a, only_b = self.matched(a, b)
        self.leftovers(where, a, b, only_a, only_b, lambda r: tuple(x for x in r if is_number(x)))
        if not only_a and not only_b:

            def numbers(rows):
                return [[x for x in row if is_number(x)] for row in rows]

            if self.same(numbers(a), numbers(b)):
                self.allowed["ties"] += 1
            else:
                self.differ(where, f"the same rows in another order: {json.dumps(a)[:300]} and {json.dumps(b)[:300]}")

    def leftovers(self, where: str, a: list, b: list, only_a: list, only_b: list, ordered_by: Any) -> None:
        if not only_a and not only_b:
            return
        if len(a) == len(b) and len(a) in self.limits and len(only_a) == len(only_b):
            last = {ordered_by(a[-1]), ordered_by(b[-1])}
            if len(last) == 1 and all(ordered_by(r) in last for r in only_a + only_b):
                self.allowed["tie-at-limit"] += len(only_a)
                return
        self.differ(where, f"{len(a)} rows and {len(b)}; {len(only_a)} only in stock {json.dumps(only_a)[:700]}; {len(only_b)} only in the other {json.dumps(only_b)[:700]}")


def _numbers(records: list) -> list:
    """What each record measures, in the order of the records: equal where records that measure the same change places."""
    return [{k: v for k, v in record.items() if is_number(v)} if isinstance(record, dict) else record for record in records]


def _limits(request: Any) -> set[int]:
    found = {100, 10000}  # what SigNoz takes where a list or a grouping says none
    if isinstance(request, dict):
        for key, held in request.items():
            if key == "limit" and isinstance(held, int):
                found.add(held)
            else:
                found |= _limits(held)
    elif isinstance(request, list):
        for held in request:
            found |= _limits(held)
    return found


def _orders(request: Any) -> set[str]:
    """The names a request orders by."""
    found = set()
    if isinstance(request, dict):
        for key, held in request.items():
            if key == "order" and isinstance(held, list):
                found |= {str((o.get("key") or {}).get("name")) for o in held if isinstance(o, dict)}
            else:
                found |= _orders(held)
    elif isinstance(request, list):
        for held in request:
            found |= _orders(held)
    return found


def _exported(body: Any) -> Any:
    """The rows of an export, which is lines of JSON or a CSV file, in the form in which a list's rows come."""
    if isinstance(body, dict) and "timestamp" in body:
        body = [body]
    if not isinstance(body, list) or not body:
        return body
    if all(isinstance(line, dict) for line in body):
        return {"rows": [{"timestamp": line.get("timestamp"), "data": line} for line in body]}
    if all(isinstance(line, str) for line in body):
        header, *lines = csv.reader("\n".join(body).splitlines(keepends=True))
        lines = [dict(zip(header, line)) for line in lines]
        return {"header": header, "rows": [{"timestamp": line.get("timestamp"), "data": line} for line in lines]}
    return body


def _tags(body: Any) -> Any:
    """A trace of the first page of traces: a span's attributes are two lists there, names and values, in any order."""
    if not isinstance(body, list):
        return body

    def pairs(row):
        return [*row[:7], sorted(zip(row[7], row[8])), *row[9:]]

    return [part | {"events": [pairs(row) for row in part["events"]]} if isinstance(part, dict) and part.get("events") else part for part in body]


UNREAD = "inside the JSON of a log's body"


def _unread(held: Comparison, body: Any) -> Any:
    """The fork's answer without its word that a name nobody knows was not looked for in the bodies, where stock looks."""
    if held.path.startswith("/api/v5/query_range/preview") and UNREAD in json.dumps(body):
        held.allowed["body not looked in"] += 1
        queries = {name: said | {"warnings": [w for w in said["warnings"] if UNREAD not in w]} for name, said in body["data"]["compositeQuery"].items()}
        return body | {"data": body["data"] | {"compositeQuery": queries}}
    try:
        warnings = body["data"]["warning"]["warnings"]
        kept = [w for w in warnings if UNREAD not in w["message"]]
    except (KeyError, TypeError):
        return body
    if len(kept) == len(warnings):
        return body
    held.allowed["body not looked in"] += 1
    return body | {"data": body["data"] | {"warning": body["data"]["warning"] | {"warnings": kept}}}


def _missing(held: Comparison, stock: Any, other: Any) -> Any:
    """The fork's waterfall with a parent that was not sent as stock shows it, where each shows one of its children's times."""
    try:
        here, there = stock["data"]["spans"], other["data"]["spans"]
    except (KeyError, TypeError):
        return other
    if not here or not there or not all(isinstance(span, dict) for span in here + there):
        return other

    def when(span):
        return {key: span.get(key) for key in ("time_unix", "duration_nano")}

    spans = list(there)
    for i, (a, b) in enumerate(zip(here, there)):
        if a.get("name") == b.get("name") == "Missing Span" and when(a) != when(b):
            children = [when(span) for span in there if span.get("parent_span_id") == b.get("span_id")]
            if when(a) in children and when(b) in children:
                spans[i] = b | when(a)
                held.allowed["missing parent"] += 1
    return other | {"data": other["data"] | {"spans": spans}}


def compare(path: str, request: Any, stock: tuple[int, Any], other: tuple[int, Any], asks: bool = True, known: dict[str, str] | None = None) -> Comparison:
    """Each answer is its status and its body, read as JSON where it is JSON."""
    held = Comparison(request, path, asks, known)
    if stock[0] != other[0]:
        held.differ("status", f"{stock[0]} and {other[0]}: {json.dumps(stock[1])[:400]} and {json.dumps(other[1])[:400]}")
    elif "/logs/livetail" in path and all(isinstance(side, list) and all(isinstance(row, dict) for row in side) for side in (stock[1], other[1])):
        held.orders = {"timestamp", "id"}
        held.values("", {"rows": stock[1]}, {"rows": other[1]})
    elif "/export_raw_data" in path:
        held.values("", _exported(stock[1]), _exported(other[1]))
    elif re.match(r"/api/v1/traces/[0-9a-f]+(\?|$)", path):
        held.values("", _tags(stock[1]), _tags(other[1]))
    else:
        held.values("", stock[1], _missing(held, stock[1], _unread(held, other[1])))
    return held
