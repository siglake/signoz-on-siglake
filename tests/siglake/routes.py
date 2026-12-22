"""Which of SigNoz's routes the comparisons of some runs asked, and which none did.

    python tests/siglake/routes.py <a run's directory of .jsonl files> ...

The routes are read from the source, so that a newer SigNoz's new ones show.
"""

import collections
import json
import pathlib
import re
import sys

PKG = pathlib.Path(__file__).resolve().parents[2] / "pkg"


def routes() -> dict[tuple[str, str], str]:
    """(method, template): the function that answers, or the file."""
    out = {}
    for path in sorted([*PKG.glob("query-service/app/**/*.go"), *PKG.glob("apiserver/**/*.go")]):
        if path.name.endswith("_test.go"):
            continue
        prefixes: dict[str, str] = {}
        text = path.read_text(errors="replace")
        for m in re.finditer(r'(\w+) := (\w+)\.PathPrefix\("([^"]+)"\)\.Subrouter\(\)|(\w+)\.Handle(?:Func)?\(\s*"([^"]*)"', text):
            if m[1]:
                prefixes[m[1]] = prefixes.get(m[2], "") + m[3]
                continue
            called = re.compile(r"\.Methods\(([^)]*)\)").search(text, m.end())
            answers = re.compile(r"Handlers\.[\w.]+|aH\.(?!Signoz)\w+|provider\.\w+\.\w+").search(text, m.end())
            for method in re.findall(r"Method(\w+)|\"([A-Z]+)\"", called[1] if called else ""):
                out[("".join(method).upper(), prefixes.get(m[4], "") + m[5])] = answers[0] if answers else path.name
    if len(out) < 100:
        raise RuntimeError(f"{len(out)} routes in the source under {PKG}: is it all there?")
    return out


def what(line: dict) -> str:
    if line["equal"]:
        return "equal"
    error = line["other"].get("error") if isinstance(line.get("other"), dict) else None
    return "refused" if isinstance(error, dict) and error.get("code") == "siglake_unsupported" else "differs"


def main() -> None:
    known = routes()
    # A route without a variable comes before one that it would be read as.
    patterns = [(method, template, re.compile(re.sub(r"\{[^}]+\}", "[^/]+", template) + r"/?(\?.*)?$")) for method, template in sorted(known, key=lambda r: (r[1].count("{"), r[1]))]
    asked: dict[tuple[str, str], collections.Counter] = collections.defaultdict(collections.Counter)
    for directory in sys.argv[1:]:
        for path in pathlib.Path(directory).glob("*.jsonl"):
            for text in path.open(encoding="utf-8"):
                line = json.loads(text)
                for method, template, pattern in patterns:
                    if method == line["method"].upper() and pattern.match(line["path"]):
                        asked[(method, template)][what(line)] += 1
                        break
                else:
                    asked[(line["method"], "not a route: " + line["path"].split("?")[0])]["asked"] += 1
    for route in sorted(known, key=lambda r: (r[1], r[0])):
        print(f"{'asked' if route in asked else 'NOT':5} {route[0]:6} {route[1]:80} {dict(asked[route]) if route in asked else known[route]}")
    for route in sorted(asked.keys() - known.keys()):
        print("?    ", *route, dict(asked[route]))


if __name__ == "__main__":
    main()
