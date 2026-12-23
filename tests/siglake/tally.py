#!/usr/bin/env python3
"""What the comparisons of a run came to: tally.py <directory of reports, a .jsonl for each suite> [--differ [word]] [--others]
--differ lists the calls that were answered differently, --others the differences of the calls that ask for no telemetry.
A refusal is a 501 with the code of this fork's own; every other difference is a difference."""

import collections
import json
import pathlib
import sys

REFUSAL = "siglake_unsupported"


def refused(l):
    error = l["other"].get("error") if isinstance(l.get("other"), dict) else None
    return not l["equal"] and l["differences"][0].startswith("status:") and isinstance(error, dict) and error.get("code") == REFUSAL


run = pathlib.Path(sys.argv[1])
lines = [json.loads(l) | {"suite": f.stem} for f in sorted(run.glob("*.jsonl")) for l in f.open()]
if "--others" in sys.argv:
    for l in lines:
        if not l["asks"] and not l["equal"]:
            print("==", l["test"], l["method"], l["path"], l["status"], "refused" if refused(l) else "")
            for d in l["differences"][:3]:
                print("     ", d[:400])
    sys.exit()
if "--differ" in sys.argv:
    word = sys.argv[sys.argv.index("--differ") + 1] if sys.argv[-1] != "--differ" else ""
    for l in lines:
        if l["asks"] and not l["equal"] and word in l["test"] + l["path"] and not refused(l):
            print("==", l["test"], l["method"], l["path"], l["status"], l["taint"])
            for d in l["differences"][:4]:
                print("     ", d[:900])
    sys.exit()
total = collections.Counter()
allowed = collections.Counter()
refusals = collections.Counter()
by = collections.defaultdict(collections.Counter)
for l in lines:
    if not l["asks"]:
        total["other calls"] += 1
        total["other calls refused"] += refused(l)
        total["other calls that differ"] += not l["equal"] and not refused(l)
        continue
    kind = "not carried" if l["taint"] else "equal" if l["equal"] else "refused" if refused(l) else "differ"
    total[kind] += 1
    by[l["test"].split("::")[0].removeprefix("integration/tests/").removesuffix(".py") if l["suite"].startswith("siglake") else l["suite"]][kind] += 1
    if kind == "equal":
        total["empty"] += bool(l.get("empty"))
        for a in l["allowed"]:
            allowed[a] += 1
    if kind == "refused":
        refusals[l["other"]["error"]["message"].split(": ", 1)[-1].split(" (")[0].split(": ")[0][:110]] += 1
print("suite".ljust(40), "equal refused differ not-carried")
for s, c in sorted(by.items()):
    print(s.ljust(40), str(c["equal"]).rjust(5), str(c["refused"]).rjust(7), str(c["differ"]).rjust(6), str(c["not carried"]).rjust(11))
compared = total["equal"] + total["refused"] + total["differ"]
print(f"telemetry calls: {compared} compared, {total['equal']} equal, {total['refused']} refused, {total['differ']} differ; {total['not carried']} of tests whose records OTLP does not carry")
print("of the equal ones empty on both sides:", total["empty"])
print("equal calls that needed an allowance:", dict(allowed))
for what, n in refusals.most_common():
    print(f"  refused {n}: {what}")
slow = sorted((l["other_ms"], l["ms"]) for l in lines if l["asks"] and l.get("other_ms"))
if slow:
    stock, other = (sorted(s[i] for s in slow) for i in (1, 0))
    for level, name in ((0.5, "median"), (0.95, "p95"), (1, "most")):
        at = int(level * (len(slow) - 1))
        print(f"ms, {name}: stock {stock[at]:.0f}, other {other[at]:.0f}")
    print(f"over 5 s: stock {sum(ms > 5000 for ms in stock)}, other {sum(ms > 5000 for ms in other)}")
print("other calls:", total["other calls"], "of which refused:", total["other calls refused"], "differ:", total["other calls that differ"])
apart = [l["evaluated_apart_ms"] for l in lines if l.get("evaluated_apart_ms")]
if apart:
    print("rules looked at by the two servers at most", max(apart), "ms apart, median", sorted(apart)[len(apart) // 2])
