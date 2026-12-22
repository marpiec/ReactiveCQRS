"""Compare Sustained query traces. Times in the input are nanoseconds.

py bench/query_trace.py target/query-a0.csv target/query-b1.csv
Pass the control first. Both runs must use the same workload and duration.
An optional third argument skips the first N scheduled queries of the build.
"""
import csv
import math
import sys
from collections import Counter


def load(path):
    with open(path, newline="") as src:
        rows = [dict((k, int(v)) for k, v in row.items()) for row in csv.DictReader(src)]
    if not rows:
        raise ValueError(f"{path} contains no queries")
    rows.sort(key=lambda r: r["at"])
    columns = list(rows[0])
    stages = columns[3:columns.index("total")]
    for r in rows:
        if min(r[k] for k in stages) < 0 or sum(r[k] for k in stages) != r["total"]:
            raise ValueError(f"{path} invalid trace {r}")
        if "priorOther" in r:
            r["outside"] = r["mailbox"] - r["priorQueries"] - r["priorFlushes"] - r["priorOther"]
            if r["outside"] < 0:
                raise ValueError(f"{path} overlapping actor turns {r}")
    return rows, stages


def report(label, rows, stages):
    if not rows:
        return
    ordered = sorted(rows, key=lambda r: r["total"])
    tail = ordered[-math.ceil(len(rows) / 100):]
    dominant = Counter(max(stages, key=r.get) for r in tail)
    def ms(ns):
        return ns / 1e6
    percentiles = [ms(ordered[math.ceil(p * len(rows) / 100) - 1]["total"]) for p in (50, 95, 99, 100)]
    print(label, len(rows), "p50/p95/p99/max ms", " ".join(f"{p:.3f}" for p in percentiles))
    print("  slowest 1% mean ms", *(f"{k}={ms(sum(r[k] for r in tail)/len(tail)):.3f}" for k in stages))
    print("  largest stage counts", dict(dominant), "over 50ms", sum(r["total"] > 50_000_000 for r in rows))
    if "outside" in rows[0]:
        print("  mailbox breakdown ms", *(f"{k}={ms(sum(r[k] for r in tail)/len(tail)):.3f}"
              for k in ("priorQueries", "priorFlushes", "priorOther", "outside")))


def compare(control, treatment, skip_queries="0"):
    a, stages = load(control)
    b, other = load(treatment)
    if stages != other or len(a) != len(b) or any(r["phase"] for r in a):
        raise ValueError("Expected matched control and rebuild runs")
    if any(x["target"] != y["target"] for x, y in zip(a, b)):
        raise ValueError("Unmatched target order")
    build = [i for i, r in enumerate(b) if r["phase"] == 1]
    if not build or build[-1] == len(b) - 1:
        raise ValueError("Expected a complete build within the load interval")
    indices = build[int(skip_queries):]
    if not indices:
        raise ValueError("No build samples remain")
    print(control, treatment, "matched query indices", indices[0], indices[-1])
    for name, run in (("control", a), ("rebuild", b)):
        window = [run[i] for i in indices]
        report(name + " all", window, stages)
        report(name + " fourth", [r for r in window if r["target"] == 3], stages)
        report(name + " others", [r for r in window if r["target"] != 3], stages)
        for target in sorted({r["target"] for r in window} - {3}):
            report(f"{name} target {target}", [r for r in window if r["target"] == target], stages)
        # Match by ordinal even when the sender is catching up. Include retirement.
        post = run[build[-1] + 1:build[-1] + 1001]
        report(name + " post", post, stages)
        report(name + " post fourth", [r for r in post if r["target"] == 3], stages)


if __name__ == "__main__":
    compare(*sys.argv[1:])
