"""Report fourth-target write timings for a Sustained query/transaction trace pair."""
import csv
import math
import sys
from collections import defaultdict
from query_trace import load


def percentile(values, fraction=.99):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] / 1e6


def profile(query_path, tx_path):
    rows, _ = load(query_path)
    build = [i for i, row in enumerate(rows) if row["phase"] == 1]
    if not build or build[-1] + 1001 >= len(rows):
        raise ValueError("Need at least 1,001 queries after a complete build")
    first = build[-1] + 1
    switch, stop = rows[first]["at"], rows[first + 1000]["at"]
    post = rows[first:first + 1000]
    slow = [r for r in rows[first:] if r["target"] == 3 and r["total"] > 50_000_000]
    print(query_path, "build/post/fourth post p99 ms",
          *(round(percentile([r["total"] for r in window]), 2) for window in
            (rows[build[0]:first], post, [r for r in post if r["target"] == 3])),
          "fourth post >50ms to end", len(slow), "last at seconds",
          round((slow[-1]["at"] - switch) / 1e9, 2) if slow else "-")
    groups = defaultdict(list)
    stages = ("setup", "read", "write", "advance", "finish")
    with open(tx_path, newline="") as src:
        for record in csv.DictReader(src):
            if record["projection"] != "srebuilt" or record["work"] != "live":
                continue
            r = {k: int(record[k]) for k in (*stages, "end", "listener", "duration",
                                             "events", "versions", "due", "batches")}
            if (r["setup"] + r["listener"] + r["advance"] + r["finish"] != r["duration"]
                    or min(r.values()) < 0 or r["read"] + r["write"] > r["listener"]):
                raise ValueError(record)
            size = r["batches"]
            if switch <= r["end"] < stop:
                groups["post"].append(r)
                if r["duration"] > 50_000_000:
                    groups["slow"].append(r)
            elif not switch - 10_000_000_000 <= r["end"] < switch:
                continue
            phase = "before" if r["end"] < switch else "after"
            groups[f"{size:03d} {phase} grouped={record['grouped']}"].append(r)
    print("sample n p99_ms means_ms", *stages, "mean_batches events versions due")
    for key, samples in sorted(groups.items()):
        if key not in ("post", "slow") and len(samples) < 5:
            continue
        def mean(k):
            return sum(r[k] for r in samples) / len(samples)
        print(key, len(samples), round(percentile([r["duration"] for r in samples]), 3),
              *(round(mean(k) / 1e6, 3) for k in stages),
              *(round(mean(k), 2) for k in ("batches", "events", "versions", "due")))


if __name__ == "__main__":
    profile(*sys.argv[1:])
