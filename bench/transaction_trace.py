"""Run with the rebuild query CSV and one or more matching transaction CSVs.

Example: py bench/transaction_trace.py target/query-n1.csv target/tx-m0.csv target/tx-n1.csv
"""
import csv
import math
import sys
from collections import defaultdict
from query_trace import load


def summarize(queries, *paths):
    rows, _ = load(queries)
    build = [i for i, row in enumerate(rows) if row["phase"] == 1]
    if not build or build[-1] + 1001 >= len(rows):
        raise ValueError("Need a rebuild and 1,001 subsequent queries")
    start, switch, stop = (rows[i]["at"] for i in (build[0], build[-1] + 1, build[-1] + 1001))
    for path in paths:
        groups = defaultdict(list)
        with open(path, newline="") as src:
            for row in csv.DictReader(src):
                end = int(row["end"])
                if start <= end < stop:
                    key = ("build" if end < switch else "post", row["projection"], row["work"])
                    sample = int(row["duration"]), int(row["batches"])
                    groups[key + ("all",)].append(sample)
                    if key == ("post", "srebuilt", "live"):
                        # At eight batches commitTogether may use advanceGroup.
                        bucket = "1" if sample[1] == 1 else "2-7" if sample[1] < 8 else "8+"
                        groups[key + (bucket,)].append(sample)
        if not groups:
            raise ValueError(f"No transactions in window for {path}")
        print(path, "window projection work size count p99_ms mean_batches p99_batches over_50ms")
        for key, samples in sorted(groups.items()):
            duration, batches = zip(*samples)
            index = math.ceil(.99 * len(samples)) - 1
            print(*key, len(samples), f"{sorted(duration)[index]/1e6:.3f}",
                  f"{sum(batches)/len(samples):.2f}", sorted(batches)[index])


if __name__ == "__main__":
    summarize(*sys.argv[1:])
