"""Summarize replay bursts in Sustained CSVs at 100 queries/s.

py -B bench/replay_windows.py target/query-baseA1.csv target/query-pageA1.csv
"""
import sys

from query_trace import load


def p99(rows):
    if not rows:
        return "-"
    return f"{sorted(r['total'] for r in rows)[-(len(rows) // 100 + 1)] / 1e6:.2f}"


def worst_burst(build):
    """Count queries above 10 ms in the worst 100 consecutive dispatches."""
    if len(build) < 100:
        return "-", "-"
    slow = [r["total"] > 10_000_000 for r in build]
    count = peak = sum(slow[:100])
    start = 0
    for end in range(100, len(slow)):
        count += slow[end] - slow[end - 100]
        if count > peak:
            peak, start = count, end - 99
    return peak, start if peak else "-"


def summarize(path):
    rows, _ = load(path)
    indices = [i for i, r in enumerate(rows) if r["phase"] == 1]
    if not indices or indices[-1] + 1 == len(rows):
        raise ValueError(f"{path}: incomplete or missing build")
    begin, end = indices[0], indices[-1] + 1
    if len(indices) != end - begin:
        raise ValueError(f"{path}: interrupted build window")
    build = rows[begin:end]
    post = rows[end:end + 1000]
    windows = (rows[max(0, begin - 1000):begin], build, build[:100], build[100:], post)
    print(path, len(build), *(p99(w) for w in windows),
          sum(r["total"] > 10_000_000 for r in build[:100]),
          sum(r["total"] > 10_000_000 for r in build),
          sum(r["target"] == 3 and r["total"] > 50_000_000 for r in rows[end:]), *worst_burst(build))


if __name__ == "__main__":
    print("path build_count p99_ms_pre1000 build first100 rest post1000 first_gt10 build_gt10 fourth_post_gt50 peak100_gt10 peak_start_index")
    for filename in sys.argv[1:]:
        summarize(filename)
