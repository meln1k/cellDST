#!/usr/bin/env python3
"""Print compare.py results as Markdown tables, averaged over rounds.

Usage: report.py <results.jsonl>...

Each workload has its own unit:
  churn  what one short-lived cell costs over its whole life: its writes,
         its eviction and its return write. Only workload requests count
         (cells/, log/, wake/); fleet bookkeeping is the idle table's.
  hot    workload requests per 1,000 writes to one hot cell.
  idle   every request a fleet with no traffic makes, over a 30-day month.
"""

import json
import sys
from collections import defaultdict

from count import cost

MONTH_S = 30 * 86400


def priced(windows, scope, scale):
    """Class A, Class B, R2 and S3 dollars of windows' scope, times scale."""
    a = sum(w[scope]["class_a"] for w in windows)
    b = sum(w[scope]["class_b"] for w in windows)
    usd = cost({"class_a": a, "class_b": b})
    return [a * scale, b * scale, usd["r2"] * scale, usd["s3"] * scale]


def churn_row(r):
    """Per cell; dollars per million cells."""
    a, b, r2, s3 = priced(r["windows"].values(), "workload", 1 / r["cells"])
    lat = r["latency"]
    return [a, b, r2 * 1e6, s3 * 1e6,
            lat["warm"]["p50_ms"], lat["cold"]["p50_ms"], lat["return"]["p50_ms"]]


def hot_row(r):
    """Per 1,000 writes; dollars per million writes."""
    a, b, r2, s3 = priced(r["windows"].values(), "workload", 1 / r["writes"])
    lat = r["latency"]["write"]
    return [a * 1e3, b * 1e3, r2 * 1e6, s3 * 1e6, lat["p50_ms"], lat["p95_ms"]]


def idle_row(r):
    """Per 30-day month, from every request of the window."""
    return priced(r["windows"].values(), "all", MONTH_S / r["seconds"])


TABLES = {
    "churn": (["Class A / cell", "Class B / cell", "R2 $ / 1M cells", "S3 $ / 1M cells",
               "warm p50 ms", "cold p50 ms", "return p50 ms"],
              churn_row, ["{:.2f}", "{:.2f}", "{:.2f}", "{:.2f}", "{:.0f}", "{:.0f}", "{:.0f}"]),
    "hot": (["Class A / 1k writes", "Class B / 1k writes", "R2 $ / 1M writes",
             "S3 $ / 1M writes", "p50 ms", "p95 ms"],
            hot_row, ["{:.0f}", "{:.0f}", "{:.2f}", "{:.2f}", "{:.0f}", "{:.0f}"]),
    "idle": (["Class A / month", "Class B / month", "R2 $ / month", "S3 $ / month"],
             idle_row, ["{:,.0f}", "{:,.0f}", "{:.2f}", "{:.2f}"]),
}


def tables(results):
    """Markdown per scenario: one row per build, node count and posture."""
    groups = defaultdict(list)
    for r in results:
        groups[(r["scenario"], r["label"], r["nodes"], r["durability"])].append(r)
    out = []
    for scenario, (headers, row, formats) in TABLES.items():
        keys = sorted(k for k in groups if k[0] == scenario)
        if not keys:
            continue
        out += [f"### {scenario}", "",
                "| build | nodes | posture | rounds | " + " | ".join(headers) + " |",
                "| --- " * (4 + len(headers)) + "|"]
        for key in keys:
            rows = [row(r) for r in groups[key]]
            means = [sum(col) / len(col) for col in zip(*rows)]
            cells = [fmt.format(v) for fmt, v in zip(formats, means)]
            out.append(f"| {key[1]} | {key[2]} | {key[3]} | {len(rows)} | "
                       + " | ".join(cells) + " |")
        out.append("")
    return "\n".join(out)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("usage: report.py <results.jsonl>...", file=sys.stderr)
        sys.exit(2)
    print(tables(json.loads(line) for path in sys.argv[1:]
                 for line in open(path, encoding="utf-8") if line.strip()))
