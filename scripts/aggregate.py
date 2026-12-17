#!/usr/bin/env python3
"""Aggregate JSON benchmark results into a Markdown comparison table."""

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * p
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return s[f] + (s[c] - s[f]) * (k - f)


def main():
    if len(sys.argv) < 2:
        print("Usage: aggregate.py <results.json>", file=sys.stderr)
        sys.exit(1)

    records = json.loads(Path(sys.argv[1]).read_text())
    grouped = defaultdict(list)
    for rec in records:
        if not rec.get("passed", False):
            print(f"WARNING: FAILED run skipped: {rec}", file=sys.stderr)
            continue
        grouped[(rec["scenario"], rec["engine"])].append(rec)

    print("| Scenario | Engine | Runs | TTFB Median (ms) | TTFB P90 (ms) | Seek Median (ms) | Peak Mem (MiB) |")
    print("|---|---|---:|---:|---:|---:|---:|")
    for (scenario, engine), items in sorted(grouped.items()):
        ttfbs = [r["ttfbMs"] for r in items]
        seeks = [r["seekLatencyMs"] for r in items]
        mems = [r["peakMemoryBytes"] / (1024 * 1024) for r in items]
        print(
            f"| {scenario} | {engine} | {len(items)} | "
            f"{statistics.median(ttfbs):.1f} | {percentile(ttfbs, 0.9):.1f} | "
            f"{statistics.median(seeks):.1f} | {max(mems):.1f} |"
        )


if __name__ == "__main__":
    main()
