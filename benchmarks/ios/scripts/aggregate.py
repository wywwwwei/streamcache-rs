#!/usr/bin/env python3
"""Aggregate StreamCacheBench JSON output into a Markdown median comparison table."""

import json
import statistics
import sys
from collections import defaultdict


def load_records(path: str):
    raw = open(path, "r", encoding="utf-8").read()
    start_marker = "=== BENCHMARK_JSON_START ==="
    end_marker = "=== BENCHMARK_JSON_END ==="
    if start_marker in raw and end_marker in raw:
        raw = raw.split(start_marker, 1)[1].split(end_marker, 1)[0]
    return json.loads(raw)


def main():
    if len(sys.argv) < 2:
        print(f"Usage: {sys.argv[0]} <benchmark_results.json>", file=sys.stderr)
        sys.exit(1)

    records = load_records(sys.argv[1])
    grouped = defaultdict(list)
    scenarios = []
    engines = []
    for r in records:
        if r["scenario"] not in scenarios:
            scenarios.append(r["scenario"])
        if r["engine"] not in engines:
            engines.append(r["engine"])
        if r.get("passed"):
            grouped[(r["scenario"], r["engine"])].append(r)

    print("| Scenario | Engine | Pass | TTFB Median (ms) | Seek Median (ms) | Cache Median (MiB) | Peak Mem Max (MiB) |")
    print("|---|---|---:|---:|---:|---:|---:|")
    for sc in scenarios:
        for eng in engines:
            rows = grouped.get((sc, eng), [])
            if not rows:
                print(f"| `{sc}` | `{eng}` | 0 | - | - | - | - |")
                continue
            ttfb = statistics.median(r["ttfbMs"] for r in rows)
            seek = statistics.median(r["seekLatencyMs"] for r in rows)
            cache_mib = statistics.median(r["cacheBytes"] for r in rows) / (1024 * 1024)
            mem_mib = max(r["peakMemoryBytes"] for r in rows) / (1024 * 1024)
            print(
                f"| `{sc}` | `{eng}` | {len(rows)} | {ttfb:.1f} | {seek:.1f} | {cache_mib:.2f} | {mem_mib:.1f} |"
            )


if __name__ == "__main__":
    main()
