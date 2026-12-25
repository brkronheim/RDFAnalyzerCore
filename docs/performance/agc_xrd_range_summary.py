#!/usr/bin/env python3
"""Summarize logical and transport byte ranges from the private adaptor trace."""

import argparse
from collections import defaultdict
import json
from pathlib import Path


def union(ranges):
    merged = []
    for first, last in sorted(ranges):
        if merged and first <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(last, merged[-1][1]))
        else:
            merged.append((first, last))
    return merged


def count(ranges):
    return sum(last - first for first, last in ranges)


def overlap(left, right):
    i = j = total = 0
    while i < len(left) and j < len(right):
        first, last = left[i]
        other_first, other_last = right[j]
        total += max(0, min(last, other_last) - max(first, other_first))
        if last < other_last:
            i += 1
        else:
            j += 1
    return total


def summarize(path):
    files = defaultdict(lambda: defaultdict(list))
    for line in path.read_text().splitlines():
        if not line.startswith("RDF_RANGE "):
            continue
        _, url, phase, *pairs = line.split()
        for pair in pairs:
            offset, size = map(int, pair.split(":"))
            files[url][phase].append((offset, offset + size))
    if not files:
        raise ValueError(f"no range records in {path}")
    totals = defaultdict(int)
    for data in files.values():
        demand = union(data["demand"])
        transport_demand = data["transport-demand"]
        speculative = data["transport-speculative"]
        transport_ranges = transport_demand + speculative
        transport = union(transport_ranges)
        speculative_unique = union(speculative)

        totals["logical_demand_bytes"] += count(data["demand"])
        totals["unique_logical_demand_bytes"] += count(demand)
        totals["logical_speculative_bytes"] += count(data["speculative"])
        totals["foreground_transport_requested_bytes"] += count(transport_demand)
        totals["speculative_transport_requested_bytes"] += count(speculative)
        totals["unique_transport_requested_bytes"] += count(transport)
        totals["overlapping_transport_requested_bytes"] += count(transport_ranges) - count(transport)
        totals["unique_speculative_transport_bytes_outside_foreground_demand"] += (
            count(speculative_unique) - overlap(speculative_unique, demand)
        )
    totals["logical_files"] = len(files)
    return dict(totals)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stdout", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps({str(path): summarize(path) for path in args.stdout}, indent=2))


if __name__ == "__main__":
    main()
