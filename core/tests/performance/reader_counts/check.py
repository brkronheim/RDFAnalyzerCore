#!/usr/bin/env python3
"""Exercise repeated input ports, independent actions, signed weights and slot isolation."""
import argparse
from collections import Counter
import csv
import os
from pathlib import Path
import subprocess


def check(worker, directory, slots):
    directory.mkdir(parents=True)
    prefix = directory / "observed"
    subprocess.run([str(worker), str(slots), str(directory)], check=True,
                   env=dict(os.environ, RDF_READER_COUNTS=str(prefix)))
    with prefix.with_suffix(".nodes.tsv").open() as f:
        names = {row["native_id"]: row["column"] for row in csv.DictReader(f, delimiter="\t")}
    calls, hits, repeated, per_slot = Counter(), Counter(), Counter(), Counter()
    with prefix.with_suffix(".edges.tsv").open() as f:
        for edge in csv.DictReader(f, delimiter="\t"):
            producer = names[edge["native_id"]]
            parent = names.get(edge["parent_id"], "outer")
            key = (producer, parent)
            calls[key] += int(edge["calls"])
            hits[producer] += int(edge["stamp_hits"])
            repeated[key] += int(edge["same_edge_entry"])
            per_slot[int(edge["slot"])] += int(edge["calls"])
    events = 1024
    assert calls == {("base", "twice"): 2 * events, ("base", "square"): events,
                     ("base", "outer"): events, ("twice", "outer"): events,
                     ("square", "outer"): events}, calls
    assert hits["base"] == 3 * events and hits["square"] == hits["twice"] == 0
    assert repeated["base", "twice"] == events
    assert all(0 <= slot < slots for slot in per_slot)
    assert sum(per_slot.values()) == 6 * events


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("worker", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    for n in (1, 4):
        check(args.worker.resolve(), (args.output / str(n)).resolve(), n)
