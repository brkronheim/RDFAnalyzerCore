#!/usr/bin/env python3
"""Check full AGC coverage, template moments and generator sums against a reference campaign."""

import argparse
import json
from pathlib import Path
import sys


def files(receipt):
    records = {}
    for shard in receipt["shards"].values():
        for row in shard["ranges"]:
            identity = row["id"]
            if identity in records:
                raise ValueError(f"duplicate accepted range for {identity}")
            records[identity] = tuple(row[key] for key in ("uuid", "bytes", "first_entry", "stop_entry"))
    return records


def cases(directory):
    suite = json.loads((directory / "suite.json").read_text())
    if not suite["complete"] or suite["total_input_events"] != 940_160_174:
        raise ValueError(f"{directory} has incomplete merged coverage")
    rows = {}
    for case in suite["cases"]:
        sample = json.loads((directory / Path(case["results"]).name).read_text())
        rows[case["process"], case["variation"]] = next(run for run in sample["runs"] if run["backend"] == "core")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "reference", "reference-merged", "candidate", "candidate-merged", "output"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest

    receipts = [root / "receipt.json" for root in (args.reference, args.candidate)]
    baseline, candidate = [json.loads(path.read_text()) for path in receipts]
    for receipt in (baseline, candidate):
        if (not receipt["complete"] or receipt["completed_files"] != 787
                or receipt["completed_entries"] != 940_160_174):
            raise ValueError("a campaign receipt has incomplete source coverage")
    if files(baseline) != files(candidate):
        raise ValueError("accepted source identities or entry intervals changed")
    reference_cases, candidate_cases = map(cases, (args.reference_merged, args.candidate_merged))
    if reference_cases.keys() != candidate_cases.keys() or len(reference_cases) != 9:
        raise ValueError("incomplete or changed sample inventory")

    checks = {}
    for key, expected in reference_cases.items():
        observed = candidate_cases[key]
        agreement = compare(expected, observed)
        if "bookkeeping" in expected and expected["bookkeeping"] != observed["bookkeeping"]:
            agreement["equal"] = False
            agreement["differences"].append("generator bookkeeping differs")
        if expected.get("reconstruction_fills") != observed.get("reconstruction_fills"):
            agreement["equal"] = False
            agreement["differences"].append("reconstruction entries differ")
        checks["/".join(key)] = agreement | {"histograms": len(expected["histograms"])}
    result = {"complete": all(row["equal"] for row in checks.values()), "files": 787,
              "entries": 940_160_174, "cases": checks,
              "receipt_sha256": [digest(path) for path in receipts]}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if not result["complete"]:
        raise RuntimeError("full candidate physics differs from the archived reference")


if __name__ == "__main__":
    main()
