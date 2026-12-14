#!/usr/bin/env python3
"""Replay exactly the accepted AGC shards with observed BDT histogram residuals."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import sys
import time


def read(path):
    return json.loads(path.read_text())


def run_result(directory, receipt):
    return read(directory / receipt["result"])["runs"][0]


def bdt_residuals(reference, candidate):
    import numpy as np

    result = {}
    for moment in ("sumw", "sumw2"):
        bad = 0
        absolute = []
        for key, hist in reference["histograms"].items():
            if "reco/" in key:
                continue
            expected = np.asarray(hist[moment])
            observed = np.asarray(candidate["histograms"][key][moment])
            bad += np.count_nonzero(~np.isclose(observed, expected, rtol=1e-10, atol=1e-8))
            absolute.extend(abs(observed - expected))
        result[moment] = {"bins_outside_tolerance": int(bad), "sum_absolute_residual": math.fsum(absolute),
                          "max_absolute_bin_residual": max(absolute, default=0)}
    return result


def merge_affected(affected, output):
    import numpy as np

    groups = defaultdict(list)
    for key, receipt, expected, probability, _ in affected:
        groups[key.rsplit("-", 1)[0]].append((receipt, expected, probability, read(output / key / "result.json")))

    def merge_histograms(runs):
        return {"histograms": {
            name: {moment: np.sum([run["histograms"][name][moment] for run in runs], axis=0)
                   for moment in ("sumw", "sumw2")}
            for name in runs[0]["histograms"]
        }}

    result = {}
    for sample, rows in groups.items():
        receipts, expected, probability, raw = zip(*rows, strict=True)
        oracle = merge_histograms(expected)
        result[sample] = {"entries": sum(row["expected_and_observed_entries"] for row in receipts),
                          "files": sum(len(row["ranges"]) for row in receipts),
                          "probability_vs_coffea": bdt_residuals(oracle, merge_histograms(probability)),
                          "raw_vs_coffea": bdt_residuals(oracle, merge_histograms(raw))}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "frozen", "coffea", "candidate", "worker", "output"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--cpus", nargs="+", type=int, required=True)
    parser.add_argument("--core-revision", required=True)
    parser.add_argument("--analysis-revision", required=True)
    parser.add_argument("--expected-shards", type=int, required=True)
    parser.add_argument("--timeout", type=int, default=600)
    args = parser.parse_args()
    if len(set(args.cpus)) != len(args.cpus) or not set(args.cpus) <= os.sched_getaffinity(0):
        parser.error("provide distinct allowed CPUs")
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from remote_campaign import write_json
    from worker_config import read_config, write_config

    manifests = [path / "receipt.json" for path in (args.frozen, args.coffea, args.candidate)]
    receipts = [read(path) for path in manifests]
    if not all(row["complete"] for row in receipts):
        raise ValueError("all three source-coverage receipts must be complete")
    shards = [receipt["shards"] for receipt in receipts]
    if any(group.keys() != shards[0].keys() for group in shards):
        raise ValueError("the compared shard inventories differ")
    affected = []
    for key, frozen in sorted(shards[0].items()):
        coffea, candidate = shards[1][key], shards[2][key]
        if any(row["ranges"] != frozen["ranges"] or row["normalization"] != frozen["normalization"]
               for row in (coffea, candidate)):
            raise ValueError(f"{key}: source ranges or sample normalization differ")
        expected = run_result(args.coffea, coffea)
        historical = run_result(args.frozen, frozen)
        parity = compare(historical, expected)
        if not parity["equal"]:
            if any("reco/" in field or ": " not in field for field in parity["differences"]):
                raise ValueError(f"{key}: historical differences extend beyond BDT bins")
            probability = run_result(args.candidate, candidate)
            if not compare(historical, probability)["equal"]:
                raise ValueError(f"{key}: candidate probability control differs from frozen")
            affected.append((key, candidate, expected, probability, bdt_residuals(expected, probability)))
    if len(affected) != args.expected_shards:
        raise ValueError(f"found {len(affected)} affected shards; expected {args.expected_shards}")

    args.output.mkdir(parents=True, exist_ok=False)
    configuration = {"core_revision": args.core_revision, "analysis_revision": args.analysis_revision,
                     "worker_sha256": digest(args.worker), "receipt_sha256": [digest(p) for p in manifests],
                     "cpus": args.cpus, "shards": [row[0] for row in affected],
                     "events": sum(row[1]["expected_and_observed_entries"] for row in affected)}
    write_json(args.output / "config.json", configuration)
    start = time.monotonic()

    def lane(cpu, jobs):
        for key, receipt, expected, probability, baseline in jobs:
            output = args.output / key
            output.mkdir()
            template = args.candidate / Path(receipt["result"]).parent / "r0-core/analysis.yaml"
            settings = read_config(template)
            if settings["fileList"].split(",") != [row["url"] for row in receipt["ranges"]]:
                raise ValueError(f"{key}: configured file list differs from accepted ranges")
            settings.update(agcRawRanking="true", metaFile=str(output / "metadata.root"),
                            saveFile=str(output / "unused.root"),
                            metadataAnalysisGitHash=args.analysis_revision, metadataAnalysisGitDirty="true")
            config, result = output / "analysis.yaml", output / "result.json"
            write_config(settings, config)
            command = ["taskset", "-c", str(cpu), str(args.worker), str(config), str(result)]
            env = dict(os.environ, OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
            observed = run_monitored(command, output, env, args.timeout, cpu_list=str(cpu),
                                     sample_interval_s=.25)
            raw = read(result)
            parity = compare(probability, raw)
            if (raw["counts"] != probability["counts"] or raw["bookkeeping"] != probability["bookkeeping"]
                    or raw["reconstruction_fills"] != probability["reconstruction_fills"]
                    or raw["event_loops"] != 1 or any("reco/" in item or ": " not in item
                                                     for item in parity["differences"])):
                raise RuntimeError(f"{key}: raw ranking changed a non-ranking invariant")
            record = {"id": key, "entries": raw["counts"]["input"], "probability_vs_coffea": baseline,
                      "raw_vs_coffea": bdt_residuals(expected, raw), "process": observed,
                      "changed_histogram_fields_vs_probability": parity["differences"]}
            write_json(output / "receipt.json", record)
            print(key, record["entries"], baseline["sumw"]["bins_outside_tolerance"],
                  record["raw_vs_coffea"]["sumw"]["bins_outside_tolerance"], flush=True)

    print(f"Confirmed {len(affected)} affected shards, {configuration['events']} events", flush=True)
    with ThreadPoolExecutor(max_workers=len(args.cpus)) as pool:
        tasks = [pool.submit(lane, cpu, affected[index::len(args.cpus)]) for index, cpu in enumerate(args.cpus)]
        for task in tasks:
            task.result()
    rows = [read(args.output / row[0] / "receipt.json") for row in affected]
    wall = time.monotonic() - start
    write_json(args.output / "report.json", {"configuration": configuration, "rows": rows, "wall_s": wall,
                                             "merged_affected_groups": merge_affected(affected, args.output)})


if __name__ == "__main__":
    main()
