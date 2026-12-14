#!/usr/bin/env python3
"""Generate raw-ranked AGC references against the accepted affected shards."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
from queue import SimpleQueue
import subprocess
import sys
import time

from agc_raw_margin_shards import bdt_residuals, merge_affected, run_result


def read(path):
    return json.loads(path.read_text())


def summarize(rows, candidate, raw_native, output):
    """Reduce signed histogram moments by sample and scoring audits by shape."""
    accepted = read(candidate / "receipt.json")["shards"]
    audit_by_shape = defaultdict(Counter)
    affected = []
    for row in rows:
        key = row["shard"]
        shard = accepted[key]
        expected = read(output / row["accepted_result"])
        probability = run_result(candidate, shard)
        affected.append((key, shard, expected, probability, None))
        for shape, values in row["margin_audit"].items():
            audit_by_shape[shape].update(values)
    audit_total = Counter()
    for values in audit_by_shape.values():
        audit_total.update(values)
    return {
        "shards": len(rows),
        "entries": sum(row["entries"] for row in rows),
        "same_feature_audit": audit_total,
        "same_feature_audit_by_shape": audit_by_shape,
        "merged_samples": merge_affected(affected, raw_native),
        "child_cpu_s": math.fsum(row["process"]["aggregate_cpu_s"] for row in rows),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "candidate", "affected", "reference", "models", "probe", "output"):
        parser.add_argument(f"--{name}", type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument("--cpus", nargs="+", type=int, required=True)
    parser.add_argument("--shards", nargs="+", help="optional bounded subset of the affected manifest")
    parser.add_argument("--summarize-only", action="store_true",
                        help="aggregate existing validated receipts without reading inputs again")
    args = parser.parse_args()
    if len(set(args.cpus)) != len(args.cpus) or not set(args.cpus) <= os.sched_getaffinity(0):
        parser.error("choose distinct available CPUs")
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from remote_campaign import write_json
    from worker_config import read_config

    affected = read(args.affected / "config.json")["shards"]
    selected = args.shards or affected
    if not set(selected) <= set(affected) or len(set(selected)) != len(selected):
        parser.error("the replay must use unique already affected shards")
    if args.summarize_only:
        rows = [read(args.output / key / "receipt.json") for key in selected]
        if [row["shard"] for row in rows] != selected:
            raise ValueError("ranking receipts do not match the requested manifest")
        write_json(args.output / "summary.json", summarize(rows, args.candidate, args.affected, args.output))
        return
    accepted = read(args.candidate / "receipt.json")["shards"]
    worker = args.agc / "integrated/coffea_raw_audit.py"
    config = {"shards": selected, "cpus": args.cpus, "worker_sha256": digest(worker),
              "probe_sha256": digest(args.probe), "affected_config_sha256": digest(args.affected / "config.json"),
              "coffea": subprocess.check_output(
                  [sys.executable, "-c", "import coffea; print(coffea.__version__)"], text=True).strip()}
    args.output.mkdir(parents=True, exist_ok=True)
    config_path = args.output / "config.json"
    if config_path.exists() and read(config_path) != config:
        raise ValueError("existing campaign configuration differs from the requested replay")
    write_json(config_path, config)
    cpus = SimpleQueue()
    for cpu in args.cpus:
        cpus.put(cpu)
    start = time.monotonic()

    def replay(key):
        directory = args.output / key
        directory.mkdir(exist_ok=True)
        receipt_file = directory / "receipt.json"
        if receipt_file.exists():
            return read(receipt_file)
        shard = accepted[key]
        template = args.candidate / Path(shard["result"]).parent / "r0-core/analysis.yaml"
        settings = read_config(template)
        source = [{"url": row["url"], "entries": row["stop_entry"],
                   "expected_entries": row["stop_entry"], "uuid": row["uuid"],
                   "bytes": row["bytes"]} for row in shard["ranges"] if row["first_entry"] == 0]
        if len(source) != len(shard["ranges"]):
            raise ValueError("this oracle must use the accepted whole-file ranges")
        expected = read(args.affected / key / "result.json")
        cpu = cpus.get()
        try:
            for _ in range(2):
                attempt = directory / f"attempt-{time.time_ns()}"
                attempt.mkdir()
                manifest, result = attempt / "inputs.json", attempt / "result.json"
                write_json(manifest, {"files": source})
                command = ["taskset", "-c", str(cpu), sys.executable, str(worker),
                           "--input-list", str(manifest), "--reference", str(args.reference), "--models",
                           str(args.models), "--output", str(result), "--corrections", settings["agcCorrections"],
                           "--systematic-mode", settings["agcMlSystematicMode"], "--process", settings["agcProcess"],
                           "--normalization", settings["agcNormalization"], "--systematics", "--reconstruction",
                           "--book-genweights", "--prune-records", "--raw-ranking", "--audit-fastforest"]
                env = dict(os.environ, AGC_RAW_FOREST_PROBE=str(args.probe), OMP_NUM_THREADS="1",
                           OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", NUMEXPR_NUM_THREADS="1",
                           PYTHONPATH=str(Path(__file__).resolve().parent) + ":" + os.environ.get("PYTHONPATH", ""))
                try:
                    measured = run_monitored(command, attempt, env, 1800, cpu_list=str(cpu), sample_interval_s=1)
                    break
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    continue
            else:
                raise RuntimeError(f"{key}: all attempts failed")

            observed = read(result)
            from replay_inputs import replay_coverage
            coverage = replay_coverage(source, observed["chunks"])
            if not coverage["complete"] or coverage["entries"] != shard["expected_and_observed_entries"]:
                raise ValueError(f"{key}: XGBoost worker coverage differs")
            counts = expected["counts"] == observed["counts"]
            generator = all(math.isclose(value, observed["bookkeeping"][name], rel_tol=1e-10, abs_tol=1e-8)
                            for name, value in expected["bookkeeping"].items())
            parity = compare(observed, expected)
            if not counts or not generator or any("reco/" in field or ": " not in field for field in parity["differences"]):
                raise ValueError(f"{key}: XGBoost worker changed the reconstruction or selection contract")
            record = {"shard": key, "entries": observed["counts"]["input"], "margin_audit": observed["margin_audit"],
                      "histogram_residuals": bdt_residuals(observed, expected), "process": measured,
                       "coverage": coverage, "accepted_result": str(result.relative_to(args.output))}
            write_json(receipt_file, record)
            print(key, record["entries"], record["histogram_residuals"]["sumw"]["bins_outside_tolerance"],
                  flush=True)
            return record
        finally:
            cpus.put(cpu)

    order = sorted(selected, key=lambda key: -accepted[key]["expected_and_observed_entries"])
    with ThreadPoolExecutor(max_workers=len(args.cpus)) as workers:
        rows = list(workers.map(replay, order))
    write_json(args.output / "report.json", {"configuration": config, "rows": rows, "wall_s": time.monotonic() - start})
    write_json(args.output / "summary.json", summarize(rows, args.candidate, args.affected, args.output))


if __name__ == "__main__":
    main()
