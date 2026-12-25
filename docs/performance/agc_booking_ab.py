#!/usr/bin/env python3
"""Replay an existing AGC native worker configuration across two SDK builds."""

import argparse
import json
import os
from pathlib import Path
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "template", "reference", "baseline", "candidate", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--callgrind", action="store_true")
    args = parser.parse_args()
    if args.cpu not in os.sched_getaffinity(0) or args.repeats < 1:
        parser.error("select an available logical CPU and a positive number of repetitions")

    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from worker_config import read_config, write_config

    settings = read_config(args.template)
    expected = json.loads(args.reference.read_text())
    modes = [("frozen-helper", args.baseline, True), ("candidate-helper", args.candidate, True),
             ("manual", args.candidate, False)]
    manifest = {
        "complete": False, "cpu": args.cpu, "callgrind": args.callgrind,
        "template_sha256": digest(args.template), "reference_sha256": digest(args.reference),
        "executables": {name: {"path": str(path), "sha256": digest(path)} for name, path, _ in modes},
        "runs": [],
    }
    args.output.mkdir(parents=True)
    receipt = args.output / "results.json"
    env = dict(os.environ, OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    for trial in range(args.repeats):
        for name, binary, helper in modes[::1 if trial % 2 == 0 else -1]:
            directory = args.output / f"{trial}-{name}"
            directory.mkdir()
            config, result = directory / "analysis.yaml", directory / "result.json"
            write_config({**settings, "strictSystematics": "true",
                          "agcNativeHistogramHelper": str(helper).lower(),
                          "saveFile": str(directory / "unused.root"),
                          "metaFile": str(directory / "metadata.root")}, config)
            command = ["taskset", "-c", str(args.cpu)]
            if args.callgrind:
                command += ["valgrind", "--tool=callgrind", "--collect-atstart=no",
                            "--toggle-collect=*RLoopManager::Run(bool)*", "--cache-sim=yes",
                            f"--callgrind-out-file={directory / 'callgrind.out'}"]
            command += [str(binary), str(config), str(result)]
            measured = run_monitored(command, directory, env, 1800, cpu_list=str(args.cpu))
            worker = json.loads(result.read_text())
            parity = compare(expected, worker)
            if not parity["equal"] or worker["event_loops"] != 1:
                raise RuntimeError(f"{name} changed the expected output or RDF event-loop count: {parity}")
            for key in ("bookkeeping", "reconstruction_fills", "histogram_fills"):
                if key in expected and worker.get(key) != expected[key]:
                    raise RuntimeError(f"{name} changed {key}")
            measurements = {key: worker[key] for key in (
                "initialization_s", "booking_s", "execute_s", "histogram_actions", "event_loops",
                "cpu_s", "peak_rss_mib", "native_histogram_booking")}
            if args.callgrind:
                with (directory / "callgrind.out").open() as profile:
                    measurements["callgrind"] = {
                        key: line.split(":", 1)[1].split() for line in profile
                        for key in ("events", "summary") if line.startswith(f"{key}:")}
            manifest["runs"].append({"mode": name, "trial": trial, "comparison": parity,
                                     "measurements": measurements, "process": measured})
            receipt.write_text(json.dumps(manifest, indent=2) + "\n")
            print(name, trial, measurements, flush=True)
    manifest["complete"] = True
    receipt.write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()
