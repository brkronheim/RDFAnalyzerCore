#!/usr/bin/env python3
"""Compare transport lanes with one pinned AGC worker and its prior receipt."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def loopback_tx_bytes():
    command = ["ip", "-j", "-s", "link", "show", "dev", "lo"]
    interface = json.loads(subprocess.check_output(command))[0]
    return (interface.get("stats64") or interface["stats"])["tx"]["bytes"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "plan", "worker", "reference", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--cpu", required=True)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--callgrind", action="store_true",
                        help="collect simulated instructions within the RDF event loop")
    parser.add_argument("--private-loopback", action="store_true",
                        help="count interface bytes in the controlled fixture namespace")
    args = parser.parse_args()
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from worker_config import read_config, write_config

    if args.repeats < 1:
        parser.error("provide a positive repeat count")
    lanes = json.loads(args.plan.read_text())
    oracle = json.loads(args.reference.read_text())
    args.output.mkdir(parents=True, exist_ok=False)
    report = {"worker_sha256": digest(args.worker), "cpu": args.cpu,
              "reference_sha256": digest(args.reference), "plan_sha256": digest(args.plan), "trials": []}
    for repeat in range(args.repeats):
        for lane in lanes[::1 if repeat % 2 == 0 else -1]:
            output = args.output / f"{repeat}-{lane['name']}"
            output.mkdir()
            config, result = output / "analysis.yaml", output / "result.json"
            settings = read_config(Path(lane["template"]))
            settings.update(lane.get("settings", {}))
            write_config(settings | {"metaFile": str(output / "metadata.root"),
                                     "saveFile": str(output / "unused.root")}, config)
            env = dict(os.environ, OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1",
                       RDF_XRD_FILE_TELEMETRY="1", RDF_XRD_READ_AUDIT="1")
            if lane.get("use_configured_locate"):
                env.pop("RDF_XRD_LOCATE_TIMEOUT_SECONDS", None)
            preload = lane.get("preload")
            if preload:
                env["LD_PRELOAD"] = str(Path(preload).resolve())
            command = ["taskset", "-c", args.cpu]
            if args.callgrind:
                command += ["valgrind", "--tool=callgrind", "--collect-atstart=no",
                            "--toggle-collect=*RLoopManager::Run(bool)*", "--cache-sim=yes",
                            f"--callgrind-out-file={output / 'callgrind.out'}"]
            command += [str(args.worker), str(config), str(result)]
            before = loopback_tx_bytes() if args.private_loopback else None
            measured = run_monitored(command, output, env, 420, cpu_list=args.cpu)
            wire = loopback_tx_bytes() - before if before is not None else None
            worker = json.loads(result.read_text())
            parity = compare(oracle, worker)
            if not parity["equal"] or worker["event_loops"] != 1 or worker["bookkeeping"] != oracle["bookkeeping"]:
                raise RuntimeError(f"{lane['name']} changed required outputs: {parity}")
            logs = (output / "stdout.log").read_text().splitlines()
            traffic = [dict((k, int(v)) for k, v in re.findall(r"(\w+)=(\d+)", line))
                       for line in logs if line.startswith("[XrdAdaptor] read-traffic ")]
            records = [json.loads(line.split(" ", 1)[1]) for line in (output / "stderr.log").read_text().splitlines()
                       if line.startswith("[RDFTelemetry] ")]
            phases = {key: worker[key] for key in (
                "initialization_s", "booking_s", "execute_s", "histogram_actions", "event_loops",
                "cpu_s", "peak_rss_mib", "materialization_s", "defined_columns_on_analysis_node"
            ) if key in worker}
            if args.callgrind:
                with (output / "callgrind.out").open() as profile:
                    phases["callgrind"] = {
                        key: line.split(":", 1)[1].split() for line in profile
                        for key in ("events", "summary") if line.startswith(f"{key}:")}
            report["trials"].append({"lane": lane["name"], "repeat": repeat,
                                     "library_sha256": digest(preload) if preload else None,
                                     "process": measured, "phases": phases,
                                     "loopback_tx_bytes": wire,
                                     "parity": parity, "traffic": traffic, "handles": records,
                                     "locate_calls": sum(" locate-result " in line for line in logs),
                                     "standby_opens": sum(" open-result " in line and " role=replica " in line
                                                          for line in logs)})
            (args.output / "results.json").write_text(json.dumps(report, indent=2) + "\n")
            print(repeat, lane["name"], measured["wall_s"], measured["aggregate_cpu_s"], wire, flush=True)


if __name__ == "__main__":
    main()
