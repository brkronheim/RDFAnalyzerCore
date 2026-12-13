"""Measure matched Analyzer workers and compare every histogram bin and sumw2."""
import argparse
import json
from pathlib import Path
import os
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory

import numpy as np
import uproot
import yaml

from measure import HERE, input_identity, timed


def contents(path):
    with uproot.open(path) as root:
        return {key: (root[key].axis().edges(), root[key].values(flow=True),
                      root[key].variances(flow=True))
                for key, cls in root.classnames(cycle=False).items() if cls == "TH1D"}


def compare(actual, expected):
    if actual.keys() != expected.keys():
        raise ValueError("Persisted histogram keys differ")
    for key, vectors in actual.items():
        for actual_values, expected_values in zip(vectors, expected[key]):
            np.testing.assert_allclose(actual_values, expected_values, rtol=1e-12, atol=1e-9,
                                       err_msg=key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path, help="Directory containing rdf-framework-benchmark")
    parser.add_argument("input", type=Path)
    parser.add_argument("--workload", required=True, choices=("simple", "complex"))
    parser.add_argument("--counts", type=int, nargs="+", default=[0, 8, 16, 32, 64])
    parser.add_argument("--families", nargs="+", choices=("weight", "kinematic", "mixed"), default=["mixed"])
    parser.add_argument("--modes", nargs="+", default=["cpp", "native", "jit", "numba"],
                        choices=("cpp", "native", "jit", "jit-o3", "numba"))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--warm-runs", type=int, default=0)
    parser.add_argument("--cpu", default=str(min(os.sched_getaffinity(0))))
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--limit", type=int, help="Use a fixed input range on one thread")
    args = parser.parse_args()
    identity = input_identity(args.input)
    cases = list(dict.fromkeys((n, family if n else "mixed")
                               for n in args.counts for family in args.families))
    reference = {}
    with TemporaryDirectory() as tmp:
        config = Path(tmp) / "worker.yaml"
        output = Path(tmp) / "meta.root"
        settings = {
            "batch": True, "fileList": str(args.input.resolve()), "treeList": "Events",
            "threads": args.threads, "enableSkim": False, "enableSystematics": True,
            "dtype": "mc", "enableCounters": False, "metaFile": str(output), "name": "benchmark",
        }
        if args.limit is not None:
            settings.update(firstEntry=0, lastEntry=args.limit)
        config.write_text(yaml.safe_dump(settings))
        for repeat in range(args.repeats):
            index = repeat % len(cases)
            for count, family in cases[index:] + cases[:index]:
                modes = args.modes
                offset = repeat % len(modes)
                order = modes[offset:] + modes[:offset]
                if (repeat // len(modes)) % 2:
                    order.reverse()
                for mode in order:
                    output.unlink(missing_ok=True)
                    tail = [str(config), args.workload, str(count), family, str(args.warm_runs)]
                    if mode == "cpp":
                        cmd = [str(args.build / "rdf-framework-benchmark"), *tail]
                    else:
                        cmd = [sys.executable, str(HERE / "framework_python.py"),
                               str(args.build / "libnative_signal_benchmark.so"), *tail, mode]
                    try:
                        row = timed(cmd, args.cpu)
                    except subprocess.CalledProcessError as exc:
                        print(exc.stdout, file=sys.stderr)
                        raise
                    nkin = count if family == "kinematic" else 2 * (count // 4) if family == "mixed" else 0
                    required = {"loops": 1 + args.warm_runs, "varied_directions": count,
                                "candidate_columns": 1 + nkin, "weight_columns": 1 + count - (nkin if args.workload == "simple" else 0),
                                "histograms": (8 if args.workload == "complex" else 2) * (1 + count)}
                    if any(row[key] != value for key, value in required.items()):
                        raise ValueError(f"Inconsistent graph {row} vs {required}")
                    actual = contents(output)
                    if len(actual) != row["histograms"]:
                        raise ValueError("Histogram count does not match the recorded inventory")
                    compare(actual, reference.setdefault((count, family), actual))
                    row.update(mode=mode, family=family, repetition=repeat, threads=args.threads,
                               workload=args.workload, input=args.input.name, input_sha256=identity,
                               histogram_parity=True)
                    row["first_execution_hz"] = row["events"] / (row["analyzer_run_s"] + row["first_action_s"])
                    if args.warm_runs:
                        row["warm_hz"] = row["events"] / statistics.median(row["warm_s"])
                    else:
                        row["wall_hz"] = row["events"] / row["wall_s"]
                    print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
