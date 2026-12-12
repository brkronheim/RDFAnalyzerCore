"""Run interleaved fresh workers, collecting external and in-process timing."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import numpy as np

HERE = Path(__file__).resolve().parent


def timed(command, cpu):
    """External wall includes worker launch, execution and shutdown."""
    with TemporaryDirectory() as temp:
        counters = Path(temp) / "time"
        start = time.perf_counter()
        run = subprocess.run(
            ["/usr/bin/time", "-f", "%U %S %M %F %R", "-o", str(counters),
             "taskset", "-c", cpu, *command], check=True, stdout=subprocess.PIPE, text=True)
        wall = time.perf_counter() - start
        user, system, rss, major, minor = map(float, counters.read_text().split())
    reports = [line for line in run.stdout.splitlines() if line.startswith('{"events":')]
    if len(reports) != 1:
        raise ValueError(f"Expected one timing report from {command[0]}\n{run.stdout[-2000:]}")
    row = json.loads(reports[0])
    return dict(row, wall_s=wall, user_cpu_s=user, system_cpu_s=system, rss_kib=int(rss),
                major_faults=int(major), minor_faults=int(minor), affinity=cpu)


def command(build, path, mode, workload, threads, warm, probe, validation=""):
    tail = [workload, str(threads), str(warm), probe, str(validation)]
    if mode == "cpp":
        return [str(build / "rdf-benchmark"), str(path), *tail]
    return [sys.executable, str(HERE / "run.py"), str(path), str(build / "libRdfBenchmark.so"),
            mode, *tail]


def input_identity(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def check_rows(actual, expected, is_complex):
    a, b = actual.read_text().splitlines(), expected.read_text().splitlines()
    if len(a) != len(b):
        raise ValueError("Validation row counts differ")
    for index, (left, right) in enumerate(zip(a, b)):
        x, y = (np.fromstring(row, sep=" ") for row in (left, right))
        if is_complex and not np.array_equal(x[3:], y[3:]):
            raise ValueError(f"Event/variation row {index} indices or multiplicity differ")
        end = 3 if is_complex else 1
        np.testing.assert_allclose(x[:end], y[:end], rtol=2e-12, atol=1e-9,
                                   err_msg=f"Event/variation row {index}")


def check_fixture(path, events):
    """The generated fixture starts with an empty event and an exact pair tie."""
    lines = path.read_text().splitlines()
    rows = [np.fromstring(line, sep=" ") for line in lines]
    np.testing.assert_array_equal(rows[0], [-1., -1., -1., 0., -1., -1.])
    np.testing.assert_array_equal(rows[1][3:], [3., 0., 1., 0., 1., 2.])
    nominal_counts = [row[3] for row in rows[:events]]
    if not any([row[3] for row in rows[start:start + events]] != nominal_counts
               for start in range(events, len(rows), events)):
        raise ValueError("The qualification fixture has no kinematic selection migrations")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--cpu", default=str(min(os.sched_getaffinity(0))))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--modes", nargs="+", choices=("cpp", "native", "jit", "jit-o3", "jit-native", "numba"),
                        default=("cpp", "native", "jit", "numba"))
    parser.add_argument("--workload", choices=("simple", "complex"), required=True)
    parser.add_argument("--warm-runs", type=int, default=0)
    parser.add_argument("--jit-probe", action="store_true")
    parser.add_argument("--validate", action="store_true", help="use only a small fixture")
    args = parser.parse_args()
    if args.validate and (args.threads != 1 or args.warm_runs):
        parser.error("per-event validation needs one thread and no extra warm loops")
    input_ids = {path: input_identity(path) for path in args.inputs}
    references = {}
    with TemporaryDirectory() as temp:
        validate_reference = Path(temp) / "reference.txt"
        validate_output = Path(temp) / "rows.txt"
        for rep in range(args.repeats):
            for path in args.inputs[rep % len(args.inputs):] + args.inputs[:rep % len(args.inputs)]:
                if args.validate:
                    timed(command(args.build, path, "cpp", args.workload, 1, 0, "normal",
                                  validate_reference), args.cpu)
                modes = list(args.modes)
                offset = rep % len(modes)
                order = modes[offset:] + modes[:offset]
                if (rep // len(modes)) % 2:
                    order.reverse()
                for mode in order:
                    probe = "flush" if args.jit_probe else "normal"
                    cmd = command(args.build, path, mode, args.workload, args.threads,
                                  args.warm_runs, probe, validate_output if args.validate else "")
                    row = timed(cmd, args.cpu)
                    if args.validate:
                        if args.workload == "complex":
                            check_fixture(validate_reference, row["events"])
                        check_rows(validate_output, validate_reference, args.workload == "complex")
                    expected = references.setdefault(path, (row["events"], row["checks"]))
                    if row["events"] != expected[0] or row["loops"] != 1 + args.warm_runs + args.validate:
                        raise ValueError(f"{mode}: event or loop count differs")
                    np.testing.assert_allclose(row["checks"], expected[1], rtol=3e-8, atol=1e-7)
                    row.update(mode=mode, workload=args.workload, repetition=rep, threads=args.threads,
                               input=str(path), input_sha256=input_ids[path], per_event_validated=args.validate,
                               variations=4 if args.workload == "complex" else 0, histograms=0,
                               jit_probe=args.jit_probe)
                    row["first_execution_hz"] = row["events"] / row["execution_s"][0]
                    if args.warm_runs:
                        row["warm_hz"] = row["events"] / statistics.median(row["execution_s"][1:])
                    elif not args.validate and not args.jit_probe:
                        row["wall_hz"] = row["events"] / row["wall_s"]
                    print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
