"""Run fresh interleaved workers and validate reductions before reporting timing."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import numpy as np


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("input", type=Path)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    rows = []
    for workload in ("simple", "complex"):
        reference = None
        modes = ["cpp", "native", "jit", "numba"]
        for repetition in range(args.repeats):
            for mode in modes[repetition % len(modes):] + modes[:repetition % len(modes)]:
                tail = [workload, str(args.threads)]
                if mode == "cpp":
                    command = [str(args.build / "rdf-benchmark"), str(args.input), *tail]
                else:
                    command = [sys.executable, str(Path(__file__).with_name("run.py")),
                               str(args.input), str(args.build / "libRdfBenchmark.so"), mode, *tail]
                with TemporaryDirectory() as temp:
                    memory_file = Path(temp) / "rss"
                    start = time.perf_counter()
                    run = subprocess.run(["/usr/bin/time", "-f", "%M", "-o", str(memory_file), *command],
                                         check=True, stdout=subprocess.PIPE, text=True)
                    wall = time.perf_counter() - start
                    rss = int(memory_file.read_text())
                row = json.loads(run.stdout.strip().splitlines()[-1])
                if reference is None:
                    reference = row
                else:
                    assert row["events"] == reference["events"], (mode, row, reference)
                    np.testing.assert_allclose(row["checks"], reference["checks"], rtol=3e-8, atol=1e-7,
                                               err_msg=f"{workload} {mode} disagrees with compiled C++")
                rows.append(dict(row, mode=mode, workload=workload, repetition=repetition,
                                 threads=args.threads, branches=1 if workload == "simple" else 5,
                                 wall_s=wall, rss_kib=rss,
                                 eps=row["events"] / row["loop_plus_pending_jit_s"]))
                print(json.dumps(rows[-1]), flush=True)


if __name__ == "__main__":
    main()
